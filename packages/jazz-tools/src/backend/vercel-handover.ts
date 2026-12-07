// Handover: a `vercel()` core moves to a fresh Sandbox (its *successor*)
// instead of restarting in place, so a session that nears Vercel's maximum
// session length is replaced by one that is already warm, and the store is
// unavailable only for the cutover (a few seconds), not for a cold start.
//
// # Generations and routing
//
// A core's first Sandbox is `jazz-<project>-<namespace>` (generation 0, the
// *base*). Its successors are `<base>-g<n>`, each with a Drive of its own.
// The base Sandbox is never deleted: its `jazz-live` tag names the Sandbox
// that serves the core now (no tag: the base itself), and every lookup starts
// there. Setting that tag is the handover's commit, a single API call.
//
// # The handover's states
//
// ```
// claimed -> successor-created -> copying -> caught-up -> fenced -> verified -> successor-serving -> committed -> retired
//    \______________\_______________\__________\____________\__________\________________\--> aborted
// ```
//
// - `claimed`: this function instance won the source session's handover
//   claim (a file in the source's /tmp, like a recycle's), so one handover
//   runs per session.
// - `successor-created`: the successor Sandbox and Drive exist; its agent
//   receives on `HANDOVER_PORT`.
// - `copying`: the source's agent copies the store and follows its WAL.
// - `caught-up`: the copy is complete and the WAL behind by little.
// - `fenced`: no core may run on the source's Drive any more: the fence file
//   stops this version's start script, and the trust file names no workload,
//   which stops older versions' (their backends then report that this core
//   was handed over). Then the source's core is stopped.
// - `verified`: the successor checked the source's final state.
// - `successor-serving`: the successor's core opened the copy and answers.
// - `committed`: the base's `jazz-live` names the successor.
// - `retired`: the source says where its core moved, and is stopped (and,
//   from generation 1 on, deleted with its Drive).
// - `aborted`: anything before `committed` failed; the successor is deleted,
//   and a fenced source is unfenced and its core started again.
//
// # Invariants
//
// - At most one core serves the store at any time: the source's core stops
//   (fenced) before the successor's starts, and a fenced source never starts
//   one again unless the handover aborts.
// - Nothing acknowledged is lost: the successor's copy is verified against
//   the source's final WAL (see vercel-handover-agent.ts) after the source's
//   core stopped, and the successor serves only that copy.
// - A handover only ever replaces a running core: it never creates a core,
//   and a lookup never creates a successor generation (only the base, the
//   first time, as before).
// - A commit happens within `FENCE_COMMIT_DEADLINE_MS` of the fence or not
//   at all; a fence is cleared by another instance only after
//   `FENCE_STALE_MS`, well after that.

import { createHash, randomBytes, randomUUID } from "node:crypto";
import { HANDOVER_AGENT, HANDOVER_PORT } from "./vercel-handover-agent.js";

export { HANDOVER_PORT };

/** The base Sandbox's tag naming the Sandbox that serves the core. */
export const LIVE_TAG = "jazz-live";
/** The base Sandbox's tag counting its handovers (the live generation). */
export const GENERATION_TAG = "jazz-generation";

/**
 * A commit comes this soon after the fence, or the handover aborts. Fence to
 * commit takes about a second on real Vercel (the copy is caught up before
 * the fence, so only the last frames move after it).
 */
export const FENCE_COMMIT_DEADLINE_MS = 20_000;
/**
 * Another instance clears a fence only once it is this old: a minute past
 * the latest a commit could still land (deadline plus the call's timeout),
 * for clocks and an API that applies a call late.
 */
export const FENCE_STALE_MS = 90_000;
/** The commit's API call gives up after this long (the update takes well under a second). */
export const COMMIT_CALL_TIMEOUT_MS = 10_000;
/**
 * While a handover runs (it checks every second or so), it extends a
 * Sandbox's session by `KEEP_AWAKE_STEP_MS` once less than
 * `KEEP_AWAKE_MIN_LEFT_MS` is left: never more than both ahead.
 */
export const KEEP_AWAKE_MIN_LEFT_MS = 2 * 60_000;
export const KEEP_AWAKE_STEP_MS = 2 * 60_000;
/**
 * Retiring touches the source (stop, delete) only while its fence is this
 * far from stale: what follows a check must finish before another instance
 * could take the fence over.
 */
const RETIRE_MARGIN_MS = 30_000;
/** How long the copy may take before the handover gives up. */
export const COPY_DEADLINE_MS = 30 * 60_000;
/**
 * The successor's first session: long enough for a whole handover (the copy's
 * deadline plus the cutover), so a driver that stalls never loses it to a
 * session that ended; the driver extends it as well while it runs.
 */
export const SUCCESSOR_SESSION_MS = COPY_DEADLINE_MS + 15 * 60_000;
/** Time a handover keeps after the copy for the cutover (fence, verify, serve, commit). */
const CUTOVER_BUDGET_MS = 2 * 60_000;
/** The source's agent writes its status every second; silence this long is failure. */
const AGENT_SILENT_MS = 20_000;
/** The cutover waits for the WAL copy to have reached the WAL's end this recently. */
const CAUGHT_UP_WITHIN_MS = 3_000;

export type HandoverPhase =
  | "claimed"
  | "successor-created"
  | "copying"
  | "caught-up"
  | "fenced"
  | "verified"
  | "successor-serving"
  | "committed"
  | "retired"
  | "aborted";

/** Phases after which the handover can no longer abort. */
const COMMITTED: ReadonlySet<HandoverPhase> = new Set(["committed", "retired"]);

/** The Sandbox's files a handover writes on the source's Drive. */
export const FENCE_FILE = "/data/handover-fence";
export const MOVED_FILE = "/data/moved";
const TRUST_FILE = "/data/trust";
const VERSION_FILE = "/data/version";
const TRUST_BEFORE_FENCE_FILE = "/data/trust.before-handover";
const AGENT_FILE = "/tmp/jazz-handover-agent.js";

// # Encodings a handover stores (format 1)
//
// These outlive the process that wrote them, and other versions read them;
// each is pinned byte for byte in vercel-handover.test.ts ("durable
// encodings"). Changing one means a new format number here, a reader that
// still accepts the old one, and a note in the changeset.
//
// - Sandbox names: generation 0 is `jazz-<project>-<namespace>` (unchanged);
//   generation n >= 1 is `<base>-g<n>`, its Drive `driveName(<base>-g<n>)`.
// - Tags on the base Sandbox: `jazz-live` (the live generation's Sandbox
//   name; absent: the base) and `jazz-generation` (its n, decimal). On each
//   successor: `jazz-core` (the base's name) and `jazz-generation`.
// - `/data/handover-fence` (JSON): `{"format":1,"attempt":<uuid>,
//   "successor":<name>,"since":<ms since epoch>}`. A fence of another
//   format, or one that doesn't parse, is never cleared by this version.
// - `/data/moved` (JSON plus newline): `{"format":1,"successor":<name>,
//   "base":<name>}`. Its presence alone stops this version's start script,
//   and makes the core start as a forwarder (jazz-server's forward.rs).
// - `/data/trust` of a fenced or retired source: a line starting
//   `handed-over:1 `, never a workload (`<issuer> <audience> <subject>`),
//   so every version's start script refuses it as another workload's.
// - `/data/version` of a retired source: the newest core on its Drive, at
//   least this version's, which starts as a forwarder there; every
//   version's start script runs the newest core, so deployments that know
//   only this Sandbox reach the live core through it. Until that core is
//   installed (or when installing it fails) `RETIRED_VERSION`: newer than
//   any release and without an addon, so no start runs any core there,
//   even with `/data/trust` deleted (which earlier versions suggest).
export const HANDOVER_FORMAT = 1;

/** What a fenced source's trust file says instead of a workload. */
export const fencedTrust = (successor: string) =>
  `handed-over:${HANDOVER_FORMAT} this core moves to Sandbox ${successor}; upgrade jazz-tools to reach it (do not delete this file) moved-to-${successor}`;

/** A retired source's `/data/version`: newer than any core, whose addon never exists. */
export const RETIRED_VERSION = "9999.0.0-handed-over";

/** A source's `/data/handover-fence`. */
export const fenceFile = (attempt: string, successor: string, since: number) =>
  JSON.stringify({ format: HANDOVER_FORMAT, attempt, successor, since });

/** A retired source's `/data/moved`. */
export const movedFile = (successor: string, base: string) =>
  `${JSON.stringify({ format: HANDOVER_FORMAT, successor, base })}\n`;

/** The files that keep any core off a retired source's Drive, whatever its version. */
const retiredFiles = (successor: string, base: string) => [
  { path: MOVED_FILE, content: Buffer.from(movedFile(successor, base)) },
  { path: VERSION_FILE, content: Buffer.from(`${RETIRED_VERSION}\n`) },
];

/** Vercel's limit on a Drive name. */
export const DRIVE_NAME_MAX = 64;

/**
 * The Drive a core keeps its data on: `<name>-data`, or, for a name too
 * long for Vercel's Drive names, its first part and a hash of the whole.
 */
export function driveName(name: string): string {
  const drive = `${name}-data`;
  if (drive.length <= DRIVE_NAME_MAX) return drive;
  const hash = createHash("sha256").update(name).digest("hex").slice(0, 8);
  const head = name.slice(0, DRIVE_NAME_MAX - "-data".length - hash.length - 1);
  return `${head}-${hash}-data`;
}

/** The name of generation `n` of the core whose base Sandbox is `base`. */
export const generationName = (base: string, n: number) => (n === 0 ? base : `${base}-g${n}`);

/** The Sandbox of the core's live generation, as the base's tags name it. */
export function liveName(base: string, tags: Record<string, string> | undefined): string {
  return tags?.[LIVE_TAG] || base;
}

/** The live generation's number, from the base's tags. */
export function liveGeneration(tags: Record<string, string> | undefined): number {
  const n = Number(tags?.[GENERATION_TAG] ?? 0);
  return Number.isSafeInteger(n) && n >= 0 ? n : 0;
}

/** What the start script says to a start on a fenced or retired Drive (see `startScript`). */
export function handoverGuardScript(): string {
  return `# A Drive whose core was handed over never runs a core again; one being
# handed over runs none until the handover commits or aborts.
if [ -s "$data/moved" ]; then
  moved_to=$(sed -n 's/.*"successor":"\\([^"]*\\)".*/\\1/p' "$data/moved")
  fail moved "this core moved to \${moved_to:-$(head -c 300 "$data/moved")}"
fi
if [ -e "$data/handover-fence" ]; then
  fail transient "this core is being handed over ($(head -c 300 "$data/handover-fence"))"
fi
`;
}

/**
 * Stops the core in the Sandbox (the process the pid file names, if it runs
 * one of our cores): SIGTERM, which drains it, then SIGKILL after `$1`
 * seconds. Exits 0 once no core runs.
 *
 * @internal
 */
export function stopCoreScript(root = ""): string {
  const q = (s: string) => `'${s.replaceAll("'", `'\\''`)}'`;
  return `set -u
data=${q(`${root}/data`)}
run=${q(`${root}/tmp`)}
# Under the start lock, for the whole stop: a start that passed its fence
# check before the fence finishes first (and is stopped below), and no start
# begins until this one is done (and then sees the fence).
exec 9>"$run/jazz.lock"
flock 9
# Gone, or exited and not yet reaped by its parent (a zombie runs nothing).
running() { [ -e "/proc/$1" ] && [ "$(awk '{print $3}' "/proc/$1/stat" 2>/dev/null)" != Z ]; }
pid=$(cat "$run/jazz.pid" 2>/dev/null || true)
cmdline=$(tr '\\0' ' ' 2>/dev/null < "/proc/$pid/cmdline" || true)
# A start that just let go of the lock is still its start script for a
# moment, until it execs the core.
for _ in $(seq 50); do
  [ -n "$pid" ] && running "$pid" && [[ "$cmdline" == *jazz-start-* ]] || break
  sleep 0.1
  cmdline=$(tr '\\0' ' ' 2>/dev/null < "/proc/$pid/cmdline" || true)
done
if [ -n "$pid" ] && running "$pid" && [[ "$cmdline" == *"$data/bin/jazz-napi-"* || "$cmdline" == *jazz-start-* ]]; then
  kill -TERM "$pid" 2>/dev/null || true
  for _ in $(seq $(( \${1:-30} * 10 ))); do running "$pid" || exit 0; sleep 0.1; done
  kill -KILL "$pid" 2>/dev/null || true
  for _ in $(seq 50); do running "$pid" || exit 0; sleep 0.1; done
  exit 1
fi
exit 0
`;
}

/** What a handover needs of a Sandbox, beyond what the store uses. */
export interface HandoverSandbox {
  readonly status: string;
  readonly region: string;
  readonly tags?: Record<string, string>;
  domain(port: number): string;
  currentSession(): {
    startedAt: Date;
    timeout: number;
    extendTimeout(ms: number): Promise<void>;
  };
  runCommand(params: {
    cmd: string;
    args: string[];
    detached?: boolean;
    env?: Record<string, string>;
  }): Promise<{
    readonly exitCode: number | null;
    stdout(): Promise<string>;
  } | void>;
  writeFiles(files: { path: string; content: Buffer }[]): Promise<void>;
  readFileToBuffer(file: { path: string }): Promise<Buffer | null>;
  stop(): Promise<void>;
  update?(
    params: {
      tags?: Record<string, string>;
      snapshotExpiration?: number;
      keepLastSnapshots?: { count: number; expiration?: number };
    },
    opts?: { signal?: AbortSignal },
  ): Promise<void>;
  delete?(): Promise<void>;
}

export interface HandoverSdk {
  Sandbox: {
    get(params: Record<string, unknown>): Promise<HandoverSandbox>;
    create(params: Record<string, unknown>): Promise<HandoverSandbox>;
  };
  Drive: {
    get(
      params: Record<string, unknown>,
    ): Promise<{ readonly region: string; delete?(): Promise<void> }>;
    getOrCreate(
      params: Record<string, unknown>,
    ): Promise<{ readonly region: string; delete?(): Promise<void> }>;
  };
}

export interface HandoverParams {
  sdk: HandoverSdk;
  creds: Record<string, unknown>;
  /** The base Sandbox's name. */
  base: string;
  /** The running Sandbox that serves the core now. */
  source: HandoverSandbox;
  /** Its name. */
  sourceName: string;
  region: string;
  vcpus: number;
  idleMs: number;
  /** The Drive name for a Sandbox name. */
  driveName(name: string): string;
  maxDriveBytes: number;
  /** Writes and runs the start script in `sbx` (detached). */
  startServer(sbx: HandoverSandbox): Promise<void>;
  /**
   * Installs this version's core on a retired first Sandbox's Drive as its
   * newest, which starts there as a forwarder; rejects if it couldn't.
   */
  installForwarder?(sbx: HandoverSandbox, activate: boolean): Promise<void>;
  /**
   * Starts the forwarding core in a retired first Sandbox that runs (no
   * start script would: this version's refuses a moved Drive).
   */
  startForwarder?(sbx: HandoverSandbox): Promise<void>;
  /** Whether the core at `base` answers `/health` within `timeoutMs`. */
  healthy(base: string, timeoutMs: number): Promise<boolean>;
  /** Reports each phase. */
  onPhase?(phase: HandoverPhase, detail: string): void;
  /**
   * The latest the handover may still be running (ms since epoch): the copy
   * gives up early enough for the cutover to fit before it. Default: none
   * beyond the phases' own deadlines.
   */
  deadline?: number;
  /**
   * Checked throughout, before every phase and each second of the copy:
   * a reason to give up (e.g. the API token runs out), or `undefined`.
   */
  precondition?(): string | undefined;
  /**
   * The handover runs inside the source (its driver; see
   * vercel-handover-driver.ts): stopping or deleting the source ends it, so
   * that comes last, after `retired` was reported, and a retired generation's
   * Drive is left for the next handover's sweep (it can only be deleted once
   * its Sandbox let go of it). Default: false (a function drives it).
   */
  insideSource?: boolean;
  /** @internal Clock, for tests. */
  now?: () => number;
  /** @internal Sleep, for tests. */
  sleep?: (ms: number) => Promise<void>;
}

/** A handover that didn't happen, and why; the core keeps serving where it was. */
export class HandoverAborted extends Error {}

/**
 * A handover whose commit's outcome isn't known (its call failed, and
 * reading the base back didn't show the successor) or landed too late: the
 * source stays fenced until the fence is stale and settled by the base's
 * tags (`clearStaleFence`).
 */
export class HandoverUnsettled extends Error {}

/**
 * An error as a log line, with what Vercel's API answered when it was one
 * of its answers (`@vercel/sandbox`'s `APIError`: the HTTP status and body).
 */
export function describeError(error: unknown): string {
  const e = error as {
    message?: unknown;
    response?: { status?: unknown; statusText?: unknown };
    json?: unknown;
    text?: unknown;
  } | null;
  const status = typeof e?.response?.status === "number" ? e.response.status : undefined;
  if (status === undefined) return String(error);
  const body =
    e?.json !== undefined ? JSON.stringify(e.json) : typeof e?.text === "string" ? e.text : "";
  const message = typeof e?.message === "string" && e.message ? `${e.message} ` : "";
  return `${message}(HTTP ${status}${e?.response?.statusText ? ` ${String(e.response.statusText)}` : ""}${body ? `: ${body.slice(0, 500)}` : ""})`;
}

/** How many retired generations below the live one a handover's sweep looks at. */
const RETIRED_SWEEP = 3;

/** Vercel's limit on a Sandbox name (as in vercel-store.ts). */
const SANDBOX_NAME_MAX = 128;

interface AgentStatus {
  state: "starting" | "copying" | "following" | "finalizing" | "finished" | "failed";
  heartbeat: number;
  mainBytes: number;
  mainSent: number;
  wal: {
    sent: number;
    fileBytes: number;
    frames: number;
    caughtUpAt?: number | null;
  };
  error: string | null;
}

/**
 * Hand the core `source` serves over to a new generation. Resolves with the
 * successor's name once it serves the core; rejects with `HandoverAborted`
 * when the handover gave up and the source serves on (or with another error
 * if even that cleanup failed, which it says).
 */
export async function handOver(params: HandoverParams): Promise<string> {
  const { sdk, creds, base, source, sourceName } = params;
  const now = params.now ?? Date.now;
  const sleep = params.sleep ?? ((ms: number) => new Promise((r) => setTimeout(r, ms)));
  const attempt = randomUUID();
  const token = randomBytes(32).toString("hex");
  let phase: HandoverPhase = "claimed";
  const enter = (next: HandoverPhase, detail = "") => {
    phase = next;
    params.onPhase?.(next, detail);
  };
  /** Why the handover must give up now, if it must (see `precondition`). */
  const blocked = () => params.precondition?.();

  const baseSbx =
    sourceName === base ? source : await sdk.Sandbox.get({ name: base, resume: false, ...creds });
  if (!baseSbx.update) {
    throw new HandoverAborted(
      "this @vercel/sandbox has no Sandbox.update; handing a core over needs @vercel/sandbox 3.9.0 or later",
    );
  }
  // Only the Sandbox the base names may hand over.
  const live = liveName(base, baseSbx.tags);
  if (live !== sourceName) {
    throw new HandoverAborted(
      `vercel(): not handing core ${base} over from ${sourceName}: the base names ${live} as live`,
    );
  }
  const generation = liveGeneration(baseSbx.tags) + 1;
  const successorName = generationName(base, generation);
  if (successorName.length > SANDBOX_NAME_MAX) {
    throw new HandoverAborted(
      `handing over core ${base} isn't supported yet: its successor's name ${successorName} is longer than Vercel's ${SANDBOX_NAME_MAX} characters`,
    );
  }
  const successorDrive = params.driveName(successorName);
  const sourceSession = source.currentSession().startedAt.getTime();
  const statusFile = `/tmp/jazz-handover-${attempt}.json`;
  const finalizeFile = `/tmp/jazz-handover-${attempt}.finalize`;
  let successor: HandoverSandbox | undefined;
  /**
   * Whether this attempt began provisioning its successor (its Drive, then
   * its Sandbox): an abort then removes whatever of it exists by name, even
   * a Sandbox whose create call failed or timed out and landed anyway.
   */
  let provisioning = false;
  let fencedAt: number | undefined;
  let originalTrust: Buffer | null = null;
  /** The forwarding core's install during the copy (see `copying`). */
  let preinstalled: Promise<void> = Promise.resolve();

  /**
   * Whether the source's fence is still this handover's, and at least
   * `marginMs` from stale (when another instance may take it over).
   */
  const holdsFence = async (marginMs = 0) => {
    if (fencedAt === undefined) return false;
    const fence =
      (await source.readFileToBuffer({ path: FENCE_FILE }).catch(() => null))?.toString("utf8") ??
      "";
    return fence.includes(attempt) && now() - fencedAt < FENCE_STALE_MS - marginMs;
  };

  // Keeps a Sandbox's session from ending while the handover needs it, in
  // small steps: the source is the base's forwarder afterwards, and a long
  // extension would keep it running long after the handover, with no older
  // deployment using it. A retired base then stops within its idle timeout.
  const keepAwake = async (sbx: HandoverSandbox) => {
    const session = sbx.currentSession();
    const left = session.startedAt.getTime() + session.timeout - now();
    if (left < KEEP_AWAKE_MIN_LEFT_MS)
      await session.extendTimeout(KEEP_AWAKE_STEP_MS).catch(() => {});
  };
  const run = async (sbx: HandoverSandbox, script: string, ...args: string[]) => {
    const done = await sbx.runCommand({
      cmd: "bash",
      args: ["-c", script, "jazz-handover", ...args],
    });
    return done
      ? { exitCode: done.exitCode, stdout: await done.stdout() }
      : { exitCode: null, stdout: "" };
  };
  const agentStatus = async (): Promise<AgentStatus | undefined> => {
    const raw = await source.readFileToBuffer({ path: statusFile }).catch(() => null);
    if (!raw) return undefined;
    try {
      return JSON.parse(raw.toString("utf8")) as AgentStatus;
    } catch {
      return undefined;
    }
  };

  /**
   * Delete a Drive once its Sandbox let go of it: a Sandbox's stop or
   * delete detaches its Drive a little later, and until then Vercel refuses
   * (409).
   */
  const deleteDrive = async (drive: string) => {
    for (let i = 0; ; i++) {
      const handle = await sdk.Drive.get({ name: drive, ...creds }).catch(() => null);
      if (!handle?.delete) return;
      const refused = await handle.delete().then(
        () => undefined,
        (error: unknown) => error,
      );
      if (refused === undefined) return;
      if (i >= 30 || !/409|attached/i.test(String(refused))) throw refused;
      await sleep(2_000);
    }
  };

  /** Undo everything before the commit; the source serves on. */
  const abort = async (why: string): Promise<never> => {
    const problems: string[] = [];
    await run(
      source,
      `pkill -f ${AGENT_FILE} 2>/dev/null; rm -f /tmp/jazz-handover-*.finalize; exit 0`,
    ).catch((error) => problems.push(`stopping the source's agent: ${describeError(error)}`));
    if (fencedAt !== undefined) {
      // Unfence only our own fence: a stale-fence recovery may have cleared
      // it already, and a later handover may hold a new one.
      const fence =
        (await source.readFileToBuffer({ path: FENCE_FILE }).catch(() => null))?.toString("utf8") ??
        "";
      if (fence.includes(attempt)) {
        try {
          if (originalTrust)
            await source.writeFiles([{ path: TRUST_FILE, content: originalTrust }]);
          await run(source, `rm -f ${FENCE_FILE} ${TRUST_BEFORE_FENCE_FILE}`);
          await params.startServer(source);
        } catch (error) {
          problems.push(`unfencing the source: ${describeError(error)}`);
        }
      }
    }
    if (provisioning) {
      // Never live (the base names another Sandbox, or this commit never
      // landed): it holds nothing anyone uses.
      const created =
        successor ??
        (await sdk.Sandbox.get({ name: successorName, resume: false, ...creds }).catch(
          (error: unknown) => {
            if ((error as { response?: { status?: unknown } })?.response?.status !== 404)
              problems.push(`looking up ${successorName}: ${describeError(error)}`);
            return undefined;
          },
        ));
      if (created) {
        await created.stop().catch(() => {});
        await created
          .delete?.()
          .catch((error) => problems.push(`deleting ${successorName}: ${describeError(error)}`));
      }
      await deleteDrive(successorDrive).catch((error) =>
        problems.push(`deleting Drive ${successorDrive}: ${describeError(error)}`),
      );
    }
    enter("aborted", why);
    const message = `vercel(): handing core ${base} over from ${sourceName} to ${successorName} aborted: ${why}`;
    if (problems.length)
      throw new Error(`${message}; cleaning up also failed: ${problems.join("; ")}`);
    throw new HandoverAborted(message);
  };

  try {
    // ---- successor-created ----------------------------------------------
    const existing = await sdk.Sandbox.get({
      name: successorName,
      resume: false,
      ...creds,
    }).catch(() => null);
    // The successor's name is a generation past the live one: never live,
    // never the source. Checked anyway before anything of that name goes.
    if (successorName === live || successorName === sourceName) {
      throw new HandoverAborted(
        `vercel(): not handing core ${base} over: its next generation ${successorName} is the live one`,
      );
    }
    if (existing) {
      // Left by a handover that aborted without cleaning up: never live (the
      // base names another), so it holds nothing anyone uses.
      await existing.stop().catch(() => {});
      await existing.delete?.();
    }
    // A Drive left without its Sandbox, too (a delete that came too early).
    await deleteDrive(successorDrive);
    // Retired generations a driver in their own Sandbox left behind (see
    // `insideSource`): below the live one, so never live again; the base
    // stays. Best effort: a leftover costs storage, not correctness.
    for (let g = Math.max(1, generation - 1 - RETIRED_SWEEP); g < generation - 1; g++) {
      const retired = generationName(base, g);
      if (retired === live || retired === sourceName || retired === base) continue;
      // Only what is verifiably there or gone: a lookup that failed for
      // another reason leaves this generation to the next sweep.
      const leftover = await sdk.Sandbox.get({ name: retired, resume: false, ...creds }).then(
        (sbx) => ({ sbx }),
        (error: unknown) =>
          (error as { response?: { status?: unknown } })?.response?.status === 404
            ? { sbx: null }
            : undefined,
      );
      if (!leftover) continue;
      try {
        if (leftover.sbx) await leftover.sbx.delete?.();
        await deleteDrive(params.driveName(retired));
      } catch (error) {
        params.onPhase?.(
          "claimed",
          `deleting retired generation ${retired} failed; the next handover tries again: ${describeError(error)}`,
        );
      }
    }
    // Nothing is created that the attempt has no time left to use.
    if (params.deadline !== undefined && now() > params.deadline - CUTOVER_BUDGET_MS - 60_000) {
      return await abort("too little time is left before the handover's deadline to start it");
    }
    if (blocked()) return await abort(blocked()!);
    provisioning = true;
    await sdk.Drive.getOrCreate({
      name: successorDrive,
      region: params.region,
      maxSize: params.maxDriveBytes,
      ...creds,
    });
    successor = await sdk.Sandbox.create({
      name: successorName,
      region: params.region,
      image: "vercel/sandbox/node:24",
      ports: [VERCEL_CORE_PORT_FOR_HANDOVER, HANDOVER_PORT],
      resources: { vcpus: params.vcpus },
      timeout: SUCCESSOR_SESSION_MS,
      persistent: true,
      // Its snapshot never expires: Vercel removes a Sandbox whose snapshot
      // expired, and the base would then name one that is gone.
      snapshotExpiration: 0,
      keepLastSnapshots: { count: 1, expiration: 0 },
      mounts: { "/data": { drive: successorDrive, mode: "read-write" } },
      tags: { "jazz-core": base, [GENERATION_TAG]: String(generation) },
      ...creds,
    });
    const agent = Buffer.from(HANDOVER_AGENT);
    await successor.writeFiles([{ path: AGENT_FILE, content: agent }]);
    await successor.runCommand({
      cmd: "bash",
      args: [
        "-c",
        `exec node ${AGENT_FILE} receive /data ${HANDOVER_PORT} >>/data/handover.log 2>&1`,
      ],
      detached: true,
      env: { JAZZ_HANDOVER_TOKEN: token },
    });
    const receiver = successor.domain(HANDOVER_PORT);
    const receiverUp = await until(now, sleep, 60_000, async () => {
      const response = await fetch(`${receiver}/handover/status`, {
        headers: { authorization: `Bearer ${token}` },
        signal: AbortSignal.timeout(3_000),
      }).catch(() => undefined);
      return response?.ok === true;
    });
    if (!receiverUp) return await abort(`the successor's agent did not answer at ${receiver}`);
    enter("successor-created", successorName);
    if (blocked()) return await abort(blocked()!);

    // ---- copying ----------------------------------------------------------
    originalTrust = await source.readFileToBuffer({ path: TRUST_FILE });
    await source.writeFiles([{ path: AGENT_FILE, content: agent }]);
    await source.runCommand({
      cmd: "bash",
      args: [
        "-c",
        `exec node ${AGENT_FILE} send /data ${receiver} ${statusFile} ${finalizeFile} >>/data/handover.log 2>&1`,
      ],
      detached: true,
      env: { JAZZ_HANDOVER_TOKEN: token },
    });
    enter("copying");
    // The forwarding core, ready before the cutover (not yet the Drive's
    // core): retiring the first Sandbox then only switches to it.
    preinstalled =
      sourceName === base && params.installForwarder
        ? params.installForwarder(source, false).catch(() => {})
        : Promise.resolve();
    const copyDeadline = Math.min(
      now() + COPY_DEADLINE_MS,
      (params.deadline ?? Infinity) - CUTOVER_BUDGET_MS,
    );
    let status: AgentStatus | undefined;
    for (;;) {
      await keepAwake(source);
      await keepAwake(successor);
      status = await agentStatus();
      if (status?.state === "failed")
        return await abort(`the source's agent failed: ${status.error}`);
      const why = blocked();
      if (why) return await abort(why);
      if (status && now() - status.heartbeat > AGENT_SILENT_MS) {
        return await abort(`the source's agent went silent ${now() - status.heartbeat} ms ago`);
      }
      // Caught up: a pass of the agent's (by its own clock) reached the end
      // of the WAL's intact frames recently.
      const caughtUpAt = status?.wal.caughtUpAt;
      if (
        status?.state === "following" &&
        typeof caughtUpAt === "number" &&
        status.heartbeat - caughtUpAt <= CAUGHT_UP_WITHIN_MS
      )
        break;
      if (now() > copyDeadline)
        return await abort(
          `the copy did not catch up by its deadline (${COPY_DEADLINE_MS} ms, or ${CUTOVER_BUDGET_MS} ms before the handover's own)`,
        );
      await sleep(1_000);
    }
    enter(
      "caught-up",
      `${status.mainBytes} bytes of database, ${status.wal.frames} WAL frames so far`,
    );

    // ---- fenced -----------------------------------------------------------
    if (blocked()) return await abort(blocked()!);
    // The source must still be the session this handover claimed.
    if (source.currentSession().startedAt.getTime() !== sourceSession) {
      return await abort("the source's session changed during the copy");
    }
    fencedAt = now();
    await source.writeFiles([
      {
        path: FENCE_FILE,
        content: Buffer.from(fenceFile(attempt, successorName, fencedAt)),
      },
      ...(originalTrust ? [{ path: TRUST_BEFORE_FENCE_FILE, content: originalTrust }] : []),
      {
        path: TRUST_FILE,
        content: Buffer.from(`${fencedTrust(successorName)}\n`),
      },
    ]);
    const stopped = await run(source, stopCoreScript(), "30");
    if (stopped.exitCode !== 0) return await abort("the source's core did not stop");
    enter("fenced", `the source's core stopped ${now() - fencedAt} ms after the fence`);

    // ---- verified ---------------------------------------------------------
    await source.writeFiles([{ path: finalizeFile, content: Buffer.from(attempt) }]);
    let final: AgentStatus | undefined;
    const verified = await until(
      now,
      sleep,
      30_000,
      async () => {
        final = await agentStatus();
        return final?.state === "finished" || final?.state === "failed";
      },
      100,
    );
    if (!verified || final?.state !== "finished") {
      return await abort(
        `the successor did not verify the copy: ${final?.error ?? "no answer in 30 s"}`,
      );
    }
    enter("verified");

    // ---- successor-serving ------------------------------------------------
    await params.startServer(successor);
    const serving = await params.healthy(
      successor.domain(VERCEL_CORE_PORT_FOR_HANDOVER),
      Math.max(1_000, fencedAt + FENCE_COMMIT_DEADLINE_MS - now() - 5_000),
    );
    if (!serving) return await abort("the successor's core did not answer /health");
    enter("successor-serving");

    // ---- committed ----------------------------------------------------------
    const fence =
      (await source.readFileToBuffer({ path: FENCE_FILE }).catch(() => null))?.toString("utf8") ??
      "";
    if (!fence.includes(attempt))
      return await abort("the source's fence was cleared by another instance");
    if (now() - fencedAt > FENCE_COMMIT_DEADLINE_MS) {
      return await abort(
        `the cutover took ${now() - fencedAt} ms, past the ${FENCE_COMMIT_DEADLINE_MS} ms commit deadline`,
      );
    }
    // Aborted when it times out, so it can't land much later (the driver,
    // unlike a frozen function, is still there to settle the fence after).
    const commitCall = new AbortController();
    const update = baseSbx.update(
      {
        tags: {
          ...baseSbx.tags,
          [LIVE_TAG]: successorName,
          [GENERATION_TAG]: String(generation),
        },
        // The base is never resumed again, and Vercel removes a Sandbox whose
        // snapshot expired: its snapshot never expires, so its tags, the
        // core's address, stay.
        snapshotExpiration: 0,
        keepLastSnapshots: { count: 1, expiration: 0 },
      },
      { signal: commitCall.signal },
    );
    const failed = await Promise.race([
      update.then(
        () => undefined,
        (error: unknown) => ({ error }),
      ),
      sleep(COMMIT_CALL_TIMEOUT_MS).then(() => {
        commitCall.abort();
        return {
          error: new Error(`the commit's API call took over ${COMMIT_CALL_TIMEOUT_MS} ms`),
        };
      }),
    ]);
    if (failed) {
      // A failed call may still have been applied (a timeout, a 5xx after
      // the write). Only a read-back that names the successor settles it
      // here; anything else, even a read-back that names the source (it may
      // be stale), leaves both sides as they are: the source fenced (no core
      // runs on it), the successor and its Drive in place. An instance that
      // finds the fence stale settles it by the base's tags then (see
      // `clearStaleFence`).
      const readBack = await sdk.Sandbox.get({
        name: base,
        resume: false,
        ...creds,
      }).then(
        (b) => liveName(base, b.tags),
        () => undefined,
      );
      if (readBack !== successorName) {
        phase = "committed";
        throw new HandoverUnsettled(
          `vercel(): handing core ${base} over to ${successorName}: the commit failed (${String(failed.error)}), and the base names ${readBack ?? "nothing readable"}; nothing was deleted, and the source stays fenced until a wake settles it by the base's tags in ${FENCE_STALE_MS / 1000} s`,
        );
      }
    }
    // The commit landed. If it landed late, after another instance took the
    // fence over (a frozen function, a slow API), the source may have served
    // writes since: it is left exactly as it is, for a person to reconcile.
    if (!(await holdsFence())) {
      phase = "committed";
      throw new Error(
        `vercel(): handing core ${base} over to ${successorName}: the commit landed after the source's fence was taken over; ${sourceName} may hold writes the successor lacks. Nothing was retired or deleted: reconcile by hand (see the base Sandbox's ${LIVE_TAG} tag)`,
      );
    }
    enter(
      "committed",
      `${successorName} serves core ${base}, ${now() - fencedAt} ms after the fence`,
    );
  } catch (error) {
    if (COMMITTED.has(phase)) throw error;
    if (error instanceof HandoverAborted) throw error;
    return await abort(describeError(error));
  }

  // ---- retired ------------------------------------------------------------
  // Best effort: the commit already moved every lookup to the successor, and
  // the fence keeps any core off the source's Drive whatever happens here.
  // Each step that can't be undone runs only while the fence is still this
  // handover's, with time to spare: never on a source someone else took over.
  try {
    const stillOurs = async () => {
      if (!(await holdsFence(RETIRE_MARGIN_MS))) {
        throw new Error("its fence is no longer this handover's, or nearly stale");
      }
    };
    // The source says where its core went before its fence goes; until then
    // `clearStaleFence` reads the base's tags before it unfences.
    await stillOurs();
    await retry(() => source.writeFiles(retiredFiles(successorName, base)));
    await stillOurs();
    // The first Sandbox forwards: deployments that know only its name reach
    // the live core through it. Its newest core forwards instead of opening
    // the store, and older start scripts run it once they trust it again.
    // Without that core, the trust stays fenced and nothing starts there.
    let forwarding = false;
    if (sourceName === base && params.installForwarder) {
      await preinstalled;
      const installed = await params.installForwarder(source, true).then(
        () => true,
        (error: unknown) => {
          params.onPhase?.(
            "committed",
            `installing the forwarding core on ${sourceName} failed, so older deployments can't reach the core through it: ${describeError(error)}`,
          );
          return false;
        },
      );
      if (installed) {
        await stillOurs();
        const trusted = await source
          .readFileToBuffer({ path: TRUST_BEFORE_FENCE_FILE })
          .catch(() => null);
        if (trusted) await source.writeFiles([{ path: TRUST_FILE, content: trusted }]);
        forwarding = true;
      }
    }
    // A stopped Sandbox must not be touched again (that resumes it), so the
    // fence goes before the stop.
    await run(source, `rm -f ${FENCE_FILE} ${TRUST_BEFORE_FENCE_FILE} /tmp/jazz-handover-*`);
    // A first Sandbox that forwards starts its forwarder now, rather than
    // stopping and waiting for an older deployment to wake it: their
    // requests reach the live core again right away. It stops on its own
    // once nothing keeps its session alive.
    const forwarderStarted =
      forwarding &&
      !!params.startForwarder &&
      (await params.startForwarder(source).then(
        () => true,
        (error: unknown) => {
          params.onPhase?.(
            "committed",
            `starting the forwarder on ${sourceName} failed; it starts when an older deployment wakes it: ${describeError(error)}`,
          );
          return false;
        },
      ));
    // Generation 0 stays: older versions look a core up by its name only, and
    // must find a Sandbox that says it moved, not none (which would create one).
    if (params.insideSource) {
      // The driver runs in the source: whatever ends the source ends it too,
      // so `retired` is reported first. A later generation's Drive outlives
      // its Sandbox here; the next handover's sweep deletes it.
      enter("retired", sourceName);
      if (sourceName !== base) await source.delete?.();
      else if (!forwarderStarted) await source.stop();
      return successorName;
    }
    if (!forwarderStarted) await source.stop();
    if (sourceName !== base) {
      await source.delete?.();
      await deleteDrive(params.driveName(sourceName));
    }
    enter("retired", sourceName);
  } catch (error) {
    // Still committed; the source stays as it is (fenced unless it says
    // where it moved), and a wake that finds its fence stale settles it by
    // the base's tags (see `clearStaleFence`).
    params.onPhase?.(
      "committed",
      `retiring ${sourceName} failed, so it stays: ${describeError(error)}`,
    );
  }
  return successorName;
}

/**
 * Settle a fence another instance's handover left behind (its function died,
 * or its commit's outcome was unknown) once it is `FENCE_STALE_MS` old, when
 * that handover can no longer commit:
 *
 * - if the base's tags name another Sandbox, the handover did commit: the
 *   source is marked as moved there (and stays fenced from older versions
 *   by its trust file), never unfenced;
 * - if they name this Sandbox, it didn't: the trust comes back, the fence
 *   goes, and the core may start here again;
 * - if they can't be read, nothing changes.
 */
/** How a stale-fence settle takes a handover's uncommitted successor out of the way. */
export interface SuccessorRemoval {
  /** Stops its Sandbox; resolves when there is none. */
  stop(name: string): Promise<void>;
  /** Deletes its Sandbox, never its Drive; resolves when there is none. */
  deleteSandbox(name: string): Promise<void>;
}

export async function clearStaleFence(
  sbx: Pick<HandoverSandbox, "readFileToBuffer" | "writeFiles" | "runCommand">,
  /** This Sandbox's name. */
  self: string,
  /** The core's first Sandbox. */
  base: string,
  /** The Sandbox the base's tags name as live; rejects when they can't be read. */
  live: () => Promise<string>,
  now: number = Date.now(),
  /**
   * Takes the handover's successor out of the way before the source is
   * unfenced, so that a commit landing even later (its function frozen past
   * every deadline) names a Sandbox that is gone, never a second core with
   * an older copy. Each rejects when it couldn't: then nothing is unfenced.
   * Never its Drive: the tags may name the successor by the time it goes
   * (a commit that landed meanwhile, or a stale read of the tags), and its
   * Drive is then the live store. A later handover's leftover sweep deletes
   * the Drive, once the tags verifiably name another Sandbox.
   */
  successor?: SuccessorRemoval,
): Promise<"none" | "fresh" | "unknown" | "unfenced" | "moved"> {
  const raw = (await sbx.readFileToBuffer({ path: FENCE_FILE }).catch(() => null))?.toString(
    "utf8",
  );
  if (raw === undefined) return "none";
  let fence: { format?: unknown; since?: unknown; successor?: unknown } | undefined;
  try {
    fence = JSON.parse(raw);
  } catch {
    fence = undefined;
  }
  if (fence?.format !== HANDOVER_FORMAT || typeof fence.since !== "number") {
    // Another version's fence, or a damaged one: never settled here.
    console.warn(
      `jazz: vercel(): leaving a handover fence this version doesn't read (${raw.slice(0, 200)}); a newer jazz-tools settles it, or delete ${FENCE_FILE} by hand once no handover runs`,
    );
    return "unknown";
  }
  if (now - fence.since < FENCE_STALE_MS) return "fresh";
  const current = await live().catch(() => undefined);
  if (current === undefined) return "unknown";
  const markMoved = async (to: string) => {
    await sbx.writeFiles(retiredFiles(to, base));
    await sbx.runCommand({
      cmd: "bash",
      args: ["-c", `pkill -f ${AGENT_FILE} 2>/dev/null; rm -f ${FENCE_FILE}; exit 0`],
    });
    return "moved" as const;
  };
  if (current !== self) return markMoved(current);
  if (typeof fence.successor === "string" && fence.successor !== self) {
    const next = fence.successor;
    if (!successor) return "unknown";
    // 1. Stop it: undone by any wake if it turns out to be live.
    try {
      await successor.stop(next);
    } catch (error) {
      console.warn(
        `jazz: vercel(): not unfencing ${self}: its handover's successor ${next} couldn't be stopped (${describeError(error)})`,
      );
      return "unknown";
    }
    // 2. The tags may have changed meanwhile: a commit that landed makes the
    //    successor live, merely stopped, and the source moved.
    const afterStop = await live().catch(() => undefined);
    if (afterStop === undefined) return "unknown";
    if (afterStop !== self) return markMoved(afterStop);
    // 3. Its Sandbox goes, so a commit landing later can't resume an old
    //    copy; its Drive stays.
    try {
      await successor.deleteSandbox(next);
    } catch (error) {
      console.warn(
        `jazz: vercel(): not unfencing ${self}: its handover's successor ${next} couldn't be deleted (${describeError(error)})`,
      );
      return "unknown";
    }
    // 4. Only a source the tags still name is unfenced.
    const again = await live().catch(() => undefined);
    if (again !== self) {
      if (again !== undefined) {
        console.error(
          `jazz: vercel(): core ${base}'s handover to ${next} committed while its stale fence was being settled, and ${next}'s Sandbox was deleted. Its Drive holds the live store and was kept: create a Sandbox named ${next} with that Drive to bring the core back. ${self} stays fenced.`,
        );
      }
      return "unknown";
    }
  }
  const before = await sbx.readFileToBuffer({ path: TRUST_BEFORE_FENCE_FILE }).catch(() => null);
  if (before) await sbx.writeFiles([{ path: TRUST_FILE, content: before }]);
  await sbx.runCommand({
    cmd: "bash",
    args: [
      "-c",
      `pkill -f ${AGENT_FILE} 2>/dev/null; rm -f ${FENCE_FILE} ${TRUST_BEFORE_FENCE_FILE}; exit 0`,
    ],
  });
  return "unfenced";
}

/** `f`, tried up to 3 times. */
async function retry<T>(f: () => Promise<T>): Promise<T> {
  for (let i = 0; ; i++) {
    try {
      return await f();
    } catch (error) {
      if (i >= 2) throw error;
      await new Promise((r) => setTimeout(r, 500 * (i + 1)));
    }
  }
}

/** Poll `check` every `everyMs` until it holds or `timeoutMs` passed. */
async function until(
  now: () => number,
  sleep: (ms: number) => Promise<void>,
  timeoutMs: number,
  check: () => Promise<boolean>,
  everyMs = 500,
): Promise<boolean> {
  const deadline = now() + timeoutMs;
  for (;;) {
    if (await check()) return true;
    if (now() > deadline) return false;
    await sleep(everyMs);
  }
}

/** The core's own port (`VERCEL_CORE_PORT` in vercel-store.ts, which imports this module). */
const VERCEL_CORE_PORT_FOR_HANDOVER = 1625;
