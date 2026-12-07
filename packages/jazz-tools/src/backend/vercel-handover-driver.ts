// The handover driver: the process that hands a `vercel()` core over to a
// fresh Sandbox (see vercel-handover.ts) from inside the Sandbox that serves
// it now (the *source*). A web function only triggers it (see
// `triggerScript`) and reads its state; it never drives a handover itself,
// since Vercel freezes a function instance that has no request in flight,
// and a handover frozen half-way failed the first time one ran for real.
//
// # One driver per source session
//
// The trigger starts the driver under `flock -n` on a lock file of the
// source's session, so however many function instances trigger it at once,
// one driver runs. The driver also holds the session's handover claim, the
// file through which jazz-tools 2.0.0-beta.7 to beta.8 functions claim a
// handover, as a directory: their claim (`set -C; : >`) and their release
// (`rm -f`) both fail on it, so none of them starts a handover of this
// session alongside the driver, or deletes its successor by name. A claim
// one of them already holds (a plain file) is never taken over: a frozen
// instance thawing later would run its abort, deleting the successor by
// name. The driver waits instead, and says so.
//
// # States
//
// Persisted in `<dir>/state-<session>.json` (the source's /tmp, so they last
// as long as the session they're about) at every transition:
//
// ```
//                 ┌───────────────── waiting-token / waiting-claim ◄──┐
//                 ▼                                                    │
// starting ──► claimed ──► successor-created ──► copying ──► caught-up ──► fenced ──► verified ──► successor-serving ──► committed ──► retired
//                 │                │                │            │            │            │                │                     │
//                 └────────────────┴────────────────┴────────────┴────────────┴────────────┴────────────────┴──► aborted ──► backoff ──► claimed …
//                                                                                                   (commit's outcome unknown) │
//                                                                                                             settling ◄───────┘
// any waiting or backoff state, once no attempt fits before the session limit ──► gave-up (the core restarts cold then)
// the base names another Sandbox as live ──► not-live
// ```
//
// - `waiting-token`: no Vercel API token with time left. Only backend
//   requests bring one (each trigger drops the function's): a core without
//   traffic gets none, and then doesn't hand over. An idle core stops on its
//   own anyway and starts fresh on its next request.
// - `waiting-claim`: a function of an earlier jazz-tools version holds this
//   session's handover claim (see above).
// - `claimed` … `retired`, `aborted`: the phases of one attempt, as
//   `handOver` reports them. An attempt has a deadline (`ATTEMPT_MAX_MS`,
//   and never past the session limit less `FINAL_MARGIN_MS`); each phase
//   has its own inside it (vercel-handover.ts).
// - `backoff`: an attempt aborted (the source serves on); the next starts
//   after `BACKOFF_MS`, growing per attempt.
// - `settling`: the commit's outcome is unknown (its call failed, or the
//   driver restarted after the fence). The driver waits until the fence is
//   stale (no commit can land any more), then settles it by the base's tags
//   (`clearStaleFence`): committed → retired; not → aborted, the source's
//   core started again, and another attempt.
// - `gave-up`: no attempt fits before the session limit. The core restarts
//   cold at that limit: the declared fallback, logged.
// - `not-live`: the base names another Sandbox; nothing to hand over.
//
// A driver that restarts (it crashed, or was killed) reads the state: before
// the fence it abandons the attempt (stops the source's agent; the next
// attempt deletes the successor it left) and tries again; from the fence on
// it settles, as above. `retired`, `gave-up` and `not-live` are final for
// the session.
//
// The driver keeps both Sandboxes' sessions alive while an attempt runs
// (`handOver` extends them), and the source's while it settles.

import * as fs from "node:fs";
import * as path from "node:path";
import {
  FENCE_STALE_MS,
  HandoverAborted,
  HandoverUnsettled,
  describeError,
  type HandoverParams,
  type HandoverPhase,
} from "./vercel-handover.js";

/** The format of the driver's config and state files. */
export const DRIVER_FORMAT = 1;
/** Where the driver keeps its files in the source Sandbox. */
export const DRIVER_DIR = "/tmp/jazz-driver";
/** Vercel's maximum session length (Pro and Enterprise). */
export const SESSION_LIMIT_MS = 24 * 60 * 60_000;
/** No handover runs closer than this to the session limit. */
export const FINAL_MARGIN_MS = 10 * 60_000;
/** One attempt's deadline, from its start. */
export const ATTEMPT_MAX_MS = 45 * 60_000;
/** An attempt starts only with at least this long left before its latest deadline. */
export const MIN_ATTEMPT_MS = 5 * 60_000;
/** The waits between attempts: the n-th failure waits the n-th (the last one from then on). */
export const BACKOFF_MS = [60_000, 2 * 60_000, 4 * 60_000, 8 * 60_000, 15 * 60_000] as const;
/** An attempt starts only with a token that has this long left. */
export const TOKEN_MIN_START_MS = 5 * 60_000;
/** An attempt gives up (before its fence) once its token has less than this left. */
export const TOKEN_MIN_LEFT_MS = 2 * 60_000;
/** How often a waiting driver looks again. */
export const WAIT_POLL_MS = 15_000;
/** How many transitions the state file keeps. */
const HISTORY = 60;

export type DriverPhase =
  | "starting"
  | "waiting-token"
  | "waiting-claim"
  | HandoverPhase
  | "backoff"
  | "settling"
  | "not-live"
  | "gave-up";

/** Phases after which this session never hands over again. */
export const FINAL: ReadonlySet<DriverPhase> = new Set(["retired", "gave-up", "not-live"]);
/** Phases of an attempt before its fence: a restart abandons it. */
const BEFORE_FENCE: ReadonlySet<DriverPhase> = new Set([
  "claimed",
  "successor-created",
  "copying",
  "caught-up",
]);
/** Phases from the fence on: a restart settles the fence first. */
const FROM_FENCE: ReadonlySet<DriverPhase> = new Set([
  "fenced",
  "verified",
  "successor-serving",
  "committed",
  "settling",
]);

/** What the trigger writes for the driver: everything it needs that only the function knows. */
export interface DriverConfig {
  format: typeof DRIVER_FORMAT;
  /** The core's first Sandbox. */
  base: string;
  /** The source: the Sandbox the driver runs in. */
  sourceName: string;
  /** The source's session (its start, ms since epoch). */
  session: number;
  region: string;
  vcpus: number;
  idleMs: number;
  maxDriveBytes: number;
  /** The session limit this driver plans for. Default `SESSION_LIMIT_MS`. */
  sessionLimitMs?: number;
  /** The start script of the triggering deployment's core, for the successor (and the source, after an abort). */
  startScript: string;
  /** Its environment (the blob store's credential, if any). */
  startEnv?: Record<string, string>;
  /** For a source that is the base: installing and starting its forwarding core. */
  forwarder?: { installInactive: string; installActive: string; start: string };
}

export interface DriverState {
  format: typeof DRIVER_FORMAT;
  session: number;
  phase: DriverPhase;
  detail: string;
  /** When it entered `phase`. */
  at: number;
  /** Attempts started this session. */
  attempt: number;
  /** The current attempt's deadline. */
  deadline?: number;
  /** When the next attempt may start (`backoff`). */
  nextAttemptAt?: number;
  /** The last attempt's failure. */
  lastError?: string;
  /** The live Sandbox once handed over. */
  successor?: string;
  /** The latest transitions, oldest first. */
  history: { at: number; phase: DriverPhase; detail: string }[];
}

/** A Vercel API token the driver may use, and when it expires (`Infinity`: unknown, e.g. an access token). */
export interface DriverToken {
  token: string;
  teamId?: string;
  projectId?: string;
  expiresAt: number;
}

/** What the driver's state machine runs on (real ones in vercel-handover-driver-main.ts). */
export interface DriverDeps {
  config: DriverConfig;
  now(): number;
  sleep(ms: number): Promise<void>;
  log(line: string): void;
  readState(): DriverState | undefined;
  writeState(state: DriverState): void;
  /** The freshest token with time left, if any. */
  token(): DriverToken | undefined;
  /** Takes (or keeps) the session's handover claim; `held`: an earlier version's function holds it. */
  claim(): "ours" | "held";
  /** The Sandbox the base's tags name as live; rejects when they can't be read. */
  live(): Promise<string>;
  /**
   * One attempt: `handOver` with the driver's parameters filled in, and
   * `deadline`, `precondition` and `onPhase` as given.
   */
  handOver(params: Pick<HandoverParams, "deadline" | "precondition" | "onPhase">): Promise<string>;
  /** Settles the source's fence by the base's tags (`clearStaleFence`). */
  settle(): Promise<"none" | "fresh" | "unknown" | "unfenced" | "moved">;
  /** Starts the source's core again (after it was unfenced). */
  startCore(): Promise<void>;
  /** Stops an abandoned attempt's agent in the source. */
  stopAgent(): Promise<void>;
  /** Whether the source's Drive has a handover fence (`/data/handover-fence`). */
  fenced(): Promise<boolean>;
  /** Keeps the source's session from ending (while settling); best effort. */
  keepSourceAwake(): Promise<void>;
  /** Ends the source once its core moved (stop, or delete for a later generation). */
  retireSource(): Promise<void>;
}

const iso = (ms: number) => new Date(ms).toISOString();

/**
 * Runs the source session's handover to its end (see the top of this file):
 * resolves with the final state, `retired`, `gave-up` or `not-live`.
 */
export async function runDriver(d: DriverDeps): Promise<DriverState> {
  const { config } = d;
  if (config.format !== DRIVER_FORMAT) {
    throw new Error(
      `jazz handover-driver: config format ${String(config.format)} isn't supported by this driver (format ${DRIVER_FORMAT})`,
    );
  }
  const limit = config.session + (config.sessionLimitMs ?? SESSION_LIMIT_MS);
  /** No attempt runs past this. */
  const hardStop = limit - FINAL_MARGIN_MS;
  let state: DriverState = d.readState() ?? {
    format: DRIVER_FORMAT,
    session: config.session,
    phase: "starting",
    detail: "",
    at: d.now(),
    attempt: 0,
    history: [],
  };
  if (state.session !== config.session) {
    throw new Error(
      `jazz handover-driver: the state file is for session ${state.session}, not ${config.session}`,
    );
  }
  const enter = (phase: DriverPhase, detail: string, extra: Partial<DriverState> = {}) => {
    const at = d.now();
    state = {
      ...state,
      ...extra,
      phase,
      detail,
      at,
      history: [...state.history, { at, phase, detail }].slice(-HISTORY),
    };
    d.writeState(state);
    d.log(`${phase}${detail ? `: ${detail}` : ""}`);
  };

  const giveUp = (why: string) =>
    enter(
      "gave-up",
      `${why}; the core restarts cold at the session limit (${iso(limit)}), the declared fallback`,
    );

  /** Why an attempt must stop now, about its token (see `precondition`). */
  const tokenProblem = (minLeft: number) => {
    const token = d.token();
    if (!token) return "no Vercel API token is left (only backend requests bring one)";
    const left = token.expiresAt - d.now();
    if (left < minLeft) {
      return `the Vercel API token expires in ${Math.max(0, Math.round(left / 1000))} s and no fresher one came (only backend requests bring one)`;
    }
    return undefined;
  };

  /**
   * Settle the source's fence once it is stale. Resolves with whether the
   * core moved (retire the source) or the source serves on.
   */
  const settle = async (why: string): Promise<"moved" | "serves"> => {
    enter("settling", why);
    for (;;) {
      await d.keepSourceAwake();
      const settled = await d.settle().catch((error: unknown) => {
        d.log(`settling the fence failed, trying again: ${describeError(error)}`);
        return "unknown" as const;
      });
      if (settled === "moved") return "moved";
      // The source serves on: its core is started (again: a start is a
      // no-op on a core that runs), whatever stopped it.
      const serves = async () => {
        try {
          await d.startCore();
          return true;
        } catch (error) {
          d.log(`starting the source's core failed, trying again: ${describeError(error)}`);
          return false;
        }
      };
      if (settled === "unfenced" && (await serves())) return "serves";
      if (settled === "none") {
        // No fence: either it was settled already, or the commit retired the
        // source. The tags say which.
        const live = await d.live().catch(() => undefined);
        if (live === config.sourceName && (await serves())) return "serves";
        if (live !== undefined && live !== config.sourceName) return "moved";
      }
      // "fresh": a commit may still land; "unknown": the tags or the
      // successor can't be read or removed. Either way, later.
      if (d.now() >= limit) {
        giveUp("the fence couldn't be settled before the session limit");
        throw new SettleFailed();
      }
      await d.sleep(
        settled === "fresh" ? Math.min(WAIT_POLL_MS, FENCE_STALE_MS / 6) : WAIT_POLL_MS,
      );
    }
  };

  const retired = async (detail: string) => {
    enter("retired", detail);
    await d
      .retireSource()
      .catch((error: unknown) =>
        d.log(`stopping the retired source failed: ${describeError(error)}`),
      );
    return state;
  };

  const backoff = (why: string) => {
    const wait = BACKOFF_MS[Math.min(state.attempt, BACKOFF_MS.length) - 1] ?? BACKOFF_MS[0];
    const next = d.now() + wait;
    if (next > hardStop - MIN_ATTEMPT_MS) {
      giveUp(
        `attempt ${state.attempt} failed (${why}), and no further attempt fits before ${iso(hardStop)}`,
      );
      return;
    }
    enter("backoff", `attempt ${state.attempt} failed: ${why}; the next starts at ${iso(next)}`, {
      nextAttemptAt: next,
      lastError: why,
    });
  };

  try {
    // ---- after a restart -------------------------------------------------
    if (FINAL.has(state.phase)) return state;
    // A driver that stopped between writing the fence and recording it
    // left a fenced source in a phase before the fence: it settles too.
    if (BEFORE_FENCE.has(state.phase) && (await d.fenced())) {
      state = { ...state, phase: "fenced" };
    }
    if (BEFORE_FENCE.has(state.phase)) {
      await d
        .stopAgent()
        .catch((error: unknown) =>
          d.log(`stopping the abandoned attempt's agent failed: ${describeError(error)}`),
        );
      enter(
        "aborted",
        `the driver restarted during ${state.phase}; attempt ${state.attempt} is abandoned (the next attempt deletes its successor)`,
      );
      backoff(`the driver restarted during attempt ${state.attempt}`);
    } else if (FROM_FENCE.has(state.phase)) {
      const outcome = await settle(
        `the driver restarted during ${state.phase}; settling the fence by the base's tags once it is stale`,
      );
      if (outcome === "moved")
        return await retired("the commit had landed: the source is marked moved");
      enter(
        "aborted",
        "the commit had not landed: the source is unfenced and its core started again",
      );
      backoff(`attempt ${state.attempt} ended unsettled`);
    } else if (state.phase === "starting") {
      enter(
        "starting",
        `driving the handover of session ${iso(config.session)} until ${iso(hardStop)}`,
      );
    }

    // ---- attempts --------------------------------------------------------
    for (;;) {
      if (FINAL.has(state.phase)) return state;
      const t = d.now();
      if (t > hardStop - MIN_ATTEMPT_MS) {
        giveUp(`no attempt fits before ${iso(hardStop)} any more`);
        return state;
      }
      if (state.nextAttemptAt !== undefined && t < state.nextAttemptAt) {
        await d.sleep(Math.min(state.nextAttemptAt - t, WAIT_POLL_MS));
        continue;
      }
      if (d.claim() === "held") {
        // The earlier version's handover may have committed meanwhile:
        // then there is nothing left to hand over from here.
        const live = await d.live().catch(() => undefined);
        if (live !== undefined && live !== config.sourceName) {
          enter(
            "not-live",
            `the base names ${live} as live, not this Sandbox: nothing to hand over`,
          );
          return state;
        }
        if (state.phase !== "waiting-claim") {
          enter(
            "waiting-claim",
            "a function of an earlier jazz-tools version holds this session's handover claim; waiting for it to finish or let go (never taken over: its abort would delete the successor by name)",
          );
        }
        await d.sleep(WAIT_POLL_MS);
        continue;
      }
      const noToken = tokenProblem(TOKEN_MIN_START_MS);
      if (noToken) {
        if (state.phase !== "waiting-token") {
          enter(
            "waiting-token",
            `${noToken}; no handover starts until a backend request brings a fresh one (no traffic, no handover)`,
          );
        }
        await d.sleep(WAIT_POLL_MS);
        continue;
      }
      // A fence no attempt of this driver holds any more (an abort whose
      // cleanup failed, or a restart from `aborted` or `backoff`): settled
      // before anything else, so no attempt copies from a fenced source.
      if (await d.fenced()) {
        const outcome = await settle(
          "a handover fence is on the source's Drive though no attempt holds it; settling it by the base's tags once it is stale",
        );
        if (outcome === "moved")
          return await retired("the commit had landed: the source is marked moved");
        continue;
      }
      let live: string;
      try {
        live = await d.live();
      } catch (error) {
        state.attempt++;
        backoff(`the base's tags couldn't be read: ${describeError(error)}`);
        continue;
      }
      if (live !== config.sourceName) {
        enter("not-live", `the base names ${live} as live, not this Sandbox: nothing to hand over`);
        return state;
      }

      const deadline = Math.min(t + ATTEMPT_MAX_MS, hardStop);
      enter("claimed", `attempt ${state.attempt + 1}, deadline ${iso(deadline)}`, {
        attempt: state.attempt + 1,
        deadline,
        nextAttemptAt: undefined,
      });
      let committedDetail: string | undefined;
      try {
        const to = await d.handOver({
          deadline,
          precondition: () => tokenProblem(TOKEN_MIN_LEFT_MS),
          onPhase: (phase, detail) => {
            if (phase === "committed") committedDetail = detail;
            // `retired` is persisted before `handOver` ends the source, and
            // with it this process: it may never return.
            enter(phase, phase === "retired" ? `${detail} handed over and retires` : detail);
          },
        });
        if (state.phase !== "retired") {
          enter("retired", `${config.sourceName} handed over to ${to}`, { successor: to });
        }
        return { ...state, successor: to };
      } catch (error) {
        if (error instanceof HandoverAborted) {
          backoff(error.message);
          continue;
        }
        if (error instanceof HandoverUnsettled) {
          const outcome = await settle(error.message);
          if (outcome === "moved")
            return await retired("the commit had landed: the source is marked moved");
          enter(
            "aborted",
            "the commit had not landed: the source is unfenced and its core started again",
          );
          backoff(error.message);
          continue;
        }
        if (committedDetail !== undefined) {
          // Committed, and something after it threw: the core moved.
          return await retired(`committed (${committedDetail}), then: ${describeError(error)}`);
        }
        // An abort whose cleanup failed too: the next attempt deletes what's left.
        backoff(describeError(error));
      }
    }
  } catch (error) {
    if (error instanceof SettleFailed) return state;
    throw error;
  }
}

class SettleFailed extends Error {}

/**
 * The token a trigger dropped, read: a Vercel OIDC token (a JWT, which says
 * when it expires) or an access token (which doesn't: `Infinity`).
 */
export function parseDriverToken(raw: string): DriverToken | undefined {
  let drop: { token?: unknown; teamId?: unknown; projectId?: unknown };
  try {
    drop = JSON.parse(raw);
  } catch {
    return undefined;
  }
  if (typeof drop.token !== "string" || !drop.token) return undefined;
  const parts = drop.token.split(".");
  let expiresAt = Infinity;
  // `@vercel/sandbox` takes a token only with its team and project: a
  // Vercel OIDC token names both (`owner_id`, `project_id`).
  let teamId = typeof drop.teamId === "string" ? drop.teamId : undefined;
  let projectId = typeof drop.projectId === "string" ? drop.projectId : undefined;
  if (parts.length === 3) {
    try {
      const claims = JSON.parse(Buffer.from(parts[1]!, "base64url").toString("utf8")) as {
        exp?: unknown;
        owner_id?: unknown;
        project_id?: unknown;
      };
      if (typeof claims.exp === "number") expiresAt = claims.exp * 1000;
      if (teamId === undefined && typeof claims.owner_id === "string") teamId = claims.owner_id;
      if (projectId === undefined && typeof claims.project_id === "string")
        projectId = claims.project_id;
    } catch {
      return undefined;
    }
  }
  return {
    token: drop.token,
    ...(teamId !== undefined && { teamId }),
    ...(projectId !== undefined && { projectId }),
    expiresAt,
  };
}

/** The freshest of `tokens` that hasn't expired at `now`. */
export function freshestToken(tokens: DriverToken[], now: number): DriverToken | undefined {
  let best: DriverToken | undefined;
  for (const token of tokens) {
    if (token.expiresAt <= now) continue;
    if (!best || token.expiresAt > best.expiresAt) best = token;
  }
  return best;
}

/**
 * The freshest token the triggers dropped in `dir` that hasn't expired at
 * `now`; expired and unreadable drops are removed.
 */
export function readDriverTokens(dir: string, now: number): DriverToken | undefined {
  let names: string[];
  try {
    names = fs.readdirSync(dir).filter((n) => n.endsWith(".json"));
  } catch {
    return undefined;
  }
  const tokens: DriverToken[] = [];
  for (const name of names) {
    const file = path.join(dir, name);
    let parsed: DriverToken | undefined;
    try {
      parsed = parseDriverToken(fs.readFileSync(file, "utf8"));
    } catch {
      parsed = undefined;
    }
    if (!parsed || parsed.expiresAt <= now) {
      fs.rmSync(file, { force: true });
      continue;
    }
    tokens.push(parsed);
  }
  return freshestToken(tokens, now);
}

/**
 * Takes (or keeps) the session's handover claim at `claimPath`, as a
 * directory holding `driver` (the driver's pid): `ours`. An earlier
 * version's function claims the same path as a file: `held`, and never
 * taken over (see the top of this file).
 */
export function claimSession(claimPath: string, pid: number): "ours" | "held" {
  for (;;) {
    try {
      // A directory is only ever this driver's (one per session, by its
      // lock); a file is an earlier version's function's claim.
      return fs.lstatSync(claimPath).isDirectory() ? "ours" : "held";
    } catch (error) {
      if ((error as { code?: string }).code !== "ENOENT") throw error;
    }
    try {
      fs.mkdirSync(claimPath);
      // Not empty, so `find -delete` of an earlier version can't remove it either.
      fs.writeFileSync(path.join(claimPath, "driver"), `${pid}\n`);
      return "ours";
    } catch (error) {
      if ((error as { code?: string }).code !== "EEXIST") throw error;
    }
  }
}

const shellQuote = (s: string) => `'${s.replaceAll("'", `'\\''`)}'`;

/**
 * What a function runs in the source to trigger its driver, with
 * `$1` = the session, `$2` = the driver script's file name, and the token
 * to drop (JSON, see `parseDriverToken`) in `JAZZ_DRIVER_TOKEN`. Drops the
 * token, then prints one line per fact:
 *
 * - `files ok` or `files missing`: whether the driver script and the
 *   session's config are in place (the function then writes them);
 * - `driver running` or `driver idle`: whether a driver holds the
 *   session's lock (the function then starts one, `driverStartScript`);
 * - `state <json>`: the driver's state, if it wrote one.
 *
 * Idempotent; it never starts anything itself.
 *
 * @internal
 */
export function triggerScript(dir = DRIVER_DIR): string {
  return `set -u
dir=${shellQuote(dir)}
umask 077
mkdir -p "$dir/tokens"
if [ -n "\${JAZZ_DRIVER_TOKEN:-}" ]; then
  t="$dir/tokens/.drop-$$"
  printf '%s' "$JAZZ_DRIVER_TOKEN" > "$t" && mv -f "$t" "$dir/tokens/$(date +%s%N)-$$.json"
fi
# The freshest few are plenty; the driver picks the one that lasts longest.
ls -1t "$dir/tokens" 2>/dev/null | tail -n +9 | sed "s|^|$dir/tokens/|" | xargs -r rm -f
if [ -s "$dir/$2" ] && [ -s "$dir/config-$1.json" ]; then echo "files ok"; else echo "files missing"; fi
if flock -n "$dir/lock-$1" true 2>/dev/null; then echo "driver idle"; else echo "driver running"; fi
if [ -s "$dir/state-$1.json" ]; then printf 'state '; head -c 20000 "$dir/state-$1.json"; echo; fi
exit 0
`;
}

/**
 * Starts the session `$1`'s driver (`$2`: its script's file name) unless one
 * runs: run detached, it holds the session's lock as long as it runs.
 *
 * @internal
 */
export function driverStartScript(dir = DRIVER_DIR, log = "/data/handover.log"): string {
  return `set -u
dir=${shellQuote(dir)}
# A trigger's check holds the lock for an instant: wait that out. A driver
# that runs holds it for good: then this exits, successfully.
exec flock -w 5 -E 0 "$dir/lock-$1" node "$dir/$2" drive "$dir/config-$1.json" >>${shellQuote(log)} 2>&1 </dev/null
`;
}

/** The driver's state from `triggerScript`'s output, if it printed one. */
export function parseTriggerOutput(stdout: string): {
  filesReady: boolean;
  running: boolean;
  state?: DriverState;
} {
  const lines = stdout.split("\n");
  const stateLine = lines.find((l) => l.startsWith("state "));
  let state: DriverState | undefined;
  if (stateLine) {
    try {
      state = JSON.parse(stateLine.slice("state ".length)) as DriverState;
    } catch {
      state = undefined;
    }
  }
  return {
    filesReady: lines.includes("files ok"),
    running: lines.includes("driver running"),
    ...(state && { state }),
  };
}
