// The handover's state machine against a scripted Vercel: which phases it
// passes, what it leaves behind when it commits, and that every failure
// before the commit leaves the source serving and nothing else around.
// (The agent's copy itself is tested against real SQLite in
// vercel-handover-agent.test.ts.)
import { describe, expect, it, vi } from "vitest";
import {
  COMMIT_CALL_TIMEOUT_MS,
  FENCE_COMMIT_DEADLINE_MS,
  FENCE_FILE,
  FENCE_STALE_MS,
  GENERATION_TAG,
  HandoverAborted,
  LIVE_TAG,
  MOVED_FILE,
  KEEP_AWAKE_MIN_LEFT_MS,
  KEEP_AWAKE_STEP_MS,
  RETIRED_VERSION,
  COPY_DEADLINE_MS,
  HandoverUnsettled,
  SUCCESSOR_SESSION_MS,
  clearStaleFence,
  describeError,
  type SuccessorRemoval,
  fenceFile,
  fencedTrust,
  movedFile,
  generationName,
  handOver,
  liveGeneration,
  liveName,
  type HandoverParams,
  type HandoverPhase,
  type HandoverSandbox,
  type HandoverSdk,
} from "./vercel-handover.js";

const BASE = "jazz-prj-abc-production";
const TRUST = "https://oidc.vercel.com/team aud owner:team:project:app:environment:production\n";

interface FakeBox {
  name: string;
  status: string;
  tags: Record<string, string>;
  files: Map<string, Buffer>;
  /** Whether its core runs. */
  core: boolean;
  deleted: boolean;
  startedAt: Date;
  /** Its session's length so far (extensions add to it). */
  timeout: number;
}

/**
 * Vercel with Sandboxes by name, each with files; `runCommand` plays the
 * agents and the scripts the handover runs, as `script` says.
 */
function fakeVercel(script: {
  receiverUp?: boolean;
  /** What the source's agent reports, in order, one per status read. */
  agent?: Array<Record<string, unknown>>;
  coreStops?: boolean;
  successorHealthy?: boolean;
  /** Called when the handover stops the source's core. */
  onCoreStopped?: (source: FakeBox) => void;
  /**
   * How the commit's tag update fails: `applied` (Vercel wrote it, the call
   * still failed), `lost` (nothing written), `unreadable` (nothing written,
   * and reading the base back fails too).
   */
  updateFails?: "applied" | "lost" | "unreadable" | "hangs";
  /** Runs while the commit's tag update is in flight, before Vercel applies it. */
  duringUpdate?: (boxes: Map<string, FakeBox>) => void;
  /** Writing the source's moved file fails this many times (Infinity: always). */
  movedWriteFails?: number;
  /** The create call fails (times out), though Vercel creates the Sandbox. */
  createLandsLate?: boolean;
  /** Sandboxes whose lookups fail with a 503. */
  unreadable?: string[];
  /** Whether installing the forwarding core on a retired base works (default). */
  forwarder?: "installs" | "fails";
}) {
  let baseUnreadable = false;
  const boxes = new Map<string, FakeBox>();
  const drives = new Set<string>();
  const calls: string[] = [];
  let clock = 1_000_000;
  const box = (name: string, files: Record<string, string> = {}): FakeBox => {
    const b: FakeBox = {
      name,
      status: "running",
      tags: {},
      files: new Map(Object.entries(files).map(([k, v]) => [k, Buffer.from(v)])),
      core: true,
      deleted: false,
      startedAt: new Date(clock),
      timeout: 600_000,
    };
    boxes.set(name, b);
    return b;
  };
  let agentReads = 0;
  const handle = (b: FakeBox): HandoverSandbox => ({
    get status() {
      return b.status;
    },
    region: "iad1",
    get tags() {
      return { ...b.tags };
    },
    domain: (port) => `https://${b.name}-${port}.example`,
    currentSession: () => ({
      startedAt: b.startedAt,
      timeout: b.timeout,
      extendTimeout: async (ms: number) => {
        b.timeout += ms;
      },
    }),
    async runCommand({ args, detached }) {
      const command = args.join(" ");
      if (detached && command.includes(" receive ")) {
        calls.push(`${b.name}: agent receives`);
        return;
      }
      if (detached && command.includes(" send ")) {
        calls.push(`${b.name}: agent sends`);
        return;
      }
      if (command.includes("kill -TERM")) {
        calls.push(`${b.name}: stop core`);
        if (script.coreStops === false) return { exitCode: 1, stdout: async () => "" };
        b.core = false;
        script.onCoreStopped?.(b);
        return { exitCode: 0, stdout: async () => "" };
      }
      if (command.includes("rm -f")) {
        const words = command.split(/[\s;]+/);
        for (const path of [...b.files.keys()]) {
          if (
            words.includes(path) ||
            (words.includes("/tmp/jazz-handover-*") && path.startsWith("/tmp/jazz-handover-"))
          ) {
            b.files.delete(path);
          }
        }
        return { exitCode: 0, stdout: async () => "" };
      }
      return { exitCode: 0, stdout: async () => "" };
    },
    async writeFiles(files) {
      if (files.some((f) => f.path === MOVED_FILE) && (script.movedWriteFails ?? 0) > 0) {
        script.movedWriteFails! -= 1;
        throw new Error("Status code 502 is not ok");
      }
      for (const f of files) b.files.set(f.path, f.content);
    },
    async readFileToBuffer({ path }) {
      if (path.startsWith("/tmp/jazz-handover-") && path.endsWith(".json")) {
        const steps = script.agent ?? [];
        const finalizing = [...b.files.keys()].some((p) => p.endsWith(".finalize"));
        const status = finalizing
          ? { state: "finished" }
          : (steps[Math.min(agentReads++, steps.length - 1)] ?? {
              state: "starting",
            });
        return Buffer.from(
          JSON.stringify({
            heartbeat: clock,
            mainBytes: 1,
            mainSent: 1,
            error: null,
            ...status,
            // "now": the agent's last pass reached the WAL's end just now.
            wal: {
              sent: 0,
              fileBytes: 0,
              frames: 0,
              ...(status as { wal?: object }).wal,
              ...((status as { wal?: { caughtUpAt?: unknown } }).wal?.caughtUpAt === "now"
                ? { caughtUpAt: clock }
                : {}),
            },
          }),
        );
      }
      return b.files.get(path) ?? null;
    },
    async stop() {
      calls.push(`${b.name}: stop`);
      b.status = "stopped";
      b.core = false;
    },
    async update({ tags, snapshotExpiration }, opts) {
      script.duringUpdate?.(boxes);
      if (script.updateFails === "hangs") {
        return new Promise<void>((_, reject) =>
          opts?.signal?.addEventListener("abort", () => {
            calls.push(`${b.name}: tags update aborted`);
            reject(new Error("aborted"));
          }),
        );
      }
      if (script.updateFails) {
        if (script.updateFails === "applied") b.tags = { ...tags };
        if (script.updateFails === "unreadable") baseUnreadable = true;
        calls.push(`${b.name}: tags update failed (${script.updateFails})`);
        throw new Error("Status code 504 is not ok");
      }
      calls.push(`${b.name}: tags ${JSON.stringify(tags)}`);
      b.tags = { ...tags };
      if (snapshotExpiration === 0) calls.push(`${b.name}: snapshot never expires`);
    },
    async delete() {
      calls.push(`${b.name}: delete`);
      b.deleted = true;
      boxes.delete(b.name);
    },
  });
  const sdk: HandoverSdk = {
    Sandbox: {
      async get({ name }) {
        if (baseUnreadable && name === BASE) throw new Error("Status code 503 is not ok");
        if (script.unreadable?.includes(String(name)))
          throw Object.assign(new Error("Status code 503 is not ok"), {
            response: { status: 503 },
          });
        const b = boxes.get(String(name));
        if (!b)
          throw Object.assign(new Error("404 not found"), {
            response: { status: 404 },
          });
        return handle(b);
      },
      async create(params) {
        const name = String(params.name);
        created = params;
        calls.push(`create ${name} ports ${JSON.stringify(params.ports)}`);
        calls.push(
          `create ${name} snapshots ${JSON.stringify({ expiration: params.snapshotExpiration, keep: params.keepLastSnapshots })}`,
        );
        const b = box(name);
        b.core = false;
        b.tags = { ...(params.tags as Record<string, string>) };
        if (script.createLandsLate)
          throw new Error("the Sandbox API call to create it took over 180000 ms");
        return handle(b);
      },
    },
    Drive: {
      async get({ name }) {
        if (!drives.has(String(name))) throw new Error("404");
        return {
          region: "iad1",
          delete: async () => {
            calls.push(`delete drive ${String(name)}`);
            drives.delete(String(name));
          },
        };
      },
      async getOrCreate({ name }) {
        calls.push(`drive ${String(name)}`);
        drives.add(String(name));
        return { region: "iad1" };
      },
    },
  };
  let created: Record<string, unknown> | undefined;
  const run = async (
    sourceName = BASE,
    extra: { now?: () => number } & Pick<
      HandoverParams,
      "deadline" | "precondition" | "insideSource"
    > = {},
  ) => {
    const phases: HandoverPhase[] = [];
    const source = await sdk.Sandbox.get({ name: sourceName });
    const started: string[] = [];
    const result = await handOver({
      sdk,
      creds: {},
      base: BASE,
      source,
      sourceName,
      region: "iad1",
      vcpus: 1,
      idleMs: 300_000,
      driveName: (name) => `${name}-data`,
      maxDriveBytes: 10 * 1024 ** 3,
      startServer: async (sbx) => {
        const name = [...boxes.values()].find(
          (b) => sbx.domain(1) === `https://${b.name}-1.example`,
        )!.name;
        started.push(name);
        boxes.get(name)!.core = true;
      },
      installForwarder: async (sbx, activate) => {
        const b = [...boxes.values()].find((x) => sbx.domain(1) === `https://${x.name}-1.example`)!;
        calls.push(`${b.name}: ${activate ? "install forwarder" : "prepare forwarder"}`);
        if (script.forwarder === "fails") throw new Error("download failed");
        if (activate) b.files.set("/data/version", Buffer.from("2.0.0-beta.7\n"));
      },
      startForwarder: async (sbx) => {
        const b = [...boxes.values()].find((x) => sbx.domain(1) === `https://${x.name}-1.example`)!;
        calls.push(`${b.name}: start forwarder`);
      },
      healthy: async (url) =>
        url.includes(`${BASE}-g`) ? script.successorHealthy !== false : true,
      onPhase: (phase) => {
        phases.push(phase);
        calls.push(`phase ${phase}`);
      },
      ...(extra.deadline !== undefined && { deadline: extra.deadline }),
      ...(extra.precondition && { precondition: extra.precondition }),
      ...(extra.insideSource && { insideSource: true }),
      now: extra.now ?? (() => clock),
      sleep: async (ms) => {
        clock += ms;
      },
    }).then(
      (to) => ({ to, error: undefined as Error | undefined }),
      (error: unknown) => ({
        to: undefined as string | undefined,
        error: error as Error,
      }),
    );
    return { ...result, phases, started };
  };
  // The receiver answers its status endpoint (or doesn't).
  const realFetch = globalThis.fetch;
  globalThis.fetch = (async (input: RequestInfo | URL) =>
    String(input).includes("/handover/status")
      ? new Response("{}", { status: script.receiverUp === false ? 503 : 200 })
      : realFetch(input)) as typeof fetch;
  const restore = () => {
    globalThis.fetch = realFetch;
  };
  return {
    boxes,
    drives,
    calls,
    box,
    run,
    restore,
    tick: (ms: number) => (clock += ms),
    now: () => clock,
    created: () => created,
  };
}

const following = {
  state: "following",
  wal: { sent: 100, fileBytes: 100, frames: 3, caughtUpAt: "now" },
};

describe("vercel() handover", () => {
  it("names generations after the base, and reads the live one from the base's tags", () => {
    expect(generationName(BASE, 0)).toBe(BASE);
    expect(generationName(BASE, 3)).toBe(`${BASE}-g3`);
    expect(liveName(BASE, undefined)).toBe(BASE);
    expect(liveName(BASE, { [LIVE_TAG]: `${BASE}-g2` })).toBe(`${BASE}-g2`);
    expect(liveGeneration({ [GENERATION_TAG]: "2" })).toBe(2);
    expect(liveGeneration({ [GENERATION_TAG]: "nonsense" })).toBe(0);
  });

  it("moves a core to its next generation and commits by tagging the base", async () => {
    const vercel = fakeVercel({ agent: [{ state: "copying" }, following] });
    try {
      vercel.box(BASE, { "/data/trust": TRUST, "/data/app-id": "app\n" });
      const { to, phases, started } = await vercel.run();
      expect(to).toBe(`${BASE}-g1`);
      expect(phases).toEqual([
        "successor-created",
        "copying",
        "caught-up",
        "fenced",
        "verified",
        "successor-serving",
        "committed",
        "retired",
      ]);
      // The commit: one tag update on the base.
      expect(vercel.boxes.get(BASE)!.tags).toEqual({
        [LIVE_TAG]: `${BASE}-g1`,
        [GENERATION_TAG]: "1",
      });
      // The successor publishes the agent's port and serves the core.
      expect(vercel.calls).toContain(`create ${BASE}-g1 ports [1625,1626]`);
      // A successor's snapshot never expires (Vercel would remove it, and the
      // base would name a Sandbox that's gone).
      expect(vercel.calls).toContain(
        `create ${BASE}-g1 snapshots {"expiration":0,"keep":{"count":1,"expiration":0}}`,
      );
      // The base, never resumed again, keeps its snapshot (and so its tags).
      expect(vercel.calls).toContain(`${BASE}: snapshot never expires`);
      expect(started).toEqual([`${BASE}-g1`]);
      // The source never opens its store again: it says where the core went
      // (and the base it looks the live core up by), its newest core is the
      // forwarding one, and it trusts its workload again, so older
      // deployments' start scripts start that forwarder. It is stopped
      // (generation 0 is kept).
      const source = vercel.boxes.get(BASE)!;
      expect(vercel.calls).toContain(`${BASE}: install forwarder`);
      expect(source.files.get("/data/version")?.toString()).toBe("2.0.0-beta.7\n");
      expect(source.files.get(MOVED_FILE)?.toString()).toBe(
        `{"format":1,"successor":"${BASE}-g1","base":"${BASE}"}\n`,
      );
      expect(source.files.get("/data/trust")?.toString()).toBe(TRUST);
      expect(source.files.has(FENCE_FILE)).toBe(false);
      // The forwarding core was installed during the copy, made the Drive's
      // core at retirement, and started right away: the base keeps running,
      // as a forwarder, instead of waiting for an older deployment to wake it.
      expect(vercel.calls.indexOf(`${BASE}: prepare forwarder`)).toBeLessThan(
        vercel.calls.indexOf(`${BASE}: stop core`),
      );
      expect(vercel.calls).toContain(`${BASE}: start forwarder`);
      expect(source.status).toBe("running");
      expect(source.deleted).toBe(false);
      // The source's core stopped before the successor's started.
      expect(vercel.calls.indexOf(`${BASE}: stop core`)).toBeLessThan(
        vercel.calls.indexOf(`${BASE}: tags {"jazz-live":"${BASE}-g1","jazz-generation":"1"}`),
      );
    } finally {
      vercel.restore();
    }
  });

  it("keeps the source awake only a little ahead, so a retired base stops soon after", async () => {
    // A base whose session has a minute left when the handover starts: the
    // handover keeps it going, but never far past what it needs. A long
    // extension would keep the retired base (now a forwarder) running for
    // many minutes with no older deployment using it.
    const vercel = fakeVercel({ agent: [{ state: "copying" }, following] });
    try {
      const base = vercel.box(BASE, {
        "/data/trust": TRUST,
        "/data/app-id": "app\n",
      });
      base.startedAt = new Date(vercel.now() - base.timeout + 60_000);
      const { phases } = await vercel.run();
      expect(phases.at(-1)).toBe("retired");
      const left = base.startedAt.getTime() + base.timeout - vercel.now();
      expect(base.timeout).toBeGreaterThan(600_000);
      expect(left).toBeLessThanOrEqual(KEEP_AWAKE_MIN_LEFT_MS + KEEP_AWAKE_STEP_MS);
    } finally {
      vercel.restore();
    }
  });

  it("keeps a retired base fenced when its forwarding core can't be installed", async () => {
    const vercel = fakeVercel({ agent: [following], forwarder: "fails" });
    try {
      vercel.box(BASE, { "/data/trust": TRUST });
      const { to } = await vercel.run();
      expect(to).toBe(`${BASE}-g1`);
      const source = vercel.boxes.get(BASE)!;
      // No core starts there at all: the version names none, and the trust
      // names no workload.
      expect(source.files.get("/data/version")?.toString()).toBe(`${RETIRED_VERSION}\n`);
      expect(source.files.get("/data/trust")?.toString()).toBe(`${fencedTrust(`${BASE}-g1`)}\n`);
      // No forwarder: it stops, as before.
      expect(vercel.calls).not.toContain(`${BASE}: start forwarder`);
      expect(source.status).toBe("stopped");
    } finally {
      vercel.restore();
    }
  });

  it("deletes a retired generation after the first, with its Drive", async () => {
    const vercel = fakeVercel({ agent: [following] });
    try {
      const base = vercel.box(BASE, { "/data/trust": TRUST });
      base.status = "stopped";
      base.tags = { [LIVE_TAG]: `${BASE}-g1`, [GENERATION_TAG]: "1" };
      vercel.box(`${BASE}-g1`, { "/data/trust": TRUST });
      vercel.drives.add(`${BASE}-g1-data`);
      const { to } = await vercel.run(`${BASE}-g1`);
      expect(to).toBe(`${BASE}-g2`);
      expect(vercel.boxes.get(BASE)!.tags).toEqual({
        [LIVE_TAG]: `${BASE}-g2`,
        [GENERATION_TAG]: "2",
      });
      expect(vercel.boxes.has(`${BASE}-g1`)).toBe(false);
      expect(vercel.drives.has(`${BASE}-g1-data`)).toBe(false);
      expect(vercel.boxes.has(BASE)).toBe(true);
      // Only the base forwards (older deployments know only its name).
      expect(vercel.calls).not.toContain(`${BASE}-g1: install forwarder`);
    } finally {
      vercel.restore();
    }
  });

  it("aborts before the fence when the successor's agent doesn't answer", async () => {
    const vercel = fakeVercel({ receiverUp: false });
    try {
      vercel.box(BASE, { "/data/trust": TRUST });
      const { error, phases } = await vercel.run();
      expect(error).toBeInstanceOf(HandoverAborted);
      expect(error!.message).toMatch(/the successor's agent did not answer/);
      expect(phases).toEqual(["aborted"]);
      // Nothing is left: no successor, no Drive, the source untouched.
      expect(vercel.boxes.has(`${BASE}-g1`)).toBe(false);
      expect(vercel.drives.size).toBe(0);
      const source = vercel.boxes.get(BASE)!;
      expect(source.core).toBe(true);
      expect(source.tags).toEqual({});
      expect(source.files.get("/data/trust")?.toString()).toBe(TRUST);
    } finally {
      vercel.restore();
    }
  });

  it("aborts when the source's agent fails during the copy", async () => {
    const vercel = fakeVercel({
      agent: [{ state: "copying" }, { state: "failed", error: "disk on fire" }],
    });
    try {
      vercel.box(BASE, { "/data/trust": TRUST });
      const { error } = await vercel.run();
      expect(error).toBeInstanceOf(HandoverAborted);
      expect(error!.message).toMatch(/the source's agent failed: disk on fire/);
      expect(vercel.boxes.has(`${BASE}-g1`)).toBe(false);
      expect(vercel.boxes.get(BASE)!.core).toBe(true);
    } finally {
      vercel.restore();
    }
  });

  it("aborts when the source's agent goes silent", async () => {
    const vercel = fakeVercel({ agent: [{ state: "copying", heartbeat: 0 }] });
    try {
      vercel.box(BASE, { "/data/trust": TRUST });
      const { error } = await vercel.run();
      expect(error!.message).toMatch(/the source's agent went silent/);
    } finally {
      vercel.restore();
    }
  });

  it("unfences the source and starts its core again when the successor's core doesn't answer", async () => {
    const vercel = fakeVercel({ agent: [following], successorHealthy: false });
    try {
      vercel.box(BASE, { "/data/trust": TRUST });
      const { error, phases, started } = await vercel.run();
      expect(error).toBeInstanceOf(HandoverAborted);
      expect(phases).toEqual([
        "successor-created",
        "copying",
        "caught-up",
        "fenced",
        "verified",
        "aborted",
      ]);
      const source = vercel.boxes.get(BASE)!;
      // The trust it had, no fence, its core started again, the base untouched.
      expect(source.files.get("/data/trust")?.toString()).toBe(TRUST);
      expect(source.files.has(FENCE_FILE)).toBe(false);
      expect(started).toEqual([`${BASE}-g1`, BASE]);
      expect(source.tags).toEqual({});
      expect(vercel.boxes.has(`${BASE}-g1`)).toBe(false);
      expect(vercel.drives.size).toBe(0);
    } finally {
      vercel.restore();
    }
  });

  it("aborts when the source's core won't stop", async () => {
    const vercel = fakeVercel({ agent: [following], coreStops: false });
    try {
      vercel.box(BASE, { "/data/trust": TRUST });
      const { error, started } = await vercel.run();
      expect(error!.message).toMatch(/the source's core did not stop/);
      expect(vercel.boxes.get(BASE)!.files.get("/data/trust")?.toString()).toBe(TRUST);
      expect(started).toEqual([BASE]);
    } finally {
      vercel.restore();
    }
  });

  it("never commits once another instance cleared its fence", async () => {
    const vercel = fakeVercel({
      agent: [following],
      // Another instance's stale-fence recovery runs during the cutover.
      onCoreStopped: (source) => source.files.delete(FENCE_FILE),
    });
    try {
      vercel.box(BASE, { "/data/trust": TRUST });
      const { error } = await vercel.run();
      expect(error!.message).toMatch(/the source's fence was cleared by another instance/);
      expect(vercel.boxes.get(BASE)!.tags).toEqual({});
    } finally {
      vercel.restore();
    }
  });

  it("never commits past its deadline after the fence", async () => {
    let now = 0;
    let fenced = false;
    const vercel = fakeVercel({
      agent: [following],
      onCoreStopped: () => {
        fenced = true;
      },
    });
    try {
      vercel.box(BASE, { "/data/trust": TRUST });
      const { error } = await vercel.run(BASE, {
        // Time runs normally until the fence, then jumps past the deadline.
        now: () => (fenced ? now + FENCE_COMMIT_DEADLINE_MS + 1 : now++),
      });
      expect(error!.message).toMatch(
        new RegExp(`past the ${FENCE_COMMIT_DEADLINE_MS} ms commit deadline|did not answer`),
      );
      expect(vercel.boxes.get(BASE)!.tags).toEqual({});
    } finally {
      vercel.restore();
    }
  });

  it("treats a commit Vercel applied but answered with an error as committed", async () => {
    const vercel = fakeVercel({ agent: [following], updateFails: "applied" });
    try {
      vercel.box(BASE, { "/data/trust": TRUST });
      const { to, phases } = await vercel.run();
      expect(to).toBe(`${BASE}-g1`);
      expect(phases).toContain("committed");
      // The successor the base now names is kept, never deleted.
      expect(vercel.boxes.has(`${BASE}-g1`)).toBe(true);
      expect(vercel.drives.has(`${BASE}-g1-data`)).toBe(true);
      expect(vercel.boxes.get(BASE)!.files.get(MOVED_FILE)?.toString()).toBe(
        `{"format":1,"successor":"${BASE}-g1","base":"${BASE}"}\n`,
      );
    } finally {
      vercel.restore();
    }
  });

  it("throws nothing away when Vercel answers a commit with an error and the base still names the source", async () => {
    // The read-back may be stale: the commit may yet land. So nothing goes;
    // the fence stays until a wake settles it by the base's tags.
    const vercel = fakeVercel({ agent: [following], updateFails: "lost" });
    try {
      vercel.box(BASE, { "/data/trust": TRUST });
      const { error, started } = await vercel.run();
      expect(error).not.toBeInstanceOf(HandoverAborted);
      expect(error!.message).toMatch(/nothing was deleted, and the source stays fenced/);
      expect(vercel.boxes.has(`${BASE}-g1`)).toBe(true);
      expect(vercel.drives.has(`${BASE}-g1-data`)).toBe(true);
      expect(vercel.boxes.get(BASE)!.files.has(FENCE_FILE)).toBe(true);
      expect(started).toEqual([`${BASE}-g1`]);
    } finally {
      vercel.restore();
    }
  });

  it("gives up on a commit call that hangs, throwing nothing away", async () => {
    const vercel = fakeVercel({ agent: [following], updateFails: "hangs" });
    try {
      vercel.box(BASE, { "/data/trust": TRUST });
      const { error } = await vercel.run();
      expect(error!.message).toContain(
        `the commit's API call took over ${COMMIT_CALL_TIMEOUT_MS} ms`,
      );
      expect(vercel.boxes.has(`${BASE}-g1`)).toBe(true);
      expect(vercel.boxes.get(BASE)!.files.has(FENCE_FILE)).toBe(true);
    } finally {
      vercel.restore();
    }
  });

  it("retires and deletes nothing when its commit lands after another instance took the fence over", async () => {
    // g1 serves; its handover to g2 commits late: meanwhile another instance
    // found the fence stale, unfenced g1, and g1's core served writes again.
    const vercel = fakeVercel({
      agent: [following],
      duringUpdate: (boxes) => {
        const g1 = boxes.get(`${BASE}-g1`)!;
        g1.files.delete(FENCE_FILE);
        g1.files.set("/data/trust", Buffer.from(TRUST));
        g1.core = true;
      },
    });
    try {
      const base = vercel.box(BASE, { "/data/trust": TRUST });
      base.status = "stopped";
      base.tags = { [LIVE_TAG]: `${BASE}-g1`, [GENERATION_TAG]: "1" };
      vercel.box(`${BASE}-g1`, { "/data/trust": TRUST });
      vercel.drives.add(`${BASE}-g1-data`);
      const { error, phases } = await vercel.run(`${BASE}-g1`);
      expect(error!.message).toMatch(/the commit landed after the source's fence was taken over/);
      expect(phases).not.toContain("retired");
      // The source and its Drive, with whatever it acknowledged, stay.
      const g1 = vercel.boxes.get(`${BASE}-g1`)!;
      expect(g1.deleted).toBe(false);
      expect(g1.status).toBe("running");
      expect(g1.core).toBe(true);
      expect(vercel.drives.has(`${BASE}-g1-data`)).toBe(true);
      expect(g1.files.has(MOVED_FILE)).toBe(false);
    } finally {
      vercel.restore();
    }
  });

  it("refuses to hand over from a Sandbox the base doesn't name as live", async () => {
    const vercel = fakeVercel({ agent: [following] });
    try {
      const base = vercel.box(BASE, { "/data/trust": TRUST });
      base.tags = { [LIVE_TAG]: `${BASE}-g2`, [GENERATION_TAG]: "2" };
      vercel.box(`${BASE}-g1`, { "/data/trust": TRUST });
      const { error } = await vercel.run(`${BASE}-g1`);
      expect(error).toBeInstanceOf(HandoverAborted);
      expect(error!.message).toMatch(/the base names .*-g2 as live/);
      expect(vercel.calls.filter((c) => c.startsWith("create"))).toEqual([]);
    } finally {
      vercel.restore();
    }
  });

  it("throws nothing away when a commit's outcome can't be known", async () => {
    const vercel = fakeVercel({
      agent: [following],
      updateFails: "unreadable",
    });
    try {
      vercel.box(BASE, { "/data/trust": TRUST });
      const { error, started } = await vercel.run();
      expect(error).not.toBeInstanceOf(HandoverAborted);
      expect(error!.message).toMatch(
        /the base names nothing readable; nothing was deleted, and the source stays fenced/,
      );
      // Both sides stay as they were at the commit: the source fenced, its
      // core stopped, the successor and its Drive in place.
      const source = vercel.boxes.get(BASE)!;
      expect(source.files.has(FENCE_FILE)).toBe(true);
      expect(source.core).toBe(false);
      expect(vercel.boxes.has(`${BASE}-g1`)).toBe(true);
      expect(vercel.drives.has(`${BASE}-g1-data`)).toBe(true);
      expect(started).toEqual([`${BASE}-g1`]);
    } finally {
      vercel.restore();
    }
  });

  it("keeps the source fenced when it can't record where its core moved", async () => {
    const vercel = fakeVercel({
      agent: [following],
      movedWriteFails: Infinity,
    });
    try {
      vercel.box(BASE, { "/data/trust": TRUST });
      const { to, phases } = await vercel.run();
      expect(to).toBe(`${BASE}-g1`);
      expect(phases).not.toContain("retired");
      // The fence stays, so a stale-fence check reads the base's tags (see
      // the fence recovery tests) rather than unfencing it.
      expect(vercel.boxes.get(BASE)!.files.has(FENCE_FILE)).toBe(true);
    } finally {
      vercel.restore();
    }
  }, 20_000);

  it("retries recording where the core moved", async () => {
    const vercel = fakeVercel({ agent: [following], movedWriteFails: 2 });
    try {
      vercel.box(BASE, { "/data/trust": TRUST });
      const { phases } = await vercel.run();
      expect(phases).toContain("retired");
      expect(vercel.boxes.get(BASE)!.files.get(MOVED_FILE)?.toString()).toBe(
        `{"format":1,"successor":"${BASE}-g1","base":"${BASE}"}\n`,
      );
    } finally {
      vercel.restore();
    }
  }, 20_000);

  it("is caught up when the agent reached the WAL's end, however large the WAL file", async () => {
    // SQLite reuses the WAL file: after a burst it stays large.
    const vercel = fakeVercel({
      agent: [
        {
          state: "following",
          wal: {
            sent: 1_000,
            fileBytes: 500_000_000,
            frames: 3,
            caughtUpAt: "now",
          },
        },
      ],
    });
    try {
      vercel.box(BASE, { "/data/trust": TRUST });
      const { to } = await vercel.run();
      expect(to).toBe(`${BASE}-g1`);
    } finally {
      vercel.restore();
    }
  });

  it("isn't caught up until the agent reached the WAL's end", async () => {
    const vercel = fakeVercel({
      agent: [
        {
          state: "following",
          wal: { sent: 100, fileBytes: 100, frames: 3, caughtUpAt: null },
        },
      ],
    });
    try {
      vercel.box(BASE, { "/data/trust": TRUST });
      const { error } = await vercel.run();
      expect(error!.message).toMatch(/the copy did not catch up/);
    } finally {
      vercel.restore();
    }
  });

  it("retires nothing once its fence is within a minute of stale", async () => {
    // The commit lands in time, but the fence is 2.5 minutes old by then:
    // another instance may take it over before a stop or delete finishes.
    let late = 0;
    const vercel = fakeVercel({
      agent: [following],
      duringUpdate: () => {
        late = FENCE_STALE_MS - 30_000;
      },
    });
    try {
      vercel.box(BASE, { "/data/trust": TRUST });
      const base = vercel.boxes.get(BASE)!;
      base.tags = { [LIVE_TAG]: `${BASE}-g1`, [GENERATION_TAG]: "1" };
      base.status = "stopped";
      vercel.box(`${BASE}-g1`, { "/data/trust": TRUST });
      vercel.drives.add(`${BASE}-g1-data`);
      let clock = 0;
      const { to, phases } = await vercel.run(`${BASE}-g1`, {
        now: () => (clock += 1) + late,
      });
      expect(to).toBe(`${BASE}-g2`);
      expect(phases).not.toContain("retired");
      const g1 = vercel.boxes.get(`${BASE}-g1`)!;
      expect(g1.deleted).toBe(false);
      expect(g1.status).toBe("running");
      expect(vercel.drives.has(`${BASE}-g1-data`)).toBe(true);
    } finally {
      vercel.restore();
    }
  });

  it("deletes a successor an earlier, aborted handover left behind before creating its own", async () => {
    const vercel = fakeVercel({ agent: [following] });
    try {
      vercel.box(BASE, { "/data/trust": TRUST });
      vercel.box(`${BASE}-g1`);
      vercel.drives.add(`${BASE}-g1-data`);
      const { to } = await vercel.run();
      expect(to).toBe(`${BASE}-g1`);
      expect(vercel.calls.slice(0, 3)).toEqual([
        `${BASE}-g1: stop`,
        `${BASE}-g1: delete`,
        `delete drive ${BASE}-g1-data`,
      ]);
    } finally {
      vercel.restore();
    }
  });

  it("refuses a core whose successor's name would be too long, creating nothing", async () => {
    const vercel = fakeVercel({});
    try {
      const long = `jazz-${"x".repeat(123)}`;
      const b = vercel.box(long, { "/data/trust": TRUST });
      const source = (await (
        await import("./vercel-handover.js")
      )
        .handOver({
          sdk: {
            Sandbox: {
              get: async () => ({ ...b, tags: {}, update: async () => {} }) as never,
              create: async () => {
                throw new Error("created");
              },
            },
            Drive: {
              get: async () => {
                throw new Error("404");
              },
              getOrCreate: async () => {
                throw new Error("created");
              },
            },
          },
          creds: {},
          base: long,
          source: {
            tags: {},
            update: async () => {},
            currentSession: () => ({
              startedAt: new Date(),
              timeout: 1,
              extendTimeout: async () => {},
            }),
          } as never,
          sourceName: long,
          region: "iad1",
          vcpus: 1,
          idleMs: 1,
          driveName: (n) => n,
          maxDriveBytes: 1,
          startServer: async () => {},
          healthy: async () => true,
        })
        .catch((error: unknown) => error)) as Error;
      expect(source).toBeInstanceOf(HandoverAborted);
      expect(source.message).toMatch(
        /isn't supported yet: its successor's name .* is longer than Vercel's 128 characters/,
      );
    } finally {
      vercel.restore();
    }
  });
});

describe("vercel() handover driven from inside its source", () => {
  it("gives the successor a session long enough for the whole handover", async () => {
    const vercel = fakeVercel({ agent: [following] });
    try {
      vercel.box(BASE, { "/data/trust": TRUST });
      const { error } = await vercel.run();
      expect(error).toBeUndefined();
      // Not 15 minutes: a driver that stalls never loses its successor to a
      // session that ended (as the first real handover did).
      expect(vercel.created()?.timeout).toBe(SUCCESSOR_SESSION_MS);
      expect(SUCCESSOR_SESSION_MS).toBeGreaterThan(COPY_DEADLINE_MS);
    } finally {
      vercel.restore();
    }
  });

  it("gives up the copy early enough for the cutover to fit before its deadline", async () => {
    const vercel = fakeVercel({ agent: [{ state: "copying" }] });
    try {
      vercel.box(BASE, { "/data/trust": TRUST });
      const deadline = vercel.now() + 10 * 60_000;
      const { error, phases } = await vercel.run(BASE, { deadline });
      expect(error).toBeInstanceOf(HandoverAborted);
      expect(error!.message).toMatch(/the copy did not catch up by its deadline/);
      expect(phases).toEqual(["successor-created", "copying", "aborted"]);
      // Two minutes before it, for the cutover.
      expect(vercel.now()).toBeLessThanOrEqual(deadline - 2 * 60_000 + 1_000);
      expect(vercel.boxes.has(`${BASE}-g1`)).toBe(false);
      expect(vercel.drives.size).toBe(0);
      expect(vercel.boxes.get(BASE)!.core).toBe(true);
    } finally {
      vercel.restore();
    }
  });

  it("aborts cleanly once its precondition fails (its API token runs out)", async () => {
    const vercel = fakeVercel({ agent: [{ state: "copying" }] });
    try {
      vercel.box(BASE, { "/data/trust": TRUST });
      const expiresAt = vercel.now() + 30_000;
      const { error, phases } = await vercel.run(BASE, {
        precondition: () =>
          vercel.now() > expiresAt ? "the Vercel API token expires in 0 s" : undefined,
      });
      expect(error).toBeInstanceOf(HandoverAborted);
      expect(error!.message).toMatch(/the Vercel API token expires in 0 s/);
      expect(phases).toEqual(["successor-created", "copying", "aborted"]);
      expect(vercel.boxes.has(`${BASE}-g1`)).toBe(false);
      expect(vercel.boxes.get(BASE)!.core).toBe(true);
      expect(vercel.boxes.get(BASE)!.files.has(FENCE_FILE)).toBe(false);
    } finally {
      vercel.restore();
    }
  });

  it("reports retired before it deletes the generation it runs in, leaving its Drive to the next sweep", async () => {
    const vercel = fakeVercel({ agent: [following] });
    try {
      vercel.box(BASE, { "/data/trust": TRUST }).tags = {
        [LIVE_TAG]: `${BASE}-g1`,
        [GENERATION_TAG]: "1",
      };
      vercel.box(`${BASE}-g1`, { "/data/trust": TRUST });
      vercel.drives.add(`${BASE}-g1-data`);
      const order: string[] = [];
      const { error, phases } = await vercel.run(`${BASE}-g1`, {
        insideSource: true,
      });
      expect(error).toBeUndefined();
      expect(phases.at(-1)).toBe("retired");
      order.push(...vercel.calls.filter((c) => c.includes(`${BASE}-g1: delete`)));
      expect(order).toEqual([`${BASE}-g1: delete`]);
      expect(vercel.boxes.has(`${BASE}-g1`)).toBe(false);
      // Its own Drive can't go while its Sandbox holds it.
      expect(vercel.drives.has(`${BASE}-g1-data`)).toBe(true);
      expect(vercel.calls).not.toContain(`delete drive ${BASE}-g1-data`);
    } finally {
      vercel.restore();
    }
  });

  it("sweeps retired generations below the live one, never the base or the live one", async () => {
    const vercel = fakeVercel({ agent: [following] });
    try {
      vercel.box(BASE, { "/data/trust": TRUST }).tags = {
        [LIVE_TAG]: `${BASE}-g2`,
        [GENERATION_TAG]: "2",
      };
      vercel.box(`${BASE}-g1`);
      vercel.drives.add(`${BASE}-g1-data`);
      vercel.box(`${BASE}-g2`, { "/data/trust": TRUST });
      vercel.drives.add(`${BASE}-g2-data`);
      const { error, to } = await vercel.run(`${BASE}-g2`, {
        insideSource: true,
      });
      expect(error).toBeUndefined();
      expect(to).toBe(`${BASE}-g3`);
      expect(vercel.boxes.has(`${BASE}-g1`)).toBe(false);
      expect(vercel.drives.has(`${BASE}-g1-data`)).toBe(false);
      expect(vercel.boxes.has(BASE)).toBe(true);
      expect(vercel.boxes.has(`${BASE}-g3`)).toBe(true);
    } finally {
      vercel.restore();
    }
  });

  it("aborts a commit call that hangs, so it can't land after the driver settled the fence", async () => {
    const vercel = fakeVercel({ agent: [following], updateFails: "hangs" });
    try {
      vercel.box(BASE, { "/data/trust": TRUST });
      const { error } = await vercel.run();
      expect(error).toBeInstanceOf(HandoverUnsettled);
      expect(vercel.calls).toContain(`${BASE}: tags update aborted`);
    } finally {
      vercel.restore();
    }
  });

  it("creates nothing once too little time is left before its deadline", async () => {
    const vercel = fakeVercel({ agent: [following] });
    try {
      vercel.box(BASE, { "/data/trust": TRUST });
      const { error, phases } = await vercel.run(BASE, { deadline: vercel.now() + 2 * 60_000 });
      expect(error).toBeInstanceOf(HandoverAborted);
      expect(error!.message).toMatch(/too little time is left before the handover's deadline/);
      expect(phases).toEqual(["aborted"]);
      expect(vercel.created()).toBeUndefined();
      expect(vercel.drives.size).toBe(0);
    } finally {
      vercel.restore();
    }
  });

  it("sweeps no retired generation whose lookup failed for another reason than not found", async () => {
    const vercel = fakeVercel({ agent: [following], unreadable: [`${BASE}-g1`] });
    try {
      vercel.box(BASE, { "/data/trust": TRUST }).tags = {
        [LIVE_TAG]: `${BASE}-g2`,
        [GENERATION_TAG]: "2",
      };
      vercel.box(`${BASE}-g1`);
      vercel.drives.add(`${BASE}-g1-data`);
      vercel.box(`${BASE}-g2`, { "/data/trust": TRUST });
      const { error } = await vercel.run(`${BASE}-g2`, { insideSource: true });
      expect(error).toBeUndefined();
      expect(vercel.boxes.has(`${BASE}-g1`)).toBe(true);
      expect(vercel.drives.has(`${BASE}-g1-data`)).toBe(true);
    } finally {
      vercel.restore();
    }
  });

  it("deletes a successor whose create call failed but landed, with its Drive", async () => {
    const vercel = fakeVercel({ agent: [following], createLandsLate: true });
    try {
      vercel.box(BASE, { "/data/trust": TRUST });
      const { error } = await vercel.run();
      expect(error).toBeInstanceOf(HandoverAborted);
      expect(error!.message).toMatch(/took over 180000 ms/);
      expect(vercel.boxes.has(`${BASE}-g1`)).toBe(false);
      expect(vercel.drives.size).toBe(0);
      expect(vercel.boxes.get(BASE)!.core).toBe(true);
    } finally {
      vercel.restore();
    }
  });

  it("reports retired before it ends the Sandbox it runs in, and ends it last", async () => {
    for (const [source, end] of [
      [BASE, `${BASE}: stop`],
      [`${BASE}-g1`, `${BASE}-g1: delete`],
    ] as const) {
      const vercel = fakeVercel({ agent: [following], forwarder: "fails" });
      try {
        vercel.box(BASE, { "/data/trust": TRUST });
        if (source !== BASE) {
          vercel.boxes.get(BASE)!.tags = { [LIVE_TAG]: source, [GENERATION_TAG]: "1" };
          vercel.box(source, { "/data/trust": TRUST });
        }
        const { error } = await vercel.run(source, { insideSource: true });
        expect(error).toBeUndefined();
        const retired = vercel.calls.indexOf("phase retired");
        expect(retired).toBeGreaterThan(vercel.calls.indexOf("phase committed"));
        expect(vercel.calls.slice(retired + 1)).toEqual([end]);
      } finally {
        vercel.restore();
      }
    }
  });

  it("calls a commit whose outcome isn't known unsettled, for the driver to settle", async () => {
    const vercel = fakeVercel({ agent: [following], updateFails: "lost" });
    try {
      vercel.box(BASE, { "/data/trust": TRUST });
      const { error } = await vercel.run();
      expect(error).toBeInstanceOf(HandoverUnsettled);
    } finally {
      vercel.restore();
    }
  });

  it("says what Vercel's API answered in its errors: the HTTP status and body", () => {
    const apiError = Object.assign(new Error("Conflict"), {
      message: "Drive is attached",
      response: { status: 409, statusText: "Conflict" },
      json: { error: { code: "drive_attached" } },
    });
    expect(describeError(apiError)).toBe(
      'Drive is attached (HTTP 409 Conflict: {"error":{"code":"drive_attached"}})',
    );
    const textError = Object.assign(new Error(""), {
      response: { status: 502, statusText: "Bad Gateway" },
      text: "<html>bad gateway</html>",
    });
    expect(describeError(textError)).toBe("(HTTP 502 Bad Gateway: <html>bad gateway</html>)");
    expect(describeError(new Error("plain"))).toBe("Error: plain");
  });
});

describe("vercel() handover fence recovery", () => {
  const sandbox = (files: Record<string, string>) => {
    const map = new Map<string, Buffer>(Object.entries(files).map(([k, v]) => [k, Buffer.from(v)]));
    return {
      map,
      sbx: {
        readFileToBuffer: async ({ path }: { path: string }) => map.get(path) ?? null,
        writeFiles: async (files: { path: string; content: Buffer }[]) => {
          for (const f of files) map.set(f.path, f.content);
        },
        runCommand: async ({ args }: { args: string[] }) => {
          for (const word of args.join(" ").split(/[\s;]+/)) map.delete(word);
          return { exitCode: 0, stdout: async () => "" };
        },
      },
    };
  };
  const stale = 1_000 + FENCE_STALE_MS;
  const fenced = () =>
    sandbox({
      [FENCE_FILE]: JSON.stringify({
        format: 1,
        attempt: "a",
        successor: `${BASE}-g1`,
        since: 1_000,
      }),
      "/data/trust": fencedTrust(`${BASE}-g1`),
      "/data/trust.before-handover": TRUST,
    });

  it("leaves a fence alone while its handover may still commit", async () => {
    const { sbx, map } = fenced();
    expect(await clearStaleFence(sbx, BASE, BASE, async () => BASE, stale - 1)).toBe("fresh");
    expect(map.has(FENCE_FILE)).toBe(true);
  });

  /** A successor removal that logs what it did, and runs `during` at each step. */
  const removal = (during: Partial<Record<"stop" | "deleteSandbox", () => void>> = {}) => {
    const done: string[] = [];
    const ops: SuccessorRemoval = {
      stop: async (name) => {
        done.push(`stop ${name}`);
        during.stop?.();
      },
      deleteSandbox: async (name) => {
        done.push(`delete Sandbox ${name}`);
        during.deleteSandbox?.();
      },
    };
    return { done, ops };
  };

  it("clears a stale fence whose handover never committed, and gives the core its trust back", async () => {
    const { sbx, map } = fenced();
    const { done, ops } = removal();
    expect(await clearStaleFence(sbx, BASE, BASE, async () => BASE, stale, ops)).toBe("unfenced");
    // Its successor's Sandbox went first: a commit landing even later names
    // a Sandbox that is gone, never a second core. Its Drive stays (a later
    // handover's leftover sweep deletes it).
    expect(done).toEqual([`stop ${BASE}-g1`, `delete Sandbox ${BASE}-g1`]);
    expect(map.has(FENCE_FILE)).toBe(false);
    expect(map.get("/data/trust")?.toString()).toBe(TRUST);
  });

  it("marks the source moved, deleting nothing, when the commit lands while its successor stops", async () => {
    // A frozen handover thaws and commits, or the first read of the tags was
    // stale: the successor is the live core, merely stopped, and any wake
    // resumes it.
    const { sbx, map } = fenced();
    let tags = BASE;
    const { done, ops } = removal({ stop: () => (tags = `${BASE}-g1`) });
    expect(await clearStaleFence(sbx, BASE, BASE, async () => tags, stale, ops)).toBe("moved");
    expect(done).toEqual([`stop ${BASE}-g1`]);
    expect(map.get(MOVED_FILE)?.toString()).toBe(
      `{"format":1,"successor":"${BASE}-g1","base":"${BASE}"}\n`,
    );
    expect(map.get("/data/trust")?.toString()).toBe(`${fencedTrust(`${BASE}-g1`)}`);
  });

  it("keeps the source fenced, and never touches a Drive, when the commit lands while its successor is deleted", async () => {
    const { sbx, map } = fenced();
    let tags = BASE;
    const { done, ops } = removal({
      deleteSandbox: () => (tags = `${BASE}-g1`),
    });
    const errors = vi.spyOn(console, "error").mockImplementation(() => {});
    try {
      expect(await clearStaleFence(sbx, BASE, BASE, async () => tags, stale, ops)).toBe("unknown");
      // The live store is on the successor's Drive, which nothing deleted;
      // the log says how to bring the core back.
      expect(done).toEqual([`stop ${BASE}-g1`, `delete Sandbox ${BASE}-g1`]);
      expect(String(errors.mock.calls[0]?.[0])).toContain(`create a Sandbox named ${BASE}-g1`);
    } finally {
      errors.mockRestore();
    }
    expect(map.has(FENCE_FILE)).toBe(true);
    expect(map.get("/data/trust")?.toString()).toBe(`${fencedTrust(`${BASE}-g1`)}`);
  });

  it("keeps the source fenced when the tags can't be read after its successor stopped", async () => {
    const { sbx, map } = fenced();
    let reads = 0;
    const tags = async () => {
      if (reads++ === 0) return BASE;
      throw new Error("Status code 503 is not ok");
    };
    const { done, ops } = removal();
    expect(await clearStaleFence(sbx, BASE, BASE, tags, stale, ops)).toBe("unknown");
    expect(done).toEqual([`stop ${BASE}-g1`]);
    expect(map.has(FENCE_FILE)).toBe(true);
  });

  it("never unfences a source whose handover committed: it marks it moved instead", async () => {
    // The commit flipped the base, but the function died before retiring
    // the source: unfencing it would start a second writer on old data.
    const { sbx, map } = fenced();
    expect(await clearStaleFence(sbx, BASE, BASE, async () => `${BASE}-g1`, stale)).toBe("moved");
    // No version's start script runs a core there any more.
    expect(map.get("/data/version")?.toString()).toBe(`${RETIRED_VERSION}\n`);
    expect(map.get(MOVED_FILE)?.toString()).toBe(
      `{"format":1,"successor":"${BASE}-g1","base":"${BASE}"}\n`,
    );
    expect(map.get("/data/trust")?.toString()).toBe(`${fencedTrust(`${BASE}-g1`)}`);
  });

  it("leaves a stale fence alone while the base's tags can't be read", async () => {
    const { sbx, map } = fenced();
    const unreadable = async (): Promise<string> => {
      throw new Error("Status code 503 is not ok");
    };
    expect(await clearStaleFence(sbx, BASE, BASE, unreadable, stale)).toBe("unknown");
    expect(map.has(FENCE_FILE)).toBe(true);
    expect(map.has(MOVED_FILE)).toBe(false);
  });

  it("never settles a fence of another format, or one that doesn't parse", async () => {
    for (const raw of [
      JSON.stringify({
        format: 2,
        attempt: "a",
        successor: `${BASE}-g1`,
        since: 1_000,
      }),
      JSON.stringify({ attempt: "a", successor: `${BASE}-g1`, since: 1_000 }),
      '{"format":1,"since":',
    ]) {
      const { sbx, map } = sandbox({
        [FENCE_FILE]: raw,
        "/data/trust": "fenced",
      });
      expect(await clearStaleFence(sbx, BASE, BASE, async () => BASE, 10 * FENCE_STALE_MS)).toBe(
        "unknown",
      );
      expect(map.get(FENCE_FILE)?.toString()).toBe(raw);
      expect(map.get("/data/trust")?.toString()).toBe("fenced");
    }
  });

  it("never unfences a source whose handover's successor couldn't be removed", async () => {
    const { sbx, map } = fenced();
    const failing = async () => {
      throw new Error("Status code 500 is not ok");
    };
    for (const ops of [
      { stop: failing, deleteSandbox: async () => {} },
      { stop: async () => {}, deleteSandbox: failing },
    ]) {
      expect(await clearStaleFence(sbx, BASE, BASE, async () => BASE, stale, ops)).toBe("unknown");
      expect(map.has(FENCE_FILE)).toBe(true);
    }
    // Nor without a way to remove it.
    expect(await clearStaleFence(sbx, BASE, BASE, async () => BASE, stale)).toBe("unknown");
    expect(map.has(FENCE_FILE)).toBe(true);
  });

  it("finds nothing to settle without a fence", async () => {
    const { sbx } = sandbox({});
    expect(await clearStaleFence(sbx, BASE, BASE, async () => BASE)).toBe("none");
  });

  it("outlives any handover that could still commit, with a wide margin", () => {
    // A commit is sent before the deadline and gives up after the call's
    // timeout; a stale fence comes well after both.
    expect(
      FENCE_STALE_MS - (FENCE_COMMIT_DEADLINE_MS + COMMIT_CALL_TIMEOUT_MS),
    ).toBeGreaterThanOrEqual(60_000);
  });
});

// What a handover stores outlives the process that wrote it, and other
// versions read it: each encoding is pinned byte for byte (format 1; see the
// encodings comment in vercel-handover.ts).
describe("vercel() handover durable encodings", () => {
  it("names generations and tags as format 1 does", () => {
    expect(generationName("jazz-prj-abc-production", 0)).toBe("jazz-prj-abc-production");
    expect(generationName("jazz-prj-abc-production", 12)).toBe("jazz-prj-abc-production-g12");
    expect([LIVE_TAG, GENERATION_TAG]).toEqual(["jazz-live", "jazz-generation"]);
  });

  it("writes the fence, the moved file, the trust and the retired version as format 1 does", () => {
    expect(
      fenceFile(
        "0b6f6f8e-7d1c-4c8e-9a43-2f0e4f1d9c11",
        "jazz-prj-abc-production-g1",
        1796040000000,
      ),
    ).toBe(
      '{"format":1,"attempt":"0b6f6f8e-7d1c-4c8e-9a43-2f0e4f1d9c11","successor":"jazz-prj-abc-production-g1","since":1796040000000}',
    );
    expect(movedFile("jazz-prj-abc-production-g1", "jazz-prj-abc-production")).toBe(
      '{"format":1,"successor":"jazz-prj-abc-production-g1","base":"jazz-prj-abc-production"}\n',
    );
    expect(fencedTrust("jazz-prj-abc-production-g1")).toBe(
      "handed-over:1 this core moves to Sandbox jazz-prj-abc-production-g1; upgrade jazz-tools to reach it (do not delete this file) moved-to-jazz-prj-abc-production-g1",
    );
    expect(RETIRED_VERSION).toBe("9999.0.0-handed-over");
  });
});
