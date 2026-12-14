// The handover driver's state machine (vercel-handover-driver.ts) on a
// scripted clock and a scripted handover: every transition, what it keeps
// across a restart, its deadlines, retries and the declared cold fallback;
// and its scripts, with real bash and flock: one driver however many
// triggers, and earlier versions' handover claims refused.
import { execFile, spawn } from "node:child_process";
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  readdirSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import { describe, expect, it } from "vitest";
import {
  ATTEMPT_MAX_MS,
  BACKOFF_MS,
  FINAL_MARGIN_MS,
  MIN_ATTEMPT_MS,
  SESSION_LIMIT_MS,
  TOKEN_MIN_LEFT_MS,
  TOKEN_MIN_START_MS,
  claimSession,
  driverStartScript,
  readDriverTokens,
  freshestToken,
  parseDriverToken,
  parseTriggerOutput,
  runDriver,
  triggerScript,
  type DriverConfig,
  type DriverDeps,
  type DriverPhase,
  type DriverState,
  type DriverToken,
} from "./vercel-handover-driver.js";
import { HandoverAborted, HandoverUnsettled, type HandoverPhase } from "./vercel-handover.js";
import { claimHandoverScript } from "./vercel-store.js";

const run = promisify(execFile);
const BASE = "jazz-prj-abc-production";
const SESSION = Date.UTC(2026, 11, 2, 5, 19);
const HOUR = 60 * 60_000;

const CONFIG: DriverConfig = {
  format: 1,
  base: BASE,
  sourceName: BASE,
  session: SESSION,
  region: "iad1",
  vcpus: 1,
  idleMs: 300_000,
  maxDriveBytes: 10 * 1024 ** 3,
  startScript: "# start",
};

const ALL_PHASES: HandoverPhase[] = [
  "successor-created",
  "copying",
  "caught-up",
  "fenced",
  "verified",
  "successor-serving",
  "committed",
  "retired",
];

type Attempt = (params: Parameters<DriverDeps["handOver"]>[0], h: Harness) => Promise<string>;

interface Harness {
  clock: number;
  state: DriverState | undefined;
  token: DriverToken | undefined;
  claim: "ours" | "held";
  live: string | Error;
  settles: Array<Awaited<ReturnType<DriverDeps["settle"]>>>;
  attempts: Array<{ at: number; deadline?: number }>;
  /** Whether the source's Drive has a fence. */
  fence: boolean;
  /** Core starts that fail before one works. */
  startFailures: number;
  calls: string[];
  log: string[];
  /** Runs before each sleep: lets a test change the world as time passes. */
  onSleep?: (h: Harness) => void;
}

/** A scripted world for the driver, starting 20 h into the session. */
function harness(attempt: Attempt, init: Partial<Harness> = {}) {
  const h: Harness = {
    clock: SESSION + 20 * HOUR,
    state: undefined,
    token: { token: "t", expiresAt: SESSION + 21 * HOUR },
    claim: "ours",
    live: BASE,
    settles: [],
    attempts: [],
    fence: false,
    startFailures: 0,
    calls: [],
    log: [],
    ...init,
  };
  const deps: DriverDeps = {
    config: CONFIG,
    now: () => h.clock,
    sleep: async (ms) => {
      h.onSleep?.(h);
      h.clock += ms;
    },
    log: (line) => h.log.push(line),
    readState: () => (h.state ? structuredClone(h.state) : undefined),
    writeState: (s) => {
      h.state = structuredClone(s);
    },
    token: () => (h.token && h.token.expiresAt > h.clock ? h.token : undefined),
    claim: () => h.claim,
    live: async () => {
      if (h.live instanceof Error) throw h.live;
      return h.live;
    },
    handOver: async (params) => {
      h.attempts.push({
        at: h.clock,
        ...(params.deadline && { deadline: params.deadline }),
      });
      return attempt(params, h);
    },
    settle: async () => {
      h.calls.push("settle");
      const settled = h.settles.shift() ?? "unknown";
      // As clearStaleFence does: unfencing or marking moved removes the fence.
      if (settled === "unfenced" || settled === "moved") h.fence = false;
      return settled;
    },
    startCore: async () => {
      h.calls.push("start core");
      if (h.startFailures > 0) {
        h.startFailures--;
        throw new Error("HTTP 502");
      }
    },
    fenced: async () => h.fence,
    stopAgent: async () => {
      h.calls.push("stop agent");
    },
    keepSourceAwake: async () => {
      h.calls.push("keep source awake");
    },
    retireSource: async () => {
      h.calls.push("retire source");
    },
  };
  return { h, drive: () => runDriver(deps) };
}

const phases = (h: Harness) => h.state!.history.map((e) => e.phase);

/** An attempt that passes every phase and hands over. */
const succeeds: Attempt = async (params) => {
  for (const phase of ALL_PHASES) params.onPhase?.(phase, "");
  return `${BASE}-g1`;
};

/** An attempt that reaches `upTo`, then is killed with its driver (never settles). */
const killedAt =
  (upTo: HandoverPhase): Attempt =>
  async (params) => {
    for (const phase of ALL_PHASES) {
      params.onPhase?.(phase, "");
      if (phase === upTo) break;
    }
    return new Promise<string>(() => {});
  };

/** Runs a driver until it is "killed": its handover never settles, so it is abandoned. */
async function runUntilKilled(drive: () => Promise<DriverState>) {
  void drive();
  // Let it reach the handover and its phases.
  for (let i = 0; i < 20; i++) await new Promise((r) => setImmediate(r));
}

const aborts =
  (why: string): Attempt =>
  async (params) => {
    params.onPhase?.("successor-created", "");
    params.onPhase?.("aborted", why);
    throw new HandoverAborted(why);
  };

describe("vercel() handover driver", () => {
  it("hands over once, persisting every phase as it enters it", async () => {
    const { h, drive } = harness(succeeds);
    const final = await drive();
    expect(final.phase).toBe("retired");
    expect(phases(h)).toEqual(["starting", "claimed", ...ALL_PHASES]);
    expect(h.attempts).toHaveLength(1);
    expect(final.successor).toBe(`${BASE}-g1`);
    // Persisted before handOver ends the source (and the driver with it).
    expect(h.state!.phase).toBe("retired");
    expect(h.log.join("\n")).toContain("claimed: attempt 1");
  });

  it("is done for the session once retired, gave up or not live: a restart starts nothing", async () => {
    for (const phase of ["retired", "gave-up", "not-live"] as DriverPhase[]) {
      const { h, drive } = harness(succeeds, {
        state: {
          format: 1,
          session: SESSION,
          phase,
          detail: "",
          at: 0,
          attempt: 1,
          history: [],
        },
      });
      expect((await drive()).phase).toBe(phase);
      expect(h.attempts).toEqual([]);
    }
  });

  it("refuses another session's state, and a config of another format", async () => {
    const { drive } = harness(succeeds, {
      state: {
        format: 1,
        session: 1,
        phase: "starting",
        detail: "",
        at: 0,
        attempt: 0,
        history: [],
      },
    });
    await expect(drive()).rejects.toThrow(/the state file is for session 1/);
    const other = runDriver({
      ...({} as DriverDeps),
      config: { ...CONFIG, format: 2 as never },
    });
    await expect(other).rejects.toThrow(/config format 2 isn't supported/);
  });

  it("waits for a token, saying why: no traffic, no handover", async () => {
    let polls = 0;
    const { h, drive } = harness(succeeds, {
      token: undefined,
      onSleep: (x) => {
        if (++polls === 4) x.token = { token: "t", expiresAt: x.clock + HOUR };
      },
    });
    expect((await drive()).phase).toBe("retired");
    // Entered once, not per poll.
    expect(phases(h).filter((p) => p === "waiting-token")).toHaveLength(1);
    expect(h.state!.history.find((e) => e.phase === "waiting-token")!.detail).toMatch(
      /no handover starts until a backend request brings a fresh one \(no traffic, no handover\)/,
    );
    expect(h.attempts).toHaveLength(1);
  });

  it("starts no attempt on a token about to expire", async () => {
    let polls = 0;
    const { h, drive } = harness(succeeds, {
      token: {
        token: "old",
        expiresAt: SESSION + 20 * HOUR + TOKEN_MIN_START_MS - 1,
      },
      onSleep: (x) => {
        if (++polls === 2) x.token = { token: "new", expiresAt: x.clock + HOUR };
      },
    });
    await drive();
    expect(h.state!.history.find((e) => e.phase === "waiting-token")!.detail).toMatch(
      /the Vercel API token expires in \d+ s and no fresher one came/,
    );
    expect(h.attempts).toHaveLength(1);
  });

  it("aborts an attempt whose token runs out, through handOver's precondition", async () => {
    const reasons: (string | undefined)[] = [];
    const { h, drive } = harness(
      async (params, x) => {
        params.onPhase?.("copying", "");
        reasons.push(params.precondition!());
        x.clock = x.token!.expiresAt - TOKEN_MIN_LEFT_MS + 1;
        const why = params.precondition!();
        reasons.push(why);
        params.onPhase?.("aborted", why!);
        throw new HandoverAborted(why!);
      },
      // No fresher token comes: it gives up once the token is gone.
    );
    const final = await drive();
    expect(reasons[0]).toBeUndefined();
    expect(reasons[1]).toMatch(/the Vercel API token expires in \d+ s and no fresher one came/);
    expect(phases(h)).toContain("backoff");
    expect(phases(h)).toContain("waiting-token");
    expect(final.phase).toBe("gave-up");
  });

  it("never takes over a claim an earlier version's function holds", async () => {
    let polls = 0;
    const { h, drive } = harness(succeeds, {
      claim: "held",
      onSleep: (x) => {
        if (++polls === 5) x.claim = "ours";
      },
    });
    expect((await drive()).phase).toBe("retired");
    expect(phases(h).filter((p) => p === "waiting-claim")).toHaveLength(1);
    expect(h.state!.history.find((e) => e.phase === "waiting-claim")!.detail).toMatch(
      /never taken over: its abort would delete the successor by name/,
    );
    // Nothing happened while it was held.
    expect(h.attempts).toHaveLength(1);
    expect(h.attempts[0]!.at).toBeGreaterThan(SESSION + 20 * HOUR);
  });

  it("does nothing when the base names another Sandbox as live", async () => {
    const { h, drive } = harness(succeeds, { live: `${BASE}-g1` });
    expect((await drive()).phase).toBe("not-live");
    expect(h.attempts).toEqual([]);
  });

  it("retries with growing backoff while time remains, then declares the cold restart", async () => {
    const { h, drive } = harness(aborts("the source's agent failed: disk on fire"), {
      token: { token: "t", expiresAt: Infinity },
    });
    const final = await drive();
    expect(final.phase).toBe("gave-up");
    expect(final.detail).toMatch(
      /the core restarts cold at the session limit \(.*\), the declared fallback/,
    );
    const starts = h.attempts.map((a) => a.at);
    const waits = starts.slice(1).map((t, i) => t - starts[i]!);
    // 1, 2, 4, 8, then 15 minutes each (attempts here take no time).
    expect(waits.slice(0, 6)).toEqual([...BACKOFF_MS, BACKOFF_MS.at(-1)]);
    // Every attempt's deadline ends before the session limit, with margin,
    // and none starts without the time it needs.
    const hardStop = SESSION + SESSION_LIMIT_MS - FINAL_MARGIN_MS;
    for (const a of h.attempts) {
      expect(a.deadline).toBeLessThanOrEqual(Math.min(a.at + ATTEMPT_MAX_MS, hardStop));
      expect(a.at).toBeLessThanOrEqual(hardStop - MIN_ATTEMPT_MS);
    }
    expect(h.clock).toBeLessThan(SESSION + SESSION_LIMIT_MS);
    expect(final.lastError).toMatch(/disk on fire/);
  });

  it("gives up into the cold restart when a deadline overrun leaves no time for another attempt", async () => {
    const { h, drive } = harness(
      async (params, x) => {
        params.onPhase?.("copying", "");
        // The copy runs into the attempt's deadline (handOver aborts there).
        x.clock = params.deadline!;
        const why = "the copy did not catch up by its deadline";
        params.onPhase?.("aborted", why);
        throw new HandoverAborted(why);
      },
      {
        clock: SESSION + SESSION_LIMIT_MS - FINAL_MARGIN_MS - 30 * 60_000,
        token: { token: "t", expiresAt: Infinity },
      },
    );
    const final = await drive();
    expect(h.attempts).toHaveLength(1);
    // Capped by the session limit, not the attempt's own 45 minutes.
    expect(h.attempts[0]!.deadline).toBe(SESSION + SESSION_LIMIT_MS - FINAL_MARGIN_MS);
    expect(phases(h)).toEqual(["starting", "claimed", "copying", "aborted", "gave-up"]);
    expect(final.detail).toMatch(/attempt 1 failed \(the copy did not catch up by its deadline\)/);
    expect(final.detail).toMatch(/restarts cold/);
  });

  it("starts no attempt that can't finish before the session limit", async () => {
    const { h, drive } = harness(succeeds, {
      clock: SESSION + SESSION_LIMIT_MS - FINAL_MARGIN_MS - MIN_ATTEMPT_MS + 1,
    });
    expect((await drive()).phase).toBe("gave-up");
    expect(h.attempts).toEqual([]);
  });

  it("keeps the HTTP status of a refused WAL copy in its record (a successor stopped mid-follow)", async () => {
    const why =
      'the source\'s agent failed: the successor refused WAL bytes at 203490952: HTTP 502 {"status":502,"body":"SANDBOX_STOPPED"}';
    let n = 0;
    const { h, drive } = harness(async (params, x) =>
      ++n === 1 ? aborts(why)(params, x) : succeeds(params, x),
    );
    expect((await drive()).phase).toBe("retired");
    const backoff = h.state!.history.find((e) => e.phase === "backoff")!;
    expect(backoff.detail).toContain("HTTP 502");
    expect(backoff.detail).toContain("SANDBOX_STOPPED");
    expect(h.attempts[1]!.at - h.attempts[0]!.at).toBe(BACKOFF_MS[0]);
  });

  for (const phase of ["copying", "caught-up"] as const) {
    it(`abandons an attempt whose driver was killed during ${phase}, and tries again`, async () => {
      const first = harness(killedAt(phase));
      await runUntilKilled(first.drive);
      expect(first.h.state!.phase).toBe(phase);
      // A trigger starts a new driver: same state, same session.
      const { h, drive } = harness(succeeds, {
        state: first.h.state,
        clock: first.h.clock + 60_000,
      });
      expect((await drive()).phase).toBe("retired");
      expect(h.calls[0]).toBe("stop agent");
      const after = phases(h).slice(phases(h).indexOf(phase) + 1);
      expect(after.slice(0, 3)).toEqual(["aborted", "backoff", "claimed"]);
      expect(h.state!.history.find((e) => e.phase === "aborted")!.detail).toMatch(
        new RegExp(`the driver restarted during ${phase}; attempt 1 is abandoned`),
      );
      expect(h.state!.attempt).toBe(2);
    });
  }

  it("settles the fence of a driver killed after it, retiring once the commit had landed", async () => {
    const first = harness(killedAt("verified"));
    await runUntilKilled(first.drive);
    const { h, drive } = harness(succeeds, {
      state: first.h.state,
      settles: ["fresh", "fresh", "moved"],
    });
    const final = await drive();
    expect(final.phase).toBe("retired");
    expect(final.detail).toMatch(/the commit had landed/);
    expect(h.calls.filter((c) => c === "settle")).toHaveLength(3);
    // Its session is kept alive while it waits; then the source ends.
    expect(h.calls).toContain("keep source awake");
    expect(h.calls.at(-1)).toBe("retire source");
    expect(h.attempts).toEqual([]);
  });

  it("settles the fence of a driver killed after it, serving on and trying again when the commit hadn't landed", async () => {
    const first = harness(killedAt("fenced"));
    await runUntilKilled(first.drive);
    const { h, drive } = harness(succeeds, {
      state: first.h.state,
      settles: ["unknown", "unfenced"],
    });
    expect((await drive()).phase).toBe("retired");
    expect(h.calls.slice(0, 4)).toEqual([
      "keep source awake",
      "settle",
      "keep source awake",
      "settle",
    ]);
    expect(h.calls).toContain("start core");
    const p = phases(h);
    expect(p.slice(p.indexOf("settling"), p.indexOf("settling") + 4)).toEqual([
      "settling",
      "aborted",
      "backoff",
      "claimed",
    ]);
  });

  it("settles a fence written just before its driver was killed, though its phase says caught-up", async () => {
    const first = harness(killedAt("caught-up"));
    await runUntilKilled(first.drive);
    // The fence is on the Drive; `fenced` never made it to the state.
    const { h, drive } = harness(succeeds, {
      state: first.h.state,
      fence: true,
      settles: ["fresh", "unfenced"],
    });
    expect((await drive()).phase).toBe("retired");
    expect(h.calls).not.toContain("stop agent");
    const p = phases(h);
    expect(p.slice(p.indexOf("settling"), p.indexOf("settling") + 4)).toEqual([
      "settling",
      "aborted",
      "backoff",
      "claimed",
    ]);
    expect(h.calls).toContain("start core");
  });

  it("keeps settling until the source's core starts again", async () => {
    const first = harness(killedAt("fenced"));
    await runUntilKilled(first.drive);
    const { h, drive } = harness(succeeds, {
      state: first.h.state,
      settles: ["unfenced", "none"],
      startFailures: 1,
    });
    expect((await drive()).phase).toBe("retired");
    // Unfenced, but the start failed: the next round finds no fence and the
    // source still live, and starts its core.
    expect(h.calls.filter((c) => c === "start core")).toHaveLength(2);
    expect(h.log.join("\n")).toMatch(
      /starting the source's core failed, trying again: Error: HTTP 502/,
    );
  });

  it("settles a commit whose outcome isn't known instead of trying again blindly", async () => {
    const { h, drive } = harness(
      async (params) => {
        for (const p of [
          "successor-created",
          "copying",
          "caught-up",
          "fenced",
          "verified",
          "successor-serving",
        ] as const)
          params.onPhase?.(p, "");
        throw new HandoverUnsettled("the commit failed (HTTP 504)");
      },
      { settles: ["fresh", "moved"] },
    );
    const final = await drive();
    expect(final.phase).toBe("retired");
    expect(h.attempts).toHaveLength(1);
    expect(h.state!.history.find((e) => e.phase === "settling")!.detail).toMatch(/HTTP 504/);
  });

  it("counts a handover that committed and then failed to retire as handed over", async () => {
    const { drive } = harness(async (params) => {
      params.onPhase?.("committed", "g1 serves");
      throw new Error("stopping the source: HTTP 500");
    });
    const final = await drive();
    expect(final.phase).toBe("retired");
    expect(final.detail).toMatch(
      /committed \(g1 serves\), then: Error: stopping the source: HTTP 500/,
    );
  });

  it("tries again later when the base's tags can't be read", async () => {
    let n = 0;
    const { h, drive } = harness(succeeds, {
      live: new Error("HTTP 503"),
      onSleep: (x) => {
        if (++n === 1) x.live = BASE;
      },
    });
    expect((await drive()).phase).toBe("retired");
    expect(h.state!.history.find((e) => e.phase === "backoff")!.detail).toMatch(/HTTP 503/);
  });
});

describe("vercel() handover driver, fences no attempt holds", () => {
  it("settles a fence left by a restart from backoff before it starts another attempt", async () => {
    const { h, drive } = harness(succeeds, {
      state: {
        format: 1,
        session: SESSION,
        phase: "backoff",
        detail: "",
        at: 0,
        attempt: 1,
        history: [],
        nextAttemptAt: SESSION + 20 * HOUR,
      },
      fence: true,
      settles: ["fresh", "unfenced"],
    });
    expect((await drive()).phase).toBe("retired");
    // Settled (and the core started) before attempt 2 claimed anything.
    const p = phases(h);
    expect(p.indexOf("settling")).toBeLessThan(p.indexOf("claimed"));
    expect(h.calls).toContain("start core");
    expect(h.attempts).toHaveLength(1);
  });

  it("settles the fence an abort couldn't remove before the next attempt", async () => {
    let n = 0;
    const { h, drive } = harness(
      async (params, x) => {
        if (++n > 1) return succeeds(params, x);
        params.onPhase?.("fenced", "");
        // The abort's cleanup failed: the fence stays on the Drive.
        x.fence = true;
        params.onPhase?.("aborted", "the successor's core did not answer /health");
        throw new Error("…aborted: …; cleaning up also failed: unfencing the source: HTTP 500");
      },
      { settles: ["unfenced"] },
    );
    expect((await drive()).phase).toBe("retired");
    const p = phases(h);
    const second = p.lastIndexOf("claimed");
    expect(p.slice(p.indexOf("backoff"), second + 1)).toEqual(["backoff", "settling", "claimed"]);
    expect(h.calls).toContain("start core");
  });

  it("stops waiting for an earlier version's claim once the base names another Sandbox", async () => {
    let polls = 0;
    const { h, drive } = harness(succeeds, {
      claim: "held",
      onSleep: (x) => {
        // That version's handover committed.
        if (++polls === 3) x.live = `${BASE}-g1`;
      },
    });
    const final = await drive();
    expect(final.phase).toBe("not-live");
    expect(h.attempts).toEqual([]);
  });
});

describe("vercel() handover driver's files", () => {
  const dir = () => mkdtempSync(join(tmpdir(), "jazz-driver-files-"));
  const jwt = (claims: object) =>
    `${Buffer.from("{}").toString("base64url")}.${Buffer.from(JSON.stringify(claims)).toString("base64url")}.sig`;

  it("uses the dropped token that lasts longest, removing expired and unreadable drops", () => {
    const tokens = dir();
    writeFileSync(join(tokens, "1.json"), JSON.stringify({ token: jwt({ exp: 100 }) }));
    writeFileSync(
      join(tokens, "2.json"),
      JSON.stringify({ token: jwt({ exp: 300, owner_id: "team_x", project_id: "prj_y" }) }),
    );
    writeFileSync(join(tokens, "3.json"), JSON.stringify({ token: jwt({ exp: 10 }) }));
    writeFileSync(join(tokens, "4.json"), "not json");
    // A drop the trigger is still writing (a dot file) is not read.
    writeFileSync(join(tokens, ".drop-1"), "partial");
    expect(readDriverTokens(tokens, 50_000)).toMatchObject({
      teamId: "team_x",
      projectId: "prj_y",
      expiresAt: 300_000,
    });
    expect(readdirSync(tokens).sort()).toEqual([".drop-1", "1.json", "2.json"]);
    expect(readDriverTokens(join(tokens, "missing"), 0)).toBeUndefined();
  });

  it("claims the session as a directory, keeps it, and never takes over an earlier version's claim", async () => {
    const root = dir();
    mkdirSync(join(root, "tmp"));
    const ours = join(root, "tmp", "jazz-handover-claim-1");
    expect(claimSession(ours, 42)).toBe("ours");
    expect(readFileSync(join(ours, "driver"), "utf8")).toBe("42\n");
    expect(claimSession(ours, 42)).toBe("ours");
    // An earlier version's function claimed session 2 first, as it does.
    await run("bash", ["-c", claimHandoverScript(root), "jazz-claim-handover", "2"]);
    expect(claimSession(join(root, "tmp", "jazz-handover-claim-2"), 42)).toBe("held");
  });
});

describe("vercel() handover driver's token", () => {
  const jwt = (exp: number) =>
    `${Buffer.from("{}").toString("base64url")}.${Buffer.from(JSON.stringify({ exp })).toString("base64url")}.sig`;

  it("reads an OIDC token's expiry, team and project, and takes an access token as not expiring", () => {
    expect(parseDriverToken(JSON.stringify({ token: jwt(1000) }))).toEqual({
      token: jwt(1000),
      expiresAt: 1_000_000,
    });
    // @vercel/sandbox refuses a token without its team and project: an
    // OIDC token names both.
    const oidc = `${Buffer.from("{}").toString("base64url")}.${Buffer.from(
      JSON.stringify({ exp: 1000, owner_id: "team_x", project_id: "prj_y" }),
    ).toString("base64url")}.sig`;
    expect(parseDriverToken(JSON.stringify({ token: oidc }))).toEqual({
      token: oidc,
      teamId: "team_x",
      projectId: "prj_y",
      expiresAt: 1_000_000,
    });
    expect(
      parseDriverToken(JSON.stringify({ token: "vcp_abc", teamId: "team", projectId: "prj" })),
    ).toEqual({
      token: "vcp_abc",
      teamId: "team",
      projectId: "prj",
      expiresAt: Infinity,
    });
    expect(parseDriverToken("not json")).toBeUndefined();
    expect(parseDriverToken(JSON.stringify({ token: "" }))).toBeUndefined();
  });

  it("uses the token that lasts longest, never an expired one", () => {
    const a = { token: "a", expiresAt: 100 };
    const b = { token: "b", expiresAt: 300 };
    expect(freshestToken([a, b], 50)).toBe(b);
    expect(freshestToken([a, b], 300)).toBeUndefined();
  });
});

describe("vercel() handover driver's scripts", () => {
  /** A Sandbox's /tmp and /data under a temporary root. */
  const sandbox = () => {
    const root = mkdtempSync(join(tmpdir(), "jazz-driver-"));
    mkdirSync(join(root, "tmp"));
    mkdirSync(join(root, "data"));
    return { root, dir: join(root, "tmp", "jazz-driver") };
  };

  it("reports what's missing and drops the token, starting nothing", async () => {
    const { dir } = sandbox();
    const { stdout } = await run(
      "bash",
      ["-c", triggerScript(dir), "jazz-trigger-handover", "123", "driver-x.js"],
      {
        env: { ...process.env, JAZZ_DRIVER_TOKEN: '{"token":"t"}' },
      },
    );
    expect(parseTriggerOutput(stdout)).toEqual({
      filesReady: false,
      running: false,
    });
    const { stdout: tokens } = await run("bash", ["-c", `cat ${dir}/tokens/*.json`]);
    expect(tokens).toBe('{"token":"t"}');
    const { stdout: mode } = await run("stat", ["-c", "%a", join(dir, "tokens")]);
    expect(mode.trim()).toBe("700");
  });

  it("runs exactly one driver however many triggers start one at once", async () => {
    const { root, dir } = sandbox();
    mkdirSync(dir, { recursive: true });
    const starts = join(root, "starts");
    // A stand-in driver: records that it ran, and runs for a while.
    writeFileSync(
      join(dir, "driver-x.js"),
      `require("fs").appendFileSync(${JSON.stringify(starts)}, process.pid + "\\n"); setTimeout(() => {}, 9000);`,
    );
    writeFileSync(join(dir, "config-123.json"), "{}");
    const log = join(root, "data", "handover.log");
    const start = () =>
      new Promise<number | null>((resolve) => {
        const child = spawn("bash", [
          "-c",
          driverStartScript(dir, log),
          "jazz-start-driver",
          "123",
          "driver-x.js",
        ]);
        child.on("close", resolve);
      });
    // Three function instances, at the same moment.
    const started = Promise.all([start(), start(), start()]);
    await new Promise((r) => setTimeout(r, 1000));
    const { stdout } = await run("bash", [
      "-c",
      triggerScript(dir),
      "jazz-trigger-handover",
      "123",
      "driver-x.js",
    ]);
    expect(parseTriggerOutput(stdout)).toMatchObject({
      filesReady: true,
      running: true,
    });
    // Those that found the lock taken gave up after 5 s, successfully; the
    // driver ran to its end.
    expect(await started).toEqual([0, 0, 0]);
    expect(readFileSync(starts, "utf8").trim().split("\n")).toHaveLength(1);
    // Once it ended, the next trigger may start one again.
    const { stdout: after } = await run("bash", [
      "-c",
      triggerScript(dir),
      "jazz-trigger-handover",
      "123",
      "driver-x.js",
    ]);
    expect(parseTriggerOutput(after).running).toBe(false);
  }, 20_000);

  it("prints the driver's state for the function to log", async () => {
    const { dir } = sandbox();
    mkdirSync(dir, { recursive: true });
    writeFileSync(join(dir, "state-123.json"), JSON.stringify({ phase: "copying", detail: "x" }));
    const { stdout } = await run("bash", [
      "-c",
      triggerScript(dir),
      "jazz-trigger-handover",
      "123",
      "driver-x.js",
    ]);
    expect(parseTriggerOutput(stdout).state).toEqual({
      phase: "copying",
      detail: "x",
    });
  });

  it("holds the session's claim so that earlier versions can neither claim nor release it", async () => {
    const { root } = sandbox();
    // The driver's claim: a directory, not empty.
    const claim = join(root, "tmp", "jazz-handover-claim-123");
    mkdirSync(claim);
    writeFileSync(join(claim, "driver"), "1\n");
    // A beta.7 function's claim fails...
    const claimed = await run("bash", [
      "-c",
      claimHandoverScript(root),
      "jazz-claim-handover",
      "123",
    ]).then(
      () => true,
      () => false,
    );
    expect(claimed).toBe(false);
    // ...and so does its release, after an attempt of its own aborted.
    await run("bash", [
      "-c",
      `rm -f ${root}/tmp/"jazz-handover-claim-$1" 2>/dev/null || true`,
      "x",
      "123",
    ]);
    expect(existsSync(claim)).toBe(true);
    // As does its sweep of other sessions' claims, for a later session's function.
    await run("bash", ["-c", claimHandoverScript(root), "jazz-claim-handover", "456"]).catch(
      () => {},
    );
    expect(existsSync(claim)).toBe(true);
  });
});
