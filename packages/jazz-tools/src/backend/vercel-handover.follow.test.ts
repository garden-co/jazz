// How the store's other function instances follow a handover another
// instance committed: within about a second, without ever touching the
// retired source (any command or file read resumes a stopped Sandbox, which
// would leave it running next to its successor), and without starting a
// core on a Drive a handover holds.
import { createServer, type Server } from "node:http";
import { type AddressInfo } from "node:net";
import { afterEach, describe, expect, it } from "vitest";
import {
  FENCE_FILE,
  FENCE_STALE_MS,
  GENERATION_TAG,
  LIVE_TAG,
  MOVED_FILE,
} from "./vercel-handover.js";
import {
  DEFAULT_ROTATE_AFTER_MS,
  formatDuration,
  openVercelCore,
  type SandboxHandle,
  type SandboxSdk,
} from "./vercel-store.js";

const BASE = "jazz-prj-test-production";
const G1 = `${BASE}-g1`;
const TRUST = "https://oidc.example aud owner:x:project:y:environment:production";

const servers: Server[] = [];
afterEach(async () => {
  for (const server of servers.splice(0)) await new Promise((r) => server.close(r));
});

/** A core's port: answers /health while `up`, else as Vercel's router does for a core that doesn't listen. */
async function corePort() {
  const port = { up: true, url: "", forwarding: false };
  const server = createServer((request, response) => {
    if (port.up) {
      // A retired first Sandbox's forwarder says so on /health.
      if (port.forwarding) response.setHeader("x-jazz-forwarding", "1");
      response.end("ok");
    } else {
      response.statusCode = 502;
      response.setHeader("x-vercel-error", "SANDBOX_NOT_LISTENING");
      response.end();
    }
  });
  await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
  servers.push(server);
  port.url = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  return port;
}

interface Box {
  status: string;
  tags: Record<string, string>;
  files: Map<string, Buffer>;
  port: { up: boolean; url: string; forwarding: boolean };
  startedAt: Date;
  /** What touched it (commands, file reads and writes), with whether it was stopped then. */
  touched: string[];
  /** Runs when it is stopped (the tags changing meanwhile, say). */
  onStop?: () => void;
  /** What the handover trigger script prints (default: nothing in place yet). */
  trigger?: string;
  /** The environments commands ran with. */
  env: Record<string, string>[];
}

/** Drives deleted through the fake SDK, by any test. */
const deletedDrives: string[] = [];

function fakeSdk(boxes: Map<string, Box>): SandboxSdk {
  const handle = (name: string): SandboxHandle => {
    const b = boxes.get(name)!;
    const touch = (what: string) => {
      b.touched.push(`${what}${b.status === "running" ? "" : " (while stopped)"}`);
      // As Vercel does: any command or file access resumes a stopped Sandbox.
      if (b.status !== "running") b.status = "running";
    };
    return {
      get status() {
        return b.status;
      },
      region: "iad1",
      get tags() {
        return { ...b.tags };
      },
      domain: () => b.port.url,
      currentSession: () => ({
        startedAt: b.startedAt,
        timeout: 600_000,
        extendTimeout: async () => {},
      }),
      async runCommand({ args, env }) {
        touch(`run ${args[2] ?? args.join(" ").slice(0, 40)}`);
        if (env) b.env.push(env);
        if (args[2] === "jazz-trigger-handover") {
          return {
            exitCode: 0,
            stdout: async () => b.trigger ?? "files missing\ndriver idle\n",
          };
        }
        if (args[2] === "jazz-core-state") {
          return {
            exitCode: 0,
            stdout: async () => (b.port.up ? "listening 1\n" : "down\n"),
          };
        }
        const command = args.join(" ");
        // As the scripts do: removing files, and a start that runs a core
        // only on a Drive no handover holds.
        if (command.includes("rm -f")) {
          for (const word of command.split(/[\s;]+/)) b.files.delete(word);
        }
        if (
          command.includes("jazz-start-") &&
          !b.files.has(FENCE_FILE) &&
          !b.files.has(MOVED_FILE)
        ) {
          b.port.up = true;
        }
        return { exitCode: 0, stdout: async () => "" };
      },
      async writeFiles(files) {
        touch("write");
        for (const f of files) b.files.set(f.path, f.content);
      },
      async readFileToBuffer({ path }) {
        touch(`read ${path}`);
        return b.files.get(path) ?? null;
      },
      async stop() {
        b.status = "stopped";
        b.onStop?.();
      },
      async delete() {
        boxes.delete(name);
      },
    };
  };
  return {
    Sandbox: {
      async get(params) {
        const name = String(params.name);
        if (!boxes.has(name)) throw Object.assign(new Error("404"), { response: { status: 404 } });
        if (params.resume) {
          const b = boxes.get(name)!;
          b.status = "running";
          await (params.onResume as (s: SandboxHandle) => Promise<void>)(handle(name));
        }
        return handle(name);
      },
      async create() {
        throw new Error("no core is created in these tests");
      },
    },
    Drive: {
      async get(params: { name: string }) {
        return {
          region: "iad1",
          delete: async () => {
            deletedDrives.push(params.name);
          },
        };
      },
      async getOrCreate() {
        throw new Error("no core is created in these tests");
      },
    },
  };
}

async function box(files: Record<string, string> = {}): Promise<Box> {
  return {
    status: "running",
    tags: {},
    files: new Map(
      Object.entries({
        "/data/app-id": "app\n",
        "/data/trust": `${TRUST}\n`,
        ...files,
      }).map(([k, v]) => [k, Buffer.from(v)]),
    ),
    port: await corePort(),
    startedAt: new Date(),
    touched: [],
    env: [],
  };
}

async function open(
  boxes: Map<string, Box>,
  rotate: { rotateAfterMs?: number } = { rotateAfterMs: 0 },
) {
  const token = (() => {
    const part = (v: unknown) => Buffer.from(JSON.stringify(v)).toString("base64url");
    const [iss, aud, sub] = TRUST.split(" ");
    return `${part({ alg: "none" })}.${part({ iss, aud, sub, exp: Math.floor(Date.now() / 1000) + 600 })}.x`;
  })();
  const reached: string[] = [];
  const core = await openVercelCore({
    options: {
      namespace: "production",
      blobs: "sqlite",
      region: "iad1",
      ...rotate,
      sdk: fakeSdk(boxes),
      backendCredential: () => token,
      credentials: {
        token: "vercel-token",
        teamId: "team_test",
        projectId: "prj_test",
      },
    },
    handoverDriver: DRIVER,
    openRemote: ({ url }) =>
      ({
        serverUrl: url,
        async handle() {
          const response = await fetch(`${url}/health`);
          reached.push(url);
          const headers: string[][] = [];
          response.headers.forEach((value, name) => headers.push([name, value]));
          return { status: response.status, headers, body: new Uint8Array() };
        },
        openSocket(
          _headers: unknown,
          onEvent: (e: null, ev: { kind: string; code: number }) => void,
        ) {
          // A connection the router never passes to the core: it ends unopened.
          setTimeout(() => onEvent(null, { kind: "close", code: 1006 }), 10);
          return {
            send: () => true,
            close: () => {},
            opened: new Promise<void>(() => {}),
          };
        },
        close: async () => {},
      }) as never,
    version: "1.0.0",
    env: { VERCEL_PROJECT_ID: "prj_test" },
  });
  return { core, reached };
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const DRIVER = { source: "// the handover driver", id: "driver-test.js" };

describe("vercel() store following a handover", () => {
  it("reaches the successor once the base names it, never touching the retired source", async () => {
    const base = await box();
    const g1 = await box();
    const boxes = new Map([[BASE, base]]);
    const { core, reached } = await open(boxes);
    try {
      // Another instance hands over: the source's core stops, the base names
      // the successor, and the source is retired and stopped.
      boxes.set(G1, g1);
      base.port.up = false;
      base.tags = { [LIVE_TAG]: G1, [GENERATION_TAG]: "1" };
      base.files.set(MOVED_FILE, Buffer.from(`${G1}\n`));
      base.status = "stopped";
      const touchedBefore = base.touched.length;
      const t0 = performance.now();
      await core.handle("GET", "/health", [], new Uint8Array());
      expect(performance.now() - t0).toBeLessThan(3_000);
      expect(reached.at(-1)).toBe(g1.port.url);
      expect(base.touched.slice(touchedBefore)).toEqual([]);
      expect(base.status).toBe("stopped");
    } finally {
      await core.close();
    }
  }, 30_000);

  it("follows a commit made while it waits on a source being cut over, starting no core there", async () => {
    const base = await box();
    const g1 = await box();
    const boxes = new Map([[BASE, base]]);
    const { core, reached } = await open(boxes);
    try {
      // The cutover: the source is fenced and its core stopped, still running.
      base.port.up = false;
      base.files.set(FENCE_FILE, Buffer.from(JSON.stringify({ attempt: "a", since: Date.now() })));
      // The commit comes 1.5 s later; then the source is retired and stops.
      setTimeout(() => {
        boxes.set(G1, g1);
        base.tags = { [LIVE_TAG]: G1, [GENERATION_TAG]: "1" };
      }, 1_500);
      setTimeout(() => {
        base.files.set(MOVED_FILE, Buffer.from(`${G1}\n`));
        base.status = "stopped";
      }, 2_500);
      const t0 = performance.now();
      await core.handle("GET", "/health", [], new Uint8Array());
      // Within about a second of the commit, not when the source stops.
      expect(performance.now() - t0).toBeLessThan(3_500);
      expect(reached.at(-1)).toBe(g1.port.url);
      // No start ran on the fenced source, and nothing resumed it.
      expect(base.touched.filter((t) => t.startsWith("write") || t.includes("jazz-start"))).toEqual(
        [],
      );
      expect(base.touched.filter((t) => t.includes("while stopped"))).toEqual([]);
    } finally {
      await core.close();
    }
  }, 30_000);

  it("never recycles a Sandbox a handover retired, however its connections failed", async () => {
    const base = await box();
    const g1 = await box();
    const boxes = new Map([[BASE, base]]);
    const { core, reached } = await open(boxes);
    try {
      // Two connections end without reaching the base's core, 20 s apart:
      // enough to recycle its session (UNREACHED_RECYCLE_MS/COUNT).
      core.openSocket([], () => {});
      await sleep(20_500);
      core.openSocket([], () => {});
      await sleep(500);
      // Meanwhile another instance handed the core over to g1; the base
      // retired and stopped.
      boxes.set(G1, g1);
      base.tags = { [LIVE_TAG]: G1, [GENERATION_TAG]: "1" };
      base.files.set(MOVED_FILE, Buffer.from(`${G1}\n`));
      base.port.up = false;
      base.status = "stopped";
      const touchedBefore = base.touched.length;
      await core.handle("GET", "/health", [], new Uint8Array());
      expect(reached.at(-1)).toBe(g1.port.url);
      // Recycling the base would have run a command there and resumed it.
      expect(base.touched.slice(touchedBefore)).toEqual([]);
      expect(base.status).toBe("stopped");
    } finally {
      await core.close();
    }
  }, 60_000);

  it("follows the first Sandbox's jazz-live tag within one check, even while it forwards", async () => {
    const base = await box();
    const g1 = await box();
    const boxes = new Map([[BASE, base]]);
    const { core, reached } = await open(boxes);
    try {
      await core.handle("GET", "/health", [], new Uint8Array());
      expect(reached.at(-1)).toBe(base.port.url);
      // Another instance handed over; the base runs its forwarder, which
      // answers, so nothing ever fails for this instance.
      boxes.set(G1, g1);
      base.tags = { [LIVE_TAG]: G1, [GENERATION_TAG]: "1" };
      base.files.set(MOVED_FILE, Buffer.from(`${G1}\n`));
      base.port.forwarding = true;
      // The next check (after ENSURE_FRESH_MS, 10 s) sees the tag.
      await sleep(10_500);
      await core.handle("GET", "/health", [], new Uint8Array());
      expect(reached.at(-1)).toBe(g1.port.url);
    } finally {
      await core.close();
    }
  }, 30_000);

  it("never takes a forwarder's health for its own core's", async () => {
    // The base forwards (and its tags name the live Sandbox): a wake looks
    // the core up rather than settle for the forwarder.
    const base = await box();
    const g1 = await box();
    base.port.forwarding = true;
    base.tags = { [LIVE_TAG]: G1, [GENERATION_TAG]: "1" };
    base.files.set(MOVED_FILE, Buffer.from(`${G1}\n`));
    const boxes = new Map([
      [BASE, base],
      [G1, g1],
    ]);
    const { core, reached } = await open(boxes);
    try {
      await core.handle("GET", "/health", [], new Uint8Array());
      expect(reached.at(-1)).toBe(g1.port.url);
    } finally {
      await core.close();
    }
  }, 30_000);

  it("brings a source back once a frozen handover's fence goes stale, removing its successor first", async () => {
    // A handover fenced the base and stopped its core, created g1, and its
    // function was frozen: no commit, no abort. The fence is almost stale.
    const base = await box({
      "/data/trust.before-handover": `${TRUST}\n`,
      "/data/trust": "handed-over:1 frozen",
    });
    const g1 = await box();
    base.files.set(
      FENCE_FILE,
      Buffer.from(
        JSON.stringify({
          format: 1,
          attempt: "a",
          successor: G1,
          since: Date.now() - FENCE_STALE_MS + 3_000,
        }),
      ),
    );
    const boxes = new Map([
      [BASE, base],
      [G1, g1],
    ]);
    base.port.up = false;
    const t0 = performance.now();
    // Opening the store waits it out: the core isn't up until the fence is
    // settled.
    const { core, reached } = await open(boxes);
    try {
      // Back within the fence's staleness and one check (10 s), not minutes.
      expect(performance.now() - t0).toBeLessThan(25_000);
      await core.handle("GET", "/health", [], new Uint8Array());
      expect(reached.at(-1)).toBe(base.port.url);
      expect(base.files.has(FENCE_FILE)).toBe(false);
      expect(base.files.get("/data/trust")?.toString()).toBe(`${TRUST}\n`);
      // Its uncommitted successor's Sandbox is gone, so a late commit can't
      // revive it; its Drive is left for a later handover's sweep.
      expect(g1.status).toBe("stopped");
      expect(boxes.has(G1)).toBe(false);
      expect(deletedDrives).toEqual([]);
    } finally {
      await core.close();
    }
  }, 60_000);

  it("follows a frozen handover that commits while its stale fence is settled, deleting nothing", async () => {
    // The handover thaws and commits just as another instance stops its
    // successor: the successor is the live core, merely stopped.
    const base = await box({
      "/data/trust.before-handover": `${TRUST}\n`,
      "/data/trust": "handed-over:1 frozen",
    });
    const g1 = await box();
    base.files.set(
      FENCE_FILE,
      Buffer.from(
        JSON.stringify({
          format: 1,
          attempt: "a",
          successor: G1,
          since: Date.now() - FENCE_STALE_MS + 3_000,
        }),
      ),
    );
    g1.onStop = () => {
      base.tags = { [LIVE_TAG]: G1, [GENERATION_TAG]: "1" };
    };
    const boxes = new Map([
      [BASE, base],
      [G1, g1],
    ]);
    base.port.up = false;
    const { core, reached } = await open(boxes);
    try {
      await core.handle("GET", "/health", [], new Uint8Array());
      // It woke the successor again and serves from it; the source is moved.
      expect(reached.at(-1)).toBe(g1.port.url);
      expect(boxes.has(G1)).toBe(true);
      expect(deletedDrives).toEqual([]);
      expect(base.files.has(MOVED_FILE)).toBe(true);
      expect(base.files.has(FENCE_FILE)).toBe(false);
    } finally {
      await core.close();
    }
  }, 60_000);

  // A busy core whose session is older than the default (20 h), kept busy
  // through the keepalive's first ticks (every 30 s): how it triggers the
  // handover driver in its Sandbox (see vercel-handover-driver.ts).
  const triggers = (b: Box) =>
    b.touched.filter((t) => /jazz-trigger-handover|jazz-start-driver|jazz-claim-handover/.test(t));

  async function busyOldCore(rotate: { rotateAfterMs?: number }) {
    const base = await box();
    base.startedAt = new Date(Date.now() - 21 * 60 * 60_000);
    const boxes = new Map([[BASE, base]]);
    const { core } = await open(boxes, rotate);
    try {
      for (let i = 0; i < 7; i++) {
        await core.handle("GET", "/health", [], new Uint8Array());
        await sleep(5_000);
      }
      return base;
    } finally {
      await core.close();
    }
  }

  it("triggers a busy core's handover driver by default once its session is 20 hours old", async () => {
    // Older deployments follow it through the base's forwarder.
    expect(DEFAULT_ROTATE_AFTER_MS).toBe(20 * 60 * 60_000);
    const base = await busyOldCore({});
    // At the wake, then at most once per 30 s per instance (here the
    // keepalive's tick): it writes the driver and its config, and starts it,
    // since the fake reports neither.
    expect(triggers(base)).toEqual([
      "run jazz-trigger-handover",
      "run jazz-start-driver",
      "run jazz-trigger-handover",
      "run jazz-start-driver",
    ]);
    const config = JSON.parse(
      base.files.get(`/tmp/jazz-driver/config-${base.startedAt.getTime()}.json`)!.toString("utf8"),
    );
    expect(config).toMatchObject({
      format: 1,
      base: BASE,
      sourceName: BASE,
      session: base.startedAt.getTime(),
      region: "iad1",
    });
    // The base forwards once retired, so its driver can install that core.
    expect(Object.keys(config.forwarder)).toEqual(["installInactive", "installActive", "start"]);
    expect(base.files.get("/tmp/jazz-driver/driver-test.js")!.toString("utf8")).toBe(DRIVER.source);
  }, 60_000);

  it("triggers nothing with rotateAfterMs: 0", async () => {
    expect(triggers(await busyOldCore({ rotateAfterMs: 0 }))).toEqual([]);
  }, 60_000);

  it("never starts a second driver while one runs, nor one whose session is done", async () => {
    for (const [stdout, expected] of [
      ["files ok\ndriver running\n", ["run jazz-trigger-handover"]],
      [
        `files ok\ndriver idle\nstate ${JSON.stringify({ phase: "retired", detail: "" })}\n`,
        ["run jazz-trigger-handover"],
      ],
      [
        `files ok\ndriver idle\nstate ${JSON.stringify({ phase: "backoff", detail: "" })}\n`,
        ["run jazz-trigger-handover", "run jazz-start-driver"],
      ],
    ] as const) {
      const base = await box();
      base.trigger = stdout;
      base.startedAt = new Date(Date.now() - 21 * 60 * 60_000);
      const { core } = await open(new Map([[BASE, base]]), {});
      try {
        await sleep(11_000);
        await core.handle("GET", "/health", [], new Uint8Array());
        await sleep(1_000);
        expect(triggers(base)).toEqual(expected);
        // Files in place: nothing written.
        expect(base.touched.filter((t) => t === "write")).toEqual([]);
      } finally {
        await core.close();
      }
    }
  }, 60_000);

  it("stops triggering a session once it saw that session's driver finish", async () => {
    const base = await box();
    base.trigger = `files ok\ndriver idle\nstate ${JSON.stringify({ phase: "gave-up", detail: "" })}\n`;
    base.startedAt = new Date(Date.now() - 21 * 60 * 60_000);
    const { core } = await open(new Map([[BASE, base]]), {});
    try {
      await sleep(11_000);
      await core.handle("GET", "/health", [], new Uint8Array());
      // Past the next keepalive tick and the 30 s between triggers.
      await sleep(31_000);
      await core.handle("GET", "/health", [], new Uint8Array());
      await sleep(1_000);
      expect(triggers(base)).toEqual(["run jazz-trigger-handover"]);
    } finally {
      await core.close();
    }
  }, 60_000);

  it("triggers a due handover from a cold instance's first request, keeping the function alive only for the trigger", async () => {
    // As Vercel's runtime provides it to @vercel/functions' waitUntil.
    const kept: Promise<unknown>[] = [];
    const context = Symbol.for("@vercel/request-context");
    const global = globalThis as Record<symbol, unknown>;
    global[context] = {
      get: () => ({ waitUntil: (p: Promise<unknown>) => kept.push(p) }),
    };
    const base = await box();
    base.startedAt = new Date(Date.now() - 21 * 60 * 60_000);
    const { core } = await open(new Map([[BASE, base]]), {});
    try {
      // The first request's wake (a cold instance finds the core running)
      // triggers it at once, not a later check or the keepalive's tick
      // (30 s): a function that is frozen right after one request still
      // started the handover.
      await sleep(1_000);
      expect(triggers(base)).toEqual(["run jazz-trigger-handover", "run jazz-start-driver"]);
      expect(kept).toHaveLength(1);
      // The trigger settles on its own: nothing waits for the handover.
      await kept[0];
      // The function's token goes to the driver with the trigger.
      expect(base.env.at(0)?.JAZZ_DRIVER_TOKEN).toContain('"token":');
    } finally {
      delete global[context];
      await core.close();
    }
  }, 30_000);

  it("triggers a handover that comes due later from the keepalive, without any request", async () => {
    const base = await box();
    // Not due at the wake; due by the keepalive's first tick (30 s).
    base.startedAt = new Date(Date.now() - DEFAULT_ROTATE_AFTER_MS + 5_000);
    const { core } = await open(new Map([[BASE, base]]), {});
    try {
      await sleep(31_000);
      expect(triggers(base)).toEqual(["run jazz-trigger-handover", "run jazz-start-driver"]);
    } finally {
      await core.close();
    }
  }, 60_000);

  it("says when a core hands over in the unit that reads best", () => {
    expect(formatDuration(DEFAULT_ROTATE_AFTER_MS)).toBe("20 h");
    expect(formatDuration(90_000)).toBe("1.5 min");
    expect(formatDuration(30_000)).toBe("30 s");
    expect(formatDuration(1)).toBe("1 ms");
  });
});
