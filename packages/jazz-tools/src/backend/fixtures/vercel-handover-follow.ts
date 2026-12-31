// A fake Vercel SDK and store for the tests of how a deployment's function
// instances follow and trigger handovers. They wait out real intervals, so
// they are split over several files, which Vitest runs in parallel.
import { createServer, type Server } from "node:http";
import { type AddressInfo } from "node:net";
import { afterEach } from "vitest";
import { FENCE_FILE, MOVED_FILE } from "../vercel-handover.js";
import { openVercelCore, type SandboxHandle, type SandboxSdk } from "../vercel-store.js";

export const BASE = "jazz-prj-test-production";
export const G1 = `${BASE}-g1`;
export const TRUST = "https://oidc.example aud owner:x:project:y:environment:production";

const servers: Server[] = [];
/** Registered by each test file that opens a store here. */
export function closeServersAfterEach() {
  afterEach(async () => {
    for (const server of servers.splice(0)) await new Promise((r) => server.close(r));
  });
}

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

export interface Box {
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
export const deletedDrives: string[] = [];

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

export async function box(files: Record<string, string> = {}): Promise<Box> {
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

export async function open(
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

export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
export const DRIVER = { source: "// the handover driver", id: "driver-test.js" };

// A busy core whose session is older than the default (20 h), kept busy
// through the keepalive's first ticks (every 30 s): how it triggers the
// handover driver in its Sandbox (see vercel-handover-driver.ts).
export const triggers = (b: Box) =>
  b.touched.filter((t) => /jazz-trigger-handover|jazz-start-driver|jazz-claim-handover/.test(t));

export async function busyOldCore(rotate: { rotateAfterMs?: number }) {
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
