// The handover driver's program, as it runs in the source Sandbox: the state
// machine of vercel-handover-driver.ts on the real Sandbox API and the
// source's own files and processes. scripts/bundle-handover-driver.mjs
// bundles this file with `@vercel/sandbox` (the version pinned there) into
// one script for the Sandbox's Node; a function writes it into the source
// when it triggers the driver. Nothing here runs in a function.
//
// Run as: node <script> drive <config.json>   (see `driverStartScript`)
//         node <script> check                (prints what it was built with)

import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import * as fs from "node:fs";
import * as path from "node:path";
import { Drive, Sandbox } from "@vercel/sandbox";
import {
  DRIVER_FORMAT,
  freshestToken,
  parseDriverToken,
  runDriver,
  type DriverConfig,
  type DriverState,
  type DriverToken,
} from "./vercel-handover-driver.js";
import {
  KEEP_AWAKE_MIN_LEFT_MS,
  KEEP_AWAKE_STEP_MS,
  FENCE_FILE,
  clearStaleFence,
  describeError,
  driveName,
  handOver,
  liveName,
  type HandoverSandbox,
  type HandoverSdk,
} from "./vercel-handover.js";

/** Set by the bundler: the `@vercel/sandbox` version bundled. */
declare const JAZZ_DRIVER_SDK_VERSION: string;

/** A Sandbox API call that takes longer than this fails (the attempt then aborts). */
const API_TIMEOUT_MS = 60_000;
/** Creating a Sandbox may take longer. */
const CREATE_TIMEOUT_MS = 3 * 60_000;
/** The core's port (`VERCEL_CORE_PORT` in vercel-store.ts). */
const FORWARDING_HEADER = "x-jazz-forwarding";
const AGENT_FILE = "/tmp/jazz-handover-agent.js";

const timed = <T>(what: string, work: Promise<T>, ms = API_TIMEOUT_MS): Promise<T> => {
  let timer: ReturnType<typeof setTimeout> | undefined;
  return Promise.race([
    work,
    new Promise<never>((_, reject) => {
      timer = setTimeout(
        () => reject(new Error(`the Sandbox API call to ${what} took over ${ms} ms`)),
        ms,
      );
    }),
  ]).finally(() => clearTimeout(timer));
};

const isNotFound = (error: unknown) =>
  (error as { response?: { status?: unknown } })?.response?.status === 404;

type SdkSandbox = Awaited<ReturnType<typeof Sandbox.get>>;

/** Credentials for one API call: the freshest token with time left. */
type Creds = () => { token: string; teamId?: string; projectId?: string };

/**
 * A Sandbox reached through the API with the freshest token: its handle is
 * fetched again whenever a fresher token came, so a handover outlives any
 * one token.
 */
async function apiSandbox(
  creds: Creds,
  name: string,
  first?: SdkSandbox,
): Promise<HandoverSandbox> {
  let tokenOf = creds().token;
  let handle =
    first ?? (await timed(`get ${name}`, Sandbox.get({ name, resume: false, ...creds() })));
  const fresh = async () => {
    const c = creds();
    if (c.token !== tokenOf) {
      handle = await timed(`get ${name}`, Sandbox.get({ name, resume: false, ...c }));
      tokenOf = c.token;
    }
    return handle;
  };
  return {
    get status() {
      return handle.status;
    },
    get region() {
      return (handle as unknown as { region: string }).region;
    },
    get tags() {
      return (handle as unknown as { tags?: Record<string, string> }).tags;
    },
    domain: (port) => handle.domain(port),
    currentSession() {
      const session = handle.currentSession();
      if (!session.startedAt) throw new Error(`Sandbox ${name}'s session hasn't started`);
      return {
        startedAt: session.startedAt,
        timeout: session.timeout,
        extendTimeout: async (ms: number) => {
          const h = await fresh();
          await timed(`extend ${name}'s session`, h.currentSession().extendTimeout(ms));
        },
      };
    },
    runCommand: async (params) => {
      const h = await fresh();
      // A detached command resolves once it started; any other once it finished.
      const done = params.detached
        ? await timed(`start a command in ${name}`, h.runCommand({ ...params, detached: true }))
        : await h.runCommand({ ...params, detached: false } as Parameters<
            SdkSandbox["runCommand"]
          >[0]);
      return done as Awaited<ReturnType<HandoverSandbox["runCommand"]>>;
    },
    writeFiles: async (files) => {
      const h = await fresh();
      await timed(`write files in ${name}`, h.writeFiles(files));
    },
    readFileToBuffer: async (file) => {
      const h = await fresh();
      return await timed(`read ${file.path} in ${name}`, h.readFileToBuffer(file));
    },
    stop: async () => {
      const h = await fresh();
      await timed(`stop ${name}`, h.stop());
    },
    update: async (params, opts) => {
      const h = await fresh();
      await timed(
        `update ${name}`,
        (h as unknown as Required<HandoverSandbox>).update(params, opts),
      );
    },
    delete: async () => {
      const h = await fresh();
      await timed(`delete ${name}`, (h as unknown as Required<HandoverSandbox>).delete());
    },
  };
}

/** Runs a command in this Sandbox, as `runCommand` would (not detached). */
function runLocal(params: { cmd: string; args: string[]; env?: Record<string, string> }) {
  return new Promise<{ exitCode: number | null; stdout(): Promise<string> }>((resolve, reject) => {
    const child = spawn(params.cmd, params.args, {
      env: { ...process.env, ...params.env },
      stdio: ["ignore", "pipe", "inherit"],
    });
    const out: Buffer[] = [];
    child.stdout.on("data", (chunk: Buffer) => out.push(chunk));
    child.on("error", reject);
    child.on("close", (code) => {
      const text = Buffer.concat(out).toString("utf8");
      resolve({ exitCode: code, stdout: async () => text });
    });
  });
}

/**
 * The source, from inside: its files and short commands are local; its
 * session, tags, detached commands (which must outlive the driver), stop
 * and delete go through the API.
 */
function localSource(api: HandoverSandbox): HandoverSandbox {
  return {
    get status() {
      return api.status;
    },
    get region() {
      return api.region;
    },
    get tags() {
      return api.tags;
    },
    domain: (port) => api.domain(port),
    currentSession: () => api.currentSession(),
    runCommand: (params) => (params.detached ? api.runCommand(params) : runLocal(params)),
    writeFiles: async (files) => {
      for (const file of files) {
        fs.mkdirSync(path.dirname(file.path), { recursive: true });
        const temp = `${file.path}.jazz-driver-${process.pid}`;
        fs.writeFileSync(temp, file.content);
        fs.renameSync(temp, file.path);
      }
    },
    readFileToBuffer: async (file) => {
      try {
        return fs.readFileSync(file.path);
      } catch (error) {
        if ((error as { code?: string }).code === "ENOENT") return null;
        throw error;
      }
    },
    stop: () => api.stop(),
    update: (params, opts) => api.update!(params, opts),
    delete: () => api.delete!(),
  };
}

async function healthy(base: string, timeoutMs: number): Promise<boolean> {
  const deadline = Date.now() + timeoutMs;
  let pause = 50;
  while (Date.now() < deadline) {
    try {
      const response = await fetch(`${base}/health`, {
        signal: AbortSignal.timeout(2000),
      });
      if (response.ok && !response.headers.has(FORWARDING_HEADER)) return true;
    } catch {
      // not yet
    }
    await new Promise((r) => setTimeout(r, pause));
    pause = Math.min(pause * 2, 500);
  }
  return false;
}

export async function main(argv: string[]): Promise<number> {
  const [role, configPath] = argv;
  if (role === "check") {
    console.log(
      JSON.stringify({
        driverFormat: DRIVER_FORMAT,
        sandboxSdk: JAZZ_DRIVER_SDK_VERSION,
        sdkLoaded: typeof Sandbox.get === "function" && typeof Drive.getOrCreate === "function",
        node: process.version,
      }),
    );
    return 0;
  }
  if (role !== "drive" || !configPath) {
    console.error("usage: <driver> drive <config.json> | check");
    return 2;
  }
  const config = JSON.parse(fs.readFileSync(configPath, "utf8")) as DriverConfig;
  const dir = path.dirname(configPath);
  const stateFile = path.join(dir, `state-${config.session}.json`);
  const tokensDir = path.join(dir, "tokens");
  const claimPath = `/tmp/jazz-handover-claim-${config.session}`;
  const log = (line: string) =>
    console.log(
      `${new Date().toISOString()} jazz handover-driver core ${config.base} (${config.sourceName}): ${line}`,
    );

  const token = (): DriverToken | undefined => {
    const now = Date.now();
    const tokens: DriverToken[] = [];
    let names: string[] = [];
    try {
      names = fs.readdirSync(tokensDir).filter((n) => n.endsWith(".json"));
    } catch {
      return undefined;
    }
    for (const name of names) {
      const file = path.join(tokensDir, name);
      const parsed = (() => {
        try {
          return parseDriverToken(fs.readFileSync(file, "utf8"));
        } catch {
          return undefined;
        }
      })();
      if (!parsed || parsed.expiresAt <= now) {
        fs.rmSync(file, { force: true });
        continue;
      }
      tokens.push(parsed);
    }
    return freshestToken(tokens, now);
  };
  const creds: Creds = () => {
    const t = token();
    if (!t) throw new Error("no Vercel API token is left (only backend requests bring one)");
    return {
      token: t.token,
      ...(t.teamId && { teamId: t.teamId }),
      ...(t.projectId && { projectId: t.projectId }),
    };
  };

  const sdk: HandoverSdk = {
    Sandbox: {
      get: async (params) => apiSandbox(creds, params.name as string),
      create: async (params) => {
        const created = await timed(
          `create ${String(params.name)}`,
          Sandbox.create({ ...(params as object), ...creds() } as Parameters<
            typeof Sandbox.create
          >[0]),
          CREATE_TIMEOUT_MS,
        );
        return apiSandbox(creds, params.name as string, created as SdkSandbox);
      },
    },
    Drive: {
      get: (params) =>
        timed(
          `get Drive ${String(params.name)}`,
          Drive.get({ ...(params as object), ...creds() } as never),
        ),
      getOrCreate: (params) =>
        timed(
          `create Drive ${String(params.name)}`,
          Drive.getOrCreate({ ...(params as object), ...creds() } as never),
        ),
    },
  };

  let sourceHandle: HandoverSandbox | undefined;
  const source = async () => {
    if (!sourceHandle) {
      const api = await apiSandbox(creds, config.sourceName);
      const session = api.currentSession().startedAt.getTime();
      // The config is about one session; another session's driver (this
      // Sandbox restarted, its /tmp kept) has nothing to hand over.
      if (session !== config.session) {
        throw new Error(
          `${config.sourceName}'s session started at ${new Date(session).toISOString()}, not at the configured ${new Date(config.session).toISOString()}`,
        );
      }
      sourceHandle = localSource(api);
    }
    return sourceHandle;
  };

  const startServer = async (sbx: HandoverSandbox) => {
    const file = `/tmp/jazz-start-${randomUUID()}.sh`;
    const script = Buffer.from(config.startScript);
    await sbx.writeFiles([
      { path: file, content: script },
      { path: "/data/start.sh", content: script },
    ]);
    await sbx.runCommand({
      cmd: "bash",
      args: ["-lc", `exec bash ${file} >>/data/server.log 2>&1`],
      ...(config.startEnv && { env: config.startEnv }),
      detached: true,
    });
  };

  const live = async () => {
    const base = await timed(
      `get ${config.base}`,
      Sandbox.get({ name: config.base, resume: false, ...creds() }),
    );
    return liveName(config.base, (base as unknown as { tags?: Record<string, string> }).tags);
  };

  const removeSandbox = (how: "stop" | "delete") => async (name: string) => {
    const sbx = await timed(`get ${name}`, Sandbox.get({ name, resume: false, ...creds() })).catch(
      (error: unknown) => {
        if (isNotFound(error)) return null;
        throw error;
      },
    );
    if (!sbx) return;
    if (how === "stop") await timed(`stop ${name}`, sbx.stop());
    else await timed(`delete ${name}`, (sbx as unknown as Required<HandoverSandbox>).delete());
  };

  const state = await runDriver({
    config,
    now: Date.now,
    sleep: (ms) => new Promise((r) => setTimeout(r, ms)),
    log,
    readState: () => {
      try {
        return JSON.parse(fs.readFileSync(stateFile, "utf8")) as DriverState;
      } catch {
        return undefined;
      }
    },
    writeState: (s) => {
      const temp = `${stateFile}.${process.pid}`;
      fs.writeFileSync(temp, JSON.stringify(s));
      fs.renameSync(temp, stateFile);
    },
    token,
    claim: () => {
      for (;;) {
        try {
          const stat = fs.lstatSync(claimPath);
          // A directory is only ever this driver's (one per session, by its
          // lock); a file is an earlier version's function's claim.
          return stat.isDirectory() ? "ours" : "held";
        } catch (error) {
          if ((error as { code?: string }).code !== "ENOENT") throw error;
        }
        try {
          fs.mkdirSync(claimPath);
          // Not empty, so `find -delete` of an earlier version can't remove it either.
          fs.writeFileSync(path.join(claimPath, "driver"), `${process.pid}\n`);
          return "ours";
        } catch (error) {
          if ((error as { code?: string }).code !== "EEXIST") throw error;
        }
      }
    },
    live,
    handOver: async (params) =>
      handOver({
        sdk,
        creds: {},
        base: config.base,
        source: await source(),
        sourceName: config.sourceName,
        region: config.region,
        vcpus: config.vcpus,
        idleMs: config.idleMs,
        driveName,
        maxDriveBytes: config.maxDriveBytes,
        startServer,
        ...(config.forwarder && {
          installForwarder: async (sbx, activate) => {
            const done = await sbx.runCommand({
              cmd: "bash",
              args: [
                "-c",
                activate ? config.forwarder!.installActive : config.forwarder!.installInactive,
                "jazz-install-forwarder",
              ],
            });
            if (!done || done.exitCode !== 0) {
              throw new Error(
                `the install script exited with ${done?.exitCode ?? "no status"}: ${(await done?.stdout())?.slice(0, 300) ?? ""}`,
              );
            }
          },
          startForwarder: async (sbx) => {
            await sbx.runCommand({
              cmd: "bash",
              args: ["-c", config.forwarder!.start, "jazz-start-forwarder"],
              detached: true,
            });
          },
        }),
        healthy,
        insideSource: true,
        ...params,
      }),
    settle: async () =>
      clearStaleFence(await source(), config.sourceName, config.base, live, Date.now(), {
        stop: removeSandbox("stop"),
        deleteSandbox: removeSandbox("delete"),
      }),
    startCore: async () => startServer(await source()),
    fenced: async () => fs.existsSync(FENCE_FILE),
    stopAgent: async () => {
      await runLocal({
        cmd: "bash",
        args: [
          "-c",
          `pkill -f ${AGENT_FILE} 2>/dev/null; rm -f /tmp/jazz-handover-*.finalize; exit 0`,
        ],
      });
    },
    keepSourceAwake: async () => {
      try {
        const session = (await source()).currentSession();
        const left = session.startedAt.getTime() + session.timeout - Date.now();
        if (left < KEEP_AWAKE_MIN_LEFT_MS) await session.extendTimeout(KEEP_AWAKE_STEP_MS);
      } catch (error) {
        log(`keeping the source's session alive failed: ${describeError(error)}`);
      }
    },
    retireSource: async () => {
      const sbx = await source();
      if (config.sourceName !== config.base) await sbx.delete!();
      else await sbx.stop();
    },
  });
  log(`done: ${state.phase}${state.detail ? ` (${state.detail})` : ""}`);
  return 0;
}

// Run as the bundled script; importing it (tests) runs nothing.
if (typeof JAZZ_DRIVER_SDK_VERSION === "string") {
  main(process.argv.slice(2)).then(
    (code) => process.exit(code),
    (error: unknown) => {
      console.error(
        `${new Date().toISOString()} jazz handover-driver: crashed (a trigger starts it again, and it resumes from its state): ${describeError(error)}\n${(error as Error)?.stack ?? ""}`,
      );
      process.exit(1);
    },
  );
}
