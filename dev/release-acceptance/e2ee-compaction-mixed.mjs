#!/usr/bin/env node
/**
 * Cross-release smoke for E2EE delivery compaction: a released jazz-tools
 * (2.0.0-beta.9 by default, installed from npm) shares an encrypted space
 * with the candidate's client and backend after the app moves to system
 * policies 2.
 *
 *   node dev/release-acceptance/e2ee-compaction-mixed.mjs
 *     [--old <version>]        released jazz-tools to install (2.0.0-beta.9)
 *     [--old-project <dir>]    reuse a project that installs it
 *     [--new-project <dir>]    a project that installs the candidate's
 *                              packages (default: this checkout's
 *                              packages/jazz-tools, built with
 *                              `pnpm --filter jazz-tools build:runtime`)
 *     [--work <dir>]           where to put the stores and projects
 *     [--direction <which>]    `candidate-server`, `released-server` or
 *                              `both` (the default)
 *
 * Each run writes its app into fresh directories inside the projects (so
 * the app resolves each project's jazz-tools), removed when the run ends,
 * and its stores into a fresh directory inside the work directory: a run in
 * a reused project or work directory starts from scratch.
 *
 * Steps, each printed PASS or FAIL (the first FAIL stops the run, exit 1):
 *  1. The released CLI writes the app (`migrations create`, `generate`): its
 *     files are what an app made with that release has, on system policies 1.
 *  2. The candidate's `migrations create` moves the unchanged app to system
 *     policies 2, writing `migrations/system-policies.ts`; `generate` writes
 *     it, and `generate --check` is clean.
 *  3. The released CLI refuses the moved app at every command that reads its
 *     files, and writes nothing: it never moves the app back to system
 *     policies 1. `generate`, `generate --check` and `migrations create` name
 *     `migrations/system-policies.ts`; `schema compile`, which reads only
 *     `jazz.app.json`, names its `systemPolicies`.
 *
 * The candidate's backend, with released and candidate clients:
 *  4. The candidate's backend serves the first files. Alice (released) makes
 *     a room, writes, and adds Bob (candidate, first files); Bob reads, and his
 *     `compact` is refused on system policies 1.
 *  5. The backend restarts on the same store with the moved files. Bob, now
 *     on them, rotates the room: the old version's deliveries are deleted.
 *     Alice reads what Bob wrote under the new key and writes; Bob reads it.
 *  6. A new device of Alice's account (released, no local state) reads every
 *     message, though the deliveries it was first given are gone.
 *  7. Alice rotates (the released client compacts nothing); Bob reads her
 *     next message and compacts what she left.
 *  8. Bob adds Carol (released, new account): she reads the whole room.
 *  9. Bob adds Dave and Erin (released, new accounts), whose devices keep
 *     their state as an app's do. Erin goes offline; Bob rotates, the old
 *     version's deliveries are deleted, and the backend purges them (it
 *     runs with `JAZZ_PURGE_HORIZON_MS=0`). Dave restarts on his stored
 *     state and reads on.
 * 10. Erin comes back online on her stored state after the purge: she reads
 *     every message, and writes what Alice reads.
 *
 * The released backend, with released and candidate clients (the server
 * not upgraded yet):
 * 11. It refuses to start on the moved files, naming `systemPolicies`, so
 *     the app stays on system policies 1.
 * 12. On the first files, Alice (released) and Bob (candidate) share a room
 *     both ways. Bob's `compact` is refused and his rotation deletes
 *     nothing; a new device of Alice's account reads every message; Alice
 *     rotates; Carol (candidate, new account) joins and reads the whole room.
 */
import { spawnSync, fork } from "node:child_process";
import {
  cpSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { isDeepStrictEqual } from "node:util";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const repo = resolve(here, "../..");

const args = process.argv.slice(2);
const option = (name, fallback) => {
  const at = args.indexOf(name);
  return at >= 0 ? args[at + 1] : fallback;
};
const oldVersion = option("--old", "2.0.0-beta.9");
const direction = option("--direction", "both");
if (!["both", "candidate-server", "released-server"].includes(direction))
  throw new Error(
    `--direction must be both, candidate-server or released-server, not ${direction}`,
  );
const work = resolve(option("--work", mkdtempSync(join(tmpdir(), "jazz-e2ee-compaction-mixed-"))));
mkdirSync(work, { recursive: true });
console.log(`work directory: ${work}`);

// This run's stores and device data, apart from an earlier run's in a reused
// `--work`.
const runDir = mkdtempSync(join(work, "run-"));

const children = new Set();
/** This run's app directories inside the projects, removed when it ends. */
const appDirs = [];
process.on("exit", () => {
  for (const child of children) child.kill("SIGKILL");
  for (const dir of appDirs) rmSync(dir, { recursive: true, force: true });
});
/**
 * A fresh directory inside `project` for this run's copy of the app, so a
 * second run in the same project doesn't find the first one's files.
 */
function appDir(project, name) {
  const dir = mkdtempSync(join(project, `e2ee-compaction-${name}-`));
  appDirs.push(dir);
  return dir;
}

function run(command, argv, cwd) {
  const result = spawnSync(command, argv, { cwd, encoding: "utf8" });
  if (result.status !== 0)
    throw new Error(
      `${command} ${argv.join(" ")} failed (${result.status}):\n${result.stdout}\n${result.stderr}`,
    );
  return result.stdout + result.stderr;
}

function writeJson(path, value) {
  writeFileSync(path, `${JSON.stringify(value, null, 2)}\n`);
}

/** A project directory whose `jazz-tools` is the released version. */
function oldProject() {
  const given = option("--old-project");
  if (given) return resolve(given);
  const dir = join(work, "old");
  mkdirSync(dir, { recursive: true });
  writeJson(join(dir, "package.json"), { private: true, type: "module" });
  run(
    "npm",
    // `ws` is the backend's peer dependency for its sync sockets.
    ["install", "--no-audit", "--no-fund", "--loglevel=error", `jazz-tools@${oldVersion}`, "ws@8"],
    dir,
  );
  return dir;
}

/** A project directory whose `jazz-tools` is the candidate. */
function newProject() {
  const given = option("--new-project");
  if (given) return resolve(given);
  const tools = join(repo, "packages", "jazz-tools");
  if (!existsSync(join(tools, "dist", "backend", "index.js")))
    throw new Error(
      "packages/jazz-tools is not built: run `pnpm --filter jazz-tools build:runtime`",
    );
  const dir = join(work, "new");
  mkdirSync(join(dir, "node_modules"), { recursive: true });
  writeJson(join(dir, "package.json"), { private: true, type: "module" });
  if (!existsSync(join(dir, "node_modules", "jazz-tools")))
    symlinkSync(tools, join(dir, "node_modules", "jazz-tools"), "dir");
  return dir;
}

const installed = (project) =>
  JSON.parse(readFileSync(join(project, "node_modules", "jazz-tools", "package.json"), "utf8"))
    .version;
const cli = (project, argv, cwd) =>
  run(
    process.execPath,
    [join(project, "node_modules", "jazz-tools", "bin", "jazz-tools.js"), ...argv],
    cwd,
  );

/**
 * Fork `script` from inside `project`, so its imports load that project's
 * jazz-tools, with `env` added to this process's environment.
 */
async function child(project, script, name, env = {}) {
  const copy = join(project, script);
  cpSync(join(here, script), copy);
  const proc = fork(copy, [], {
    cwd: project,
    env: { ...process.env, ...env },
    stdio: ["ignore", "inherit", "inherit", "ipc"],
  });
  children.add(proc);
  const pending = new Map();
  let next = 0;
  proc.on("message", (message) => {
    const waiting = pending.get(message.id);
    if (!waiting) return;
    pending.delete(message.id);
    if (message.ok) waiting.resolve(message.value);
    else waiting.reject(new Error(`${name}: ${message.error}`));
  });
  proc.on("exit", (code) => {
    children.delete(proc);
    for (const { reject } of pending.values()) reject(new Error(`${name} exited (${code})`));
  });
  await new Promise((ready, failed) => {
    proc.once("message", ready);
    proc.once("exit", (code) => failed(new Error(`${name} exited before it was ready (${code})`)));
  });
  return {
    call(command, args, timeoutMs = 90_000) {
      const id = next++;
      return new Promise((resolve, reject) => {
        const timer = setTimeout(
          () => reject(new Error(`${name} ${command}: no answer in ${timeoutMs} ms`)),
          timeoutMs,
        );
        pending.set(id, {
          resolve: (value) => (clearTimeout(timer), resolve(value)),
          reject: (error) => (clearTimeout(timer), reject(error)),
        });
        proc.send({ id, command, args });
      });
    },
  };
}

async function step(name, body) {
  try {
    const value = await body();
    console.log(`PASS ${name}`);
    return value;
  } catch (error) {
    console.log(`FAIL ${name}\n${error?.stack ?? error}`);
    process.exit(1);
  }
}

function check(condition, message) {
  if (!condition) throw new Error(message);
}

/** Polls the backend until the room's deliveries, per key version, are `expected` counts. */
async function deliveries(server, room, expected, what) {
  const deadline = Date.now() + 30_000;
  let counts;
  for (;;) {
    counts = await server.call("deliveries", { room });
    if (isDeepStrictEqual(Object.values(counts).sort(), [...expected].sort())) return counts;
    if (Date.now() > deadline)
      throw new Error(
        `${what}: deliveries per version ${JSON.stringify(counts)}, expected counts ${JSON.stringify(expected)}`,
      );
    await new Promise((resolve) => setTimeout(resolve, 200));
  }
}

const SCHEMA = `import { schema as s } from "jazz-tools";

export const schema = s.defineSchema({
  rooms: s.table({ name: s.string() }, {}, { space: "id" }),
  messages: s.table(
    { roomId: s.uuid(), text: s.string().encrypted() },
    { room: s.rel("rooms", "roomId") },
    { space: "room" },
  ),
});

const { definePermissions, isMember, session } = schema;
export const permissions = definePermissions({
  rooms: {
    read: (room) => isMember("rooms", room.id),
    insert: { "$createdBy.account": session.user },
    update: (room) => isMember("rooms", room.id),
  },
  messages: {
    read: (message) => isMember("rooms", message.roomId),
    insert: (message) => isMember("rooms", message.roomId),
  },
});
`;

const old = await step(`install jazz-tools ${oldVersion}`, () => {
  const dir = oldProject();
  check(installed(dir) === oldVersion, `installed ${installed(dir)}, not ${oldVersion}`);
  return dir;
});
const candidate = await step("find the candidate's jazz-tools", () => newProject());
console.log(`old ${installed(old)}, new ${installed(candidate)} (${candidate})`);

const first = await step(`the ${oldVersion} CLI writes the app on system policies 1`, () => {
  const dir = appDir(old, "app");
  writeJson(join(dir, "package.json"), { private: true, type: "module" });
  writeFileSync(join(dir, "schema.ts"), SCHEMA);
  cli(old, ["migrations", "create", "--name", "init"], dir);
  cli(old, ["generate"], dir);
  const app = JSON.parse(readFileSync(join(dir, "jazz.app.json"), "utf8"));
  check(app.encryption?.systemPolicies === undefined, "the released app records system policies");
  return {
    dir,
    appFile: join(dir, "jazz.app.json"),
    permissionsFile: join(dir, "jazz.permissions.json"),
    app,
  };
});

const moved = await step(
  "the candidate's migrations create moves the unchanged app to system policies 2",
  () => {
    const dir = appDir(candidate, "app");
    cpSync(first.dir, dir, { recursive: true });
    const printed = cli(candidate, ["migrations", "create", "--name", "newest-policies"], dir);
    check(/system policies version 2/.test(printed), `no note that the app moved:\n${printed}`);
    cli(candidate, ["generate"], dir);
    cli(candidate, ["generate", "--check"], dir);
    const app = JSON.parse(readFileSync(join(dir, "jazz.app.json"), "utf8"));
    check(
      app.encryption?.systemPolicies === 2,
      `systemPolicies is ${app.encryption?.systemPolicies}`,
    );
    check(isDeepStrictEqual(app.tables, first.app.tables), "the move changed the app's tables");
    check(
      existsSync(join(dir, "migrations", "system-policies.ts")),
      "no migrations/system-policies.ts",
    );
    return {
      dir,
      appFile: join(dir, "jazz.app.json"),
      permissionsFile: join(dir, "jazz.permissions.json"),
    };
  },
);

await step(`the ${oldVersion} CLI refuses the moved app and never writes it back`, () => {
  const dir = appDir(old, "moved-app");
  cpSync(moved.dir, dir, { recursive: true });
  const tree = () => spawnSync("ls", ["-laR", "--time-style=full-iso"], { cwd: dir }).stdout;
  const before = { app: readFileSync(join(dir, "jazz.app.json"), "utf8"), tree: tree() };
  const marker = "migrations/system-policies.ts";
  for (const [argv, names] of [
    [["generate"], marker],
    [["generate", "--check"], marker],
    [["migrations", "create", "--name", "back"], marker],
    [["schema", "compile"], "jazz.app.json: encryption: unknown key `systemPolicies`"],
  ]) {
    const command = argv.join(" ");
    let refused;
    try {
      cli(old, argv, dir);
    } catch (error) {
      refused = String(error.message);
    }
    check(refused !== undefined, `${command} ran on the moved app`);
    const line = refused.split("\n").find((text) => text.includes(names));
    check(line !== undefined, `${command} didn't say ${names}:\n${refused}`);
    console.log(`  ${command} said: ${line.trim()}`);
    const after = { app: readFileSync(join(dir, "jazz.app.json"), "utf8"), tree: tree() };
    check(isDeepStrictEqual(after, before), `${command} wrote to the app`);
  }
  const app = JSON.parse(before.app);
  check(
    app.encryption?.systemPolicies === 2,
    `systemPolicies is ${app.encryption?.systemPolicies}`,
  );
});

/** A device in its own process, signed in to `host`'s app. */
async function openDevice(host, project, name, files, key) {
  const device = await child(project, "e2ee-compaction-client.mjs", name);
  const opened = await device.call("open", { ...host, ...files, key });
  return { ...device, ...opened };
}

/**
 * Polls the store directory at `path`, which its backend has open, until it
 * has purged deleted key deliveries. A busy store is asked again.
 */
async function purged(path, what) {
  const deadline = Date.now() + 30_000;
  let last;
  for (;;) {
    try {
      // The backend's store is a directory; its SQLite file is inside.
      const db = new DatabaseSync(join(path, "jazz.sqlite"));
      try {
        db.exec("PRAGMA query_only = 1; PRAGMA busy_timeout = 1000");
        const table = db
          .prepare("SELECT name FROM sqlite_master WHERE name = '_jazz_purged_v1'")
          .get();
        const row = table && db.prepare("SELECT max(purged) AS purged FROM _jazz_purged_v1").get();
        if (row?.purged > 0) return;
        last = "nothing purged yet";
      } finally {
        db.close();
      }
    } catch (error) {
      last = String(error?.message ?? error);
    }
    if (Date.now() > deadline) throw new Error(`${what}: the backend purged nothing (${last})`);
    await new Promise((resolve) => setTimeout(resolve, 200));
  }
}

/** The candidate's backend, moved to system policies 2 on the way. */
async function candidateServer() {
  const store = join(runDir, "core.sqlite");
  // Deleted deliveries are purged at once, so a device that was offline
  // across a compaction comes back after its deliveries' purge.
  const server = await child(candidate, "e2ee-compaction-server.mjs", "backend", {
    JAZZ_PURGE_HORIZON_MS: "0",
  });
  let host = await step("the candidate's backend serves the released app files", () =>
    server.call("start", { appFile: first.appFile, permissionsFile: first.permissionsFile, store }),
  );
  const open = (project, name, files, key) => openDevice(host, project, name, files, key);

  const alice = await step(`Alice (${oldVersion}) opens a device`, () => open(old, "alice", first));
  let bob = await step("Bob (candidate, the released app files) opens a device", () =>
    open(candidate, "bob", first),
  );
  const room = await step("Alice makes a room, writes and adds Bob; Bob reads", async () => {
    const id = await alice.call("createRoom", { name: "band" });
    await alice.call("write", { room: id, text: "m1 alice v1" });
    await alice.call("addMember", { room: id, account: bob.account });
    await bob.call("read", { room: id, expect: ["m1 alice v1"] });
    // Alice holds the room's first key through its root: Bob has its one delivery.
    await deliveries(server, id, [1], "after Bob joined");
    return id;
  });
  await step("on system policies 1, Bob's compact is refused and deletes nothing", async () => {
    const { error } = await bob.call("compact", { room });
    check(/systemPolicies/.test(error ?? ""), `compact was not refused: ${error}`);
    await deliveries(server, room, [1], "after the refused compact");
  });

  await step("the backend restarts on the same store with the moved app files", async () => {
    await server.call("stop");
    host = await server.call("start", {
      appFile: moved.appFile,
      permissionsFile: moved.permissionsFile,
      store,
      port: host.port,
    });
  });
  const bobKey = bob.key;
  await bob.call("close");
  bob = await step("Bob opens a device on the moved app files", () =>
    open(candidate, "bob2", moved, bobKey),
  );
  await step(
    "Bob rotates: the old version's deliveries are deleted, and Alice and Bob read on",
    async () => {
      await bob.call("read", { room, expect: ["m1 alice v1"] });
      await bob.call("rotate", { room });
      await bob.call("write", { room, text: "m2 bob v2" });
      // Bob holds the new key through the rotation he wrote, Alice through her
      // delivery; his delivery of the first key is gone.
      await deliveries(server, room, [1], "after Bob's rotation and compaction");
      await alice.call("read", { room, expect: ["m1 alice v1", "m2 bob v2"] });
      await alice.call("write", { room, text: "m3 alice v2" });
      await bob.call("read", { room, expect: ["m1 alice v1", "m2 bob v2", "m3 alice v2"] });
    },
  );
  await step(
    `a new device of Alice's account (${oldVersion}, no local state) reads every message`,
    async () => {
      const fresh = await open(old, "alice-fresh", first, alice.key);
      await fresh.call("read", { room, expect: ["m1 alice v1", "m2 bob v2", "m3 alice v2"] });
      await fresh.call("close");
    },
  );
  await step(
    `Alice (${oldVersion}) rotates and compacts nothing; Bob reads on and compacts`,
    async () => {
      await alice.call("rotate", { room });
      await alice.call("write", { room, text: "m4 alice v3" });
      await bob.call("read", {
        room,
        expect: ["m1 alice v1", "m2 bob v2", "m3 alice v2", "m4 alice v3"],
      });
      await deliveries(server, room, [1, 1], "after Alice's rotation");
      const { result, error } = await bob.call("compact", { room });
      check(
        result && result.deleted === 1 && result.complete,
        `Bob's compact: ${JSON.stringify(result ?? error)}`,
      );
      await deliveries(server, room, [1], "after Bob's compact");
      await bob.call("write", { room, text: "m5 bob v3" });
      await alice.call("read", { room, expect: ["m4 alice v3", "m5 bob v3"] });
    },
  );
  await step(
    `Bob adds Carol (${oldVersion}, a new account): she reads the whole room`,
    async () => {
      const carol = await open(old, "carol", first);
      await bob.call("addMember", { room, account: carol.account });
      await carol.call("read", {
        room,
        expect: ["m1 alice v1", "m2 bob v2", "m3 alice v2", "m4 alice v3", "m5 bob v3"],
      });
      await deliveries(server, room, [2], "after Carol joined");
      await carol.call("write", { room, text: "m6 carol v3" });
      await alice.call("read", { room, expect: ["m6 carol v3"] });
      await bob.call("read", { room, expect: ["m6 carol v3"] });
      await carol.call("close");
    },
  );
  const sofar = ["m1 alice v1", "m2 bob v2", "m3 alice v2", "m4 alice v3", "m5 bob v3"];
  const kept = (name) => ({ ...first, dataPath: join(runDir, `${name}-data`) });
  const [dave, erin] = await step(
    `Bob adds Dave and Erin (${oldVersion}, new accounts, devices with stored state); they read`,
    async () => {
      const added = [await open(old, "dave", kept("dave")), await open(old, "erin", kept("erin"))];
      for (const device of added) {
        await bob.call("addMember", { room, account: device.account });
        await device.call("read", { room, expect: [...sofar, "m6 carol v3"] });
      }
      await deliveries(server, room, [4], "after Dave and Erin joined");
      return added;
    },
  );
  await step(
    `Erin (${oldVersion}) goes offline; Bob rotates, and the old version's deliveries are deleted and purged`,
    async () => {
      await erin.call("suspend");
      await bob.call("rotate", { room });
      await bob.call("write", { room, text: "m7 bob v4" });
      // Alice, Carol, Dave and Erin get the new key; every delivery of the
      // version before it is deleted, Erin's too, then purged.
      await deliveries(server, room, [4], "after Bob's second rotation");
      await purged(store, "after Bob's second rotation");
    },
  );
  await step(`Dave (${oldVersion}) restarts on his stored state and reads on`, async () => {
    await dave.call("suspend");
    await dave.call("resume");
    await dave.call("read", { room, expect: [...sofar, "m6 carol v3", "m7 bob v4"] });
    await dave.call("write", { room, text: "m8 dave v4" });
    await bob.call("read", { room, expect: ["m8 dave v4"] });
  });
  await step(
    `Erin (${oldVersion}) comes back online on her stored state, after the purge, and reads on`,
    async () => {
      await erin.call("resume");
      await erin.call("read", {
        room,
        expect: [...sofar, "m6 carol v3", "m7 bob v4", "m8 dave v4"],
      });
      await erin.call("write", { room, text: "m9 erin v4" });
      await alice.call("read", { room, expect: ["m9 erin v4"] });
    },
  );
  await dave.call("close");
  await erin.call("close");

  await alice.call("close");
  await bob.call("close");
  await server.call("stop");
  await server.call("exit");
}

/** The released backend: the app stays on system policies 1. */
async function releasedServer() {
  const store = join(runDir, "released-core.sqlite");
  const server = await child(old, "e2ee-compaction-server.mjs", "released backend");
  await step(`the ${oldVersion} backend refuses the moved app files`, async () => {
    const refused = await server
      .call("start", {
        appFile: moved.appFile,
        permissionsFile: moved.permissionsFile,
        store: join(runDir, "refused-core.sqlite"),
      })
      .then(
        () => undefined,
        (error) => error,
      );
    check(/systemPolicies/.test(String(refused?.message)), `it started: ${refused}`);
    console.log(`  ${oldVersion} said: ${String(refused.message).split("\n")[0].slice(0, 300)}`);
  });
  const host = await step(`the ${oldVersion} backend serves the released app files`, () =>
    server.call("start", { appFile: first.appFile, permissionsFile: first.permissionsFile, store }),
  );
  const open = (project, name, files, key) => openDevice(host, project, name, files, key);
  const alice = await step(`Alice (${oldVersion}) opens a device`, () => open(old, "alice", first));
  const bob = await step("Bob (candidate) opens a device", () => open(candidate, "bob", first));
  const room = await step("Alice makes a room, writes and adds Bob; Bob reads", async () => {
    const id = await alice.call("createRoom", { name: "band" });
    await alice.call("write", { room: id, text: "m1 alice v1" });
    await alice.call("addMember", { room: id, account: bob.account });
    await bob.call("read", { room: id, expect: ["m1 alice v1"] });
    await deliveries(server, id, [1], "after Bob joined");
    return id;
  });
  await step("Bob's compact is refused; his rotation deletes nothing; both read on", async () => {
    const { error } = await bob.call("compact", { room });
    check(/systemPolicies/.test(error ?? ""), `compact was not refused: ${error}`);
    await bob.call("rotate", { room });
    await bob.call("write", { room, text: "m2 bob v2" });
    await alice.call("read", { room, expect: ["m1 alice v1", "m2 bob v2"] });
    await deliveries(server, room, [1, 1], "after Bob's rotation");
    // The author's step after its delivery pass deletes nothing on version 1.
    await new Promise((resolve) => setTimeout(resolve, 2_000));
    await deliveries(server, room, [1, 1], "a while after Bob's rotation");
    await alice.call("write", { room, text: "m3 alice v2" });
    await bob.call("read", { room, expect: ["m1 alice v1", "m2 bob v2", "m3 alice v2"] });
  });
  await step(
    `a new device of Alice's account (${oldVersion}, no local state) reads every message`,
    async () => {
      const fresh = await open(old, "alice-fresh", first, alice.key);
      await fresh.call("read", { room, expect: ["m1 alice v1", "m2 bob v2", "m3 alice v2"] });
      await fresh.call("close");
    },
  );
  await step(
    "Alice rotates; Carol (candidate, a new account) joins and reads the whole room",
    async () => {
      await alice.call("rotate", { room });
      await alice.call("write", { room, text: "m4 alice v3" });
      await bob.call("read", { room, expect: ["m4 alice v3"] });
      await deliveries(server, room, [1, 1, 1], "after Alice's rotation");
      const carol = await open(candidate, "carol", first);
      await alice.call("addMember", { room, account: carol.account });
      await carol.call("read", {
        room,
        expect: ["m1 alice v1", "m2 bob v2", "m3 alice v2", "m4 alice v3"],
      });
      await carol.call("write", { room, text: "m5 carol v3" });
      await alice.call("read", { room, expect: ["m5 carol v3"] });
      await bob.call("read", { room, expect: ["m5 carol v3"] });
      await carol.call("close");
    },
  );
  await alice.call("close");
  await bob.call("close");
  await server.call("stop");
  await server.call("exit");
}

if (direction !== "released-server") await candidateServer();
if (direction !== "candidate-server") await releasedServer();
console.log("PASS all");
