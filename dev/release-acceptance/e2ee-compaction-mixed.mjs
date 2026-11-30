#!/usr/bin/env node
/**
 * Cross-release smoke for E2EE delivery compaction: a released jazz-tools
 * (2.0.0-beta.6 by default, installed from npm) shares an encrypted space
 * with the candidate's client and backend after the app moves to system
 * policies 2.
 *
 *   node dev/release-acceptance/e2ee-compaction-mixed.mjs
 *     [--old <version>]        released jazz-tools to install (2.0.0-beta.6)
 *     [--old-project <dir>]    reuse a project that installs it
 *     [--new-project <dir>]    a project that installs the candidate's
 *                              packages (default: this checkout's
 *                              packages/jazz-tools, built with
 *                              `pnpm --filter jazz-tools build:runtime`)
 *     [--work <dir>]           where to put the app, stores and projects
 *     [--direction <which>]    `candidate-server`, `released-server` or
 *                              `both` (the default)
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
 *
 * The released backend, with released and candidate clients (the server
 * not upgraded yet):
 *  9. It refuses to start on the moved files, naming `systemPolicies`, so
 *     the app stays on system policies 1.
 * 10. On the first files, Alice (released) and Bob (candidate) share a room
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
  symlinkSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { isDeepStrictEqual } from "node:util";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const repo = resolve(here, "../..");

const args = process.argv.slice(2);
const option = (name, fallback) => {
  const at = args.indexOf(name);
  return at >= 0 ? args[at + 1] : fallback;
};
const oldVersion = option("--old", "2.0.0-beta.6");
const direction = option("--direction", "both");
if (!["both", "candidate-server", "released-server"].includes(direction))
  throw new Error(
    `--direction must be both, candidate-server or released-server, not ${direction}`,
  );
const work = resolve(option("--work", mkdtempSync(join(tmpdir(), "jazz-e2ee-compaction-mixed-"))));
mkdirSync(work, { recursive: true });
console.log(`work directory: ${work}`);

const children = new Set();
process.on("exit", () => {
  for (const child of children) child.kill("SIGKILL");
});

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

/** Fork `script` from inside `project`, so its imports load that project's jazz-tools. */
async function child(project, script, name) {
  const copy = join(project, script);
  cpSync(join(here, script), copy);
  const proc = fork(copy, [], { cwd: project, stdio: ["ignore", "inherit", "inherit", "ipc"] });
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
  const dir = join(old, "app");
  mkdirSync(dir, { recursive: true });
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
    const dir = join(candidate, "app");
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
  const dir = join(old, "moved-app");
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

/** The candidate's backend, moved to system policies 2 on the way. */
async function candidateServer() {
  const store = join(work, "core.sqlite");
  const server = await child(candidate, "e2ee-compaction-server.mjs", "backend");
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

  await alice.call("close");
  await bob.call("close");
  await server.call("stop");
  await server.call("exit");
}

/** The released backend: the app stays on system policies 1. */
async function releasedServer() {
  const store = join(work, "released-core.sqlite");
  const server = await child(old, "e2ee-compaction-server.mjs", "released backend");
  await step(`the ${oldVersion} backend refuses the moved app files`, async () => {
    const refused = await server
      .call("start", {
        appFile: moved.appFile,
        permissionsFile: moved.permissionsFile,
        store: join(work, "refused-core.sqlite"),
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
