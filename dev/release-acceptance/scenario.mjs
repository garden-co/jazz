import assert from "node:assert/strict";
import { readFileSync, writeFileSync, renameSync, existsSync } from "node:fs";
import { createRequire } from "node:module";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
const [configPath, phase] = process.argv.slice(2);
const c = JSON.parse(readFileSync(configPath, "utf8"));
const require = createRequire(join(c.project, "package.json"));
const jazzTools = await import(pathToFileURL(require.resolve("jazz-tools")));
const backendModule = await import(pathToFileURL(require.resolve("jazz-tools/backend")));
// alpha.61 renamed local-first guests to device accounts and moved the
// account handle off the session snapshot; older releases keep the old names.
const deviceAccounts = typeof backendModule.acceptDeviceAccounts === "function";
const deviceInitial = deviceAccounts ? "device" : "local-first";
const accountIdOf = (snap) => (deviceAccounts ? snap.user?.accountId : snap.account?.id);
const { createJazz, remote } = backendModule;
// Baseline packages that predate the rename call it createJazzSession.
const createJazzClient = backendModule.createJazzClient ?? backendModule.createJazzSession;
// From alpha.65 an app is its jazz.app.json and jazz.permissions.json (bound
// here as its jazz.generated.ts would bind it); baselines before it use the
// TS DSL. Both describe the same tables, so the schema hash is the same.
let app;
let permissions;
if (typeof jazzTools.bindApp === "function") {
  const { testApp } = await import(pathToFileURL(require.resolve("jazz-tools/testing")));
  app = testApp({
    tables: {
      docs: { columns: { label: "string", body: "string", metadata: "json" } },
      denied: { columns: { value: "string" } },
    },
  });
  permissions = {
    format: 1,
    tables: { docs: { read: "true", insert: "true", update: "true", delete: "true" } },
  };
} else {
  const { schema: s } = jazzTools;
  const definition = {
    docs: s.table({ label: s.string(), body: s.string(), metadata: s.json() }, {}),
    denied: s.table({ value: s.string() }, {}),
  };
  // createJazz refuses `{ migrations: "none" }` with remote() from alpha.62:
  // ship the app's single version, as its generated migrations module would.
  // Baseline packages without `appMigrations` take "none".
  const { appMigrations } = await import(
    pathToFileURL(require.resolve("jazz-tools/testing"))
  ).catch(() => ({}));
  app = s.defineApp(definition, {
    migrations: typeof appMigrations === "function" ? await appMigrations(definition) : "none",
  });
  permissions = s.definePermissions(app, ({ policy }) => {
    for (const op of ["allowRead", "allowInsert", "allowUpdate", "allowDelete"])
      policy.docs[op].always();
  });
}
const sessions = new Set();
const backends = new Set();
const timeout = async (promise, label, ms = 20000) => {
  let timer;
  try {
    return await Promise.race([
      promise,
      new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error(`TIMEOUT ${label}`)), ms);
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
};
const log = (check, detail = {}) =>
  console.log(JSON.stringify({ phase: c.phase, scenario: phase, check, ...detail }));
const statePath = join(c.state, "rows.json");
const state = existsSync(statePath) ? JSON.parse(readFileSync(statePath, "utf8")) : {};
function store(name) {
  const file = join(c.state, `${name}-accounts.json`);
  return {
    async read() {
      return existsSync(file) ? readFileSync(file, "utf8") : null;
    },
    // Single owner per profile; atomic replace. Never concurrently open this profile.
    async update(transform) {
      writeFileSync(`${file}.tmp`, transform(await this.read()), { mode: 0o600 });
      renameSync(`${file}.tmp`, file);
    },
  };
}
/** The app's own backend: Jazz in it (`createJazz`) in front of the core, with backend authority. */
async function openBackend() {
  if (typeof remote !== "function") {
    // Baseline packages that predate `remote({ secret })` admit their
    // backend session with the core's backend secret instead.
    assert.equal(c.phase, "baseline", "candidate packages must provide createJazz with remote()");
    const session = await timeout(
      createJazzClient({
        appId: c.appId,
        serverUrl: c.serverUrl,
        app,
        permissions,
        driver: { type: "persistent", dataPath: join(c.state, "backend") },
        store: store("backend"),
        initial: { backendSecret: c.backendSecret },
      }),
      "open backend",
    );
    sessions.add(session);
    return { db: session.getSnapshot().client.db };
  }
  const jazz = await timeout(
    createJazz({
      app,
      permissions,
      store: remote({ url: c.serverUrl, appId: c.appId, secret: c.adminSecret }),
      authenticate: async () => null,
    }),
    "open backend",
  );
  backends.add(jazz);
  // Older releases give the Jazz a db of its own; newer ones read and write
  // through a client of it, closed (with `sessions`) before the Jazz.
  if ("db" in jazz) return { db: jazz.db };
  const client = await timeout(
    createJazzClient({ app, permissions, jazz, driver: { type: "memory" } }),
    "open backend client",
  );
  sessions.add(client);
  return { db: client.db };
}
async function open(name) {
  const session = await timeout(
    createJazzClient({
      appId: c.appId,
      serverUrl: c.serverUrl,
      app,
      permissions,
      driver: { type: "persistent", dataPath: join(c.state, name) },
      store: store(name),
      initial: deviceInitial,
    }),
    `open ${name}`,
  );
  sessions.add(session);
  const snap = session.getSnapshot();
  assert(snap.client, snap.error?.message ?? snap.status);
  const account = accountIdOf(snap);
  assert(account);
  assert.notEqual(account, "00000000-0000-0000-0000-000000000000");
  return { session, db: snap.client.db, account };
}
async function close(x) {
  await timeout(x.session.getSnapshot().client.shutdown({ waitForSync: false }), "shutdown");
  await timeout(x.session.close(), "close");
  sessions.delete(x.session);
}
async function one(db, id, tier = "remote") {
  return timeout(db.one(app.docs.where({ id }), { tier }), `read ${tier}`);
}
async function wait(write, tier = "global") {
  return timeout(write.wait({ tier }), `settle ${tier}`);
}
try {
  if (phase === "seed") {
    const writer = await open("writer");
    const reader = await open("reader");
    state.account = writer.account;
    const keep = await wait(
      writer.db.insert(app.docs, { label: "keep", body: "retained", metadata: { keep: true } }),
    );
    const remove = await wait(
      writer.db.insert(app.docs, { label: "remove", body: "original", metadata: { remove: true } }),
    );
    state.keep = keep.id;
    state.remove = remove.id;
    assert.equal((await one(reader.db, keep.id)).body, "retained");
    await wait(writer.db.update(app.docs, remove.id, { body: "updated" }));
    assert.equal((await one(reader.db, remove.id)).body, "updated");
    await wait(writer.db.delete(app.docs, remove.id));
    assert.equal(await one(reader.db, remove.id), null);
    assert.equal((await one(reader.db, keep.id)).body, "retained");
    log("ordinary-crud-delete-one-keep-one");
    const backend = await openBackend();
    const hidden = await wait(backend.db.insert(app.denied, { value: "control-confirmed" }));
    assert.equal(
      (
        await timeout(
          backend.db.one(app.denied.where({ id: hidden.id }), { tier: "remote" }),
          "control read",
        )
      ).value,
      "control-confirmed",
    );
    assert.deepEqual(
      await timeout(reader.db.all(app.denied, { tier: "remote" }), "denied read"),
      [],
    );
    log("backend-auth-and-ordinary-default-deny-read");
    for (const bytes of [65536, 65537, 800000]) {
      const body = "x".repeat(bytes),
        metadata = { text: "", n: 42, yes: true, nil: null };
      metadata.text = "j".repeat(bytes - Buffer.byteLength(JSON.stringify(metadata)));
      assert.equal(Buffer.byteLength(JSON.stringify(metadata)), bytes);
      const row = await wait(
        writer.db.insert(app.docs, { label: `bytes-${bytes}`, body, metadata }),
      );
      const fresh = await open(`large-${bytes}`);
      const value = await one(fresh.db, row.id);
      assert.equal(value.body, body);
      assert.deepEqual(value.metadata, metadata);
      await close(fresh);
      log("large-full-value", { bytes });
    }
    await writer.db.disconnect();
    const pending = await wait(
      writer.db.insert(app.docs, {
        label: "pending",
        body: "offline",
        metadata: { pending: true },
      }),
      "local",
    );
    state.pending = pending.id;
    assert.equal(await one(reader.db, pending.id), null);
    assert.equal((await one(writer.db, pending.id, "local-first")).body, "offline");
    writeFileSync(statePath, JSON.stringify(state), { mode: 0o600 });
    log("pending-local-write-not-visible-at-authority");
  } else if (phase === "offline") {
    const writer = await open("writer");
    assert.equal(writer.account, state.account);
    assert.equal((await one(writer.db, state.pending, "local-first")).body, "offline");
    assert.equal((await one(writer.db, state.keep, "local-first")).body, "retained");
    assert.equal(await one(writer.db, state.remove, "local-first"), null);
    log("offline-process-reopen-same-account-and-store");
  } else if (phase === "reconnect") {
    const writer = await open("writer");
    assert.equal(writer.account, state.account);
    await writer.db.reconnect();
    assert.equal((await one(writer.db, state.pending)).body, "offline");
    const reader = await open("independent-after-restart");
    assert.equal((await one(reader.db, state.keep)).body, "retained");
    assert.equal(await one(reader.db, state.remove), null);
    const rows = await timeout(
      reader.db.all(app.docs.where({ id: state.pending }), { tier: "remote" }),
      "pending authority read",
    );
    assert.equal(rows.length, 1);
    assert.equal(rows[0].body, "offline");
    log("cli-server-restart-pending-reconnect-exactly-one");
  } else throw new Error(`Unknown phase ${phase}`);
} finally {
  for (const session of sessions) await close({ session });
  for (const jazz of backends) await timeout(jazz.close(), "close backend");
}
