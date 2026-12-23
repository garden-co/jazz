// The Jazz core on a Durable Object, in local workerd (Miniflare), spoken to
// over a WebSocket the way the app's backend speaks to a core:
//
//   no credential ──prelude+Hello──► refused (admits only its app's backend)
//   backend ──prelude+Hello──► Hello ──schema──► ok ──insert──► written ──query──► ["first"]
//   restart (same storage) ──backend──► query ──► ["first"]
import assert from "node:assert/strict";
import { createHmac } from "node:crypto";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { request } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { Miniflare } from "miniflare";
import * as fixture from "./pkg/jazz_wasm.js";

const here = fileURLToPath(new URL(".", import.meta.url));
fixture.initSync({ module: readFileSync(join(here, "pkg/jazz_wasm_bg.wasm")) });

// Any non-empty segment names the object's one app.
const APP = "my-app";
const SECRET = "s".repeat(40);
const SCHEMA = fixture.testNotesSchema();

function start(persist, durableObjects = { JAZZ: { className: "JazzCore", useSQLite: true } }) {
  return new Miniflare({
    modules: true,
    scriptPath: join(here, "host-worker.mjs"),
    modulesRoot: join(here, "../.."),
    modulesRules: [
      { type: "ESModule", include: ["**/*.js", "**/*.mjs"] },
      { type: "CompiledWasm", include: ["**/*.wasm"] },
    ],
    compatibilityDate: "2026-04-01",
    durableObjects,
    durableObjectsPersist: persist,
    bindings: { JAZZ_CORE_SECRET: SECRET, JAZZ_SCHEMA: SCHEMA },
  });
}

test("the Worker answers /health without a Durable Object binding", async () => {
  const mf = start(undefined, {});
  try {
    const response = await mf.dispatchFetch("http://core/health");
    assert.equal(response.status, 200);
    assert.equal(await response.text(), "ok");
  } finally {
    await mf.dispose();
  }
});

/** A socket to the core, its answers queued as they arrive. */
async function connect(mf, headers = {}) {
  const response = await mf.dispatchFetch(`http://core/apps/${APP}/ws`, {
    headers: { Upgrade: "websocket", ...headers },
  });
  assert.equal(response.status, 101);
  const ws = response.webSocket;
  const answers = [];
  const waiting = [];
  let closed = false;
  ws.addEventListener("message", (event) => {
    for (const answer of JSON.parse(fixture.testDecodeAnswers(new Uint8Array(event.data)))) {
      (waiting.shift() ?? ((a) => answers.push(a)))(answer);
    }
  });
  let closeCode = null;
  ws.addEventListener("close", (event) => {
    closed = true;
    closeCode = event.code;
  });
  ws.accept();
  return {
    send: (message) => ws.send(message),
    next: () =>
      answers.length
        ? Promise.resolve(answers.shift())
        : new Promise((resolve, reject) => {
            waiting.push(resolve);
            setTimeout(() => reject(new Error("no answer within 5 s")), 5000);
          }),
    closed: () => closed,
    closeCode: () => closeCode,
    close: () => ws.close(),
  };
}

const backend = { "X-Jazz-Backend-Credential": SECRET, "X-Jazz-Backend-Access": "backend" };
const prelude = JSON.stringify({ peer_identity: fixture.testSystemIdentity(), auth: {} });

/**
 * The status answering a bundle POST whose body never ends: `send` gets the
 * request once its headers are out. A connection error rejects, and so does
 * no answer: a server that waits for the rest would otherwise hang the test.
 */
async function unfinishedPublish(mf, headers, send = () => {}) {
  const url = new URL(`/apps/${APP}/admin/bundles`, await mf.ready);
  return new Promise((resolve, reject) => {
    const post = request(url, {
      method: "POST",
      agent: false,
      headers: { "X-Jazz-Admin-Secret": SECRET, ...headers },
      signal: AbortSignal.timeout(30_000),
    });
    post.on("error", reject);
    post.on("response", (response) => {
      resolve(response.statusCode);
      post.destroy();
    });
    post.flushHeaders();
    send(post);
  });
}

test("a Durable Object core without a published schema answers health and admits its backend", async () => {
  const mf = new Miniflare({
    modules: true,
    scriptPath: join(here, "host-worker.mjs"),
    modulesRoot: join(here, "../.."),
    modulesRules: [
      { type: "ESModule", include: ["**/*.js", "**/*.mjs"] },
      { type: "CompiledWasm", include: ["**/*.wasm"] },
    ],
    compatibilityDate: "2026-04-01",
    durableObjects: { JAZZ: { className: "JazzCore", useSQLite: true } },
    // As the docs deploy it: no JAZZ_SCHEMA.
    bindings: { JAZZ_CORE_SECRET: SECRET },
  });
  try {
    assert.equal(await (await mf.dispatchFetch("http://core/health")).text(), "ok");
    assert.equal((await mf.dispatchFetch("http://core/ready")).status, 200);
    const admit = (headers) =>
      mf.dispatchFetch(`http://core/apps/${APP}/backend/admit`, { method: "POST", headers });
    assert.equal((await admit({ "X-Jazz-Backend-Secret": SECRET })).status, 204);
    const wrong = await admit({ "X-Jazz-Backend-Secret": "w".repeat(40) });
    assert.equal(wrong.status, 401);
    assert.equal((await wrong.json()).error, "Invalid backend secret");
    assert.equal((await admit({})).status, 401);
    // The object's own app id, for the backend's credential alone.
    const app = await mf.dispatchFetch("http://core/app", {
      headers: { "X-Jazz-Backend-Credential": SECRET },
    });
    assert.equal(app.status, 200);
    const { appId } = await app.json();
    assert.match(appId, /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
    assert.equal((await mf.dispatchFetch("http://core/app")).status, 401);
    const stranger = await mf.dispatchFetch("http://core/app", {
      headers: { "X-Jazz-Backend-Credential": "w".repeat(40) },
    });
    assert.equal(stranger.status, 401);
    // Its app answers under its id as under any other name.
    const byId = await mf.dispatchFetch(`http://core/apps/${appId}/backend/admit`, {
      method: "POST",
      headers: { "X-Jazz-Backend-Secret": SECRET },
    });
    assert.equal(byId.status, 204);
    assert.equal(
      (await mf.dispatchFetch("http://core/apps//backend/admit", { method: "POST" })).status,
      404,
    );
    // A body is read only once the route and secret hold, and at most 8 MiB.
    // The announced length alone is refused: a client still sending the body
    // could see its connection reset before it reads the answer.
    assert.equal(await unfinishedPublish(mf, { "Content-Length": 9 * 1024 * 1024 }), 413);
    const graph = await mf.dispatchFetch(`http://core/apps/${APP}/admin/migrations/graph`);
    assert.equal(graph.status, 401, "admin routes need the admin secret");

    // Until a schema is published, a backend's socket is told to wait.
    const early = await connect(mf, backend);
    early.send(prelude);
    early.send(fixture.testThinHello());
    assert.match((await early.next()).error, /no schema has been published/);
  } finally {
    await mf.dispose();
  }
});

test("a Durable Object core refuses a chunked body once it is over 8 MiB", async () => {
  const mf = start();
  try {
    const status = await unfinishedPublish(mf, { "Transfer-Encoding": "chunked" }, (post) => {
      // The byte over the limit goes last and alone, so the client has nothing
      // left to send when the server refuses, whoever closes first.
      post.write(new Uint8Array(8 * 1024 * 1024), () => post.write(new Uint8Array(1)));
    });
    assert.equal(status, 413);
  } finally {
    await mf.dispose();
  }
});

test("a Durable Object core serves its app's backend and refuses anyone else", async () => {
  const persist = mkdtempSync(join(tmpdir(), "jazz-do-core-"));
  try {
    let mf = start(persist);
    assert.equal(await (await mf.dispatchFetch("http://core/health")).text(), "ok");
    assert.equal((await mf.dispatchFetch(`http://core/apps/${APP}/ws`)).status, 426);

    const stranger = await connect(mf);
    stranger.send(prelude);
    stranger.send(fixture.testThinHello());
    assert.match((await stranger.next()).error, /admits only its app's backend/);

    const ours = await connect(mf, backend);
    ours.send(prelude);
    ours.send(fixture.testThinHello());
    assert.deepEqual(await ours.next(), { hello: true, heartbeat: false });
    ours.send(fixture.testThinSchema(1n, SCHEMA));
    assert.deepEqual(await ours.next(), { id: 1, ok: true });
    ours.send(fixture.testThinInsertNote(2n, "first"));
    assert.deepEqual(await ours.next(), { id: 2, written: true });
    ours.send(fixture.testThinQueryNotes(3n));
    assert.deepEqual(await ours.next(), { id: 3, titles: ["first"] });
    ours.close();
    await mf.dispose();

    // The object's next instance: the same storage, a fresh core.
    mf = start(persist);
    const again = await connect(mf, backend);
    again.send(prelude);
    again.send(fixture.testThinHello());
    assert.deepEqual(await again.next(), { hello: true, heartbeat: false });
    again.send(fixture.testThinSchema(1n, SCHEMA));
    assert.deepEqual(await again.next(), { id: 1, ok: true });
    again.send(fixture.testThinQueryNotes(2n));
    assert.deepEqual(await again.next(), { id: 2, titles: ["first"] });
    again.close();
    await mf.dispose();
  } finally {
    rmSync(persist, { recursive: true, force: true });
  }
});

test("a backend publishes its schema to a Durable Object core, which then serves it", async () => {
  const persist = mkdtempSync(join(tmpdir(), "jazz-do-publish-"));
  // As the docs deploy it: no JAZZ_SCHEMA; the backend publishes.
  const open = () =>
    new Miniflare({
      modules: true,
      scriptPath: join(here, "host-worker.mjs"),
      modulesRoot: join(here, "../.."),
      modulesRules: [
        { type: "ESModule", include: ["**/*.js", "**/*.mjs"] },
        { type: "CompiledWasm", include: ["**/*.wasm"] },
      ],
      compatibilityDate: "2026-04-01",
      durableObjects: { JAZZ: { className: "JazzCore", useSQLite: true } },
      durableObjectsPersist: persist,
      bindings: { JAZZ_CORE_SECRET: SECRET },
    });
  const admin = { "X-Jazz-Admin-Secret": SECRET };
  const get = (mf, route) =>
    mf.dispatchFetch(`http://core/apps/${APP}/${route}`, { headers: admin });
  const publish = (mf, body) =>
    mf.dispatchFetch(`http://core/apps/${APP}/admin/bundles`, {
      method: "POST",
      headers: { ...admin, "content-type": "application/json" },
      body,
    });
  try {
    let mf = open();
    const appId = async () =>
      (
        await (
          await mf.dispatchFetch("http://core/app", {
            headers: { "X-Jazz-Backend-Credential": SECRET, "X-Jazz-Backend-Access": "backend" },
          })
        ).json()
      ).appId;
    const firstId = await appId();
    const empty = await get(mf, "admin/migrations/graph");
    assert.equal(empty.status, 200);
    assert.deepEqual((await (await get(mf, "admin/bundles")).json()).bundles, []);

    const malformed = await publish(mf, "{");
    assert.equal(malformed.status, 400);

    const request = fixture.testDeployRequest(SCHEMA);
    const first = await publish(mf, request);
    assert.equal(first.status, 200);
    const published = await first.json();
    assert.equal(published.changed, true);
    const again = await (await publish(mf, request)).json();
    assert.equal(again.changed, false, "publishing the same bundle again changes nothing");
    assert.equal(again.bundle, published.bundle);
    const bundles = (await (await get(mf, "admin/bundles")).json()).bundles;
    assert.deepEqual(
      bundles.map((bundle) => bundle.bundle),
      [published.bundle],
    );
    const graph = await (await get(mf, "admin/migrations/graph")).json();
    assert.ok(JSON.stringify(graph).includes(bundles[0].schemaHash), JSON.stringify(graph));

    const ours = await connect(mf, backend);
    ours.send(prelude);
    ours.send(fixture.testThinHello());
    assert.deepEqual(await ours.next(), { hello: true, heartbeat: false });
    ours.send(fixture.testThinSchema(1n, SCHEMA));
    assert.deepEqual(await ours.next(), { id: 1, ok: true });
    ours.send(fixture.testThinInsertNote(2n, "published"));
    assert.deepEqual(await ours.next(), { id: 2, written: true });
    ours.close();
    await mf.dispose();

    // The next instance opens on what was published.
    mf = open();
    assert.equal(await appId(), firstId, "the object keeps its app id");
    assert.equal((await (await publish(mf, request)).json()).changed, false);
    const later = await connect(mf, backend);
    later.send(prelude);
    later.send(fixture.testThinHello());
    assert.deepEqual(await later.next(), { hello: true, heartbeat: false });
    later.send(fixture.testThinSchema(1n, SCHEMA));
    assert.deepEqual(await later.next(), { id: 1, ok: true });
    later.send(fixture.testThinQueryNotes(2n));
    assert.deepEqual(await later.next(), { id: 2, titles: ["published"] });
    later.close();
    await mf.dispose();
  } finally {
    rmSync(persist, { recursive: true, force: true });
  }
});

/** Until `check()` holds, or fail after 5 s. */
async function eventually(check, what) {
  for (let waited = 0; !check(); waited += 20) {
    if (waited > 5000) throw new Error(`not within 5 s: ${what}`);
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
}

/** An admin request to a test-only route (`durable-object-tests` builds). */
function testRoute(mf, route, body) {
  return mf.dispatchFetch(`http://core/apps/${APP}/test/${route}`, {
    method: "POST",
    headers: { "X-Jazz-Admin-Secret": SECRET, "content-type": "application/json" },
    body: JSON.stringify(body ?? {}),
  });
}

/** A backend's thin connection, past its Hello and schema. */
async function ready(mf) {
  const socket = await connect(mf, backend);
  socket.send(prelude);
  socket.send(fixture.testThinHello());
  assert.deepEqual(await socket.next(), { hello: true, heartbeat: false });
  socket.send(fixture.testThinSchema(1n, SCHEMA));
  assert.deepEqual(await socket.next(), { id: 1, ok: true });
  return socket;
}

/** Send `bytes` of inserts (64 KiB titles) from id `from` on. */
function flood(socket, bytes, from = 100) {
  const title = "x".repeat(64 * 1024);
  let id = BigInt(from);
  for (let sent = 0; sent < bytes; sent += title.length) {
    try {
      socket.send(fixture.testThinInsertNote(id++, title));
    } catch {
      return;
    }
  }
}

const MiB = 1024 * 1024;

test("a Durable Object core ends a socket that sends more than it can hold, and serves the others", async () => {
  const mf = start(mkdtempSync(join(tmpdir(), "jazz-do-held-")));
  try {
    const flooding = await ready(mf);
    const other = await ready(mf);
    // The engine takes nothing: up to 1 MiB is held, then the socket is shed.
    const limits = await testRoute(mf, "limits", { socket: MiB, global: 64 * MiB, paused: true });
    assert.equal(limits.status, 200);
    assert.deepEqual(
      await limits.json(),
      { socket: 8 * MiB, global: 32 * MiB },
      "the default limits",
    );
    flood(flooding, 2 * MiB);
    const shed = await flooding.next();
    assert.match(shed.error ?? "", /reconnect later/, JSON.stringify(shed));
    await eventually(() => flooding.closed(), "the flooding socket closes");
    assert.equal(other.closed(), false);

    await testRoute(mf, "limits", { socket: 8 * MiB, global: 32 * MiB, paused: false });
    other.send(fixture.testThinInsertNote(2n, "still served"));
    assert.deepEqual(await other.next(), { id: 2, written: true });
    other.close();
  } finally {
    await mf.dispose();
  }
});

test("a Durable Object core sheds the socket holding most when all together hold too much", async () => {
  const mf = start(mkdtempSync(join(tmpdir(), "jazz-do-global-")));
  try {
    const modest = await ready(mf);
    const greedy = await ready(mf);
    await testRoute(mf, "limits", { socket: 3 * MiB, global: 4 * MiB, paused: true });
    // Modest holds 1.5 MiB; greedy passes the 4 MiB both may hold together
    // while still under its own 3.
    flood(modest, 1.5 * MiB);
    await new Promise((resolve) => setTimeout(resolve, 500));
    flood(greedy, 2.9 * MiB);
    const shed = await greedy.next();
    assert.match(shed.error ?? "", /reconnect later/, JSON.stringify(shed));
    await eventually(() => greedy.closed(), "the greedy socket closes");

    await testRoute(mf, "limits", { socket: 8 * MiB, global: 32 * MiB, paused: false });
    const answer = await modest.next();
    assert.equal(answer.written, true, JSON.stringify(answer));
    assert.equal(modest.closed(), false);
    modest.close();
  } finally {
    await mf.dispose();
  }
});

test("a malformed message ends its own socket alone", async () => {
  const mf = start(mkdtempSync(join(tmpdir(), "jazz-do-malformed-")));
  try {
    const broken = await ready(mf);
    const other = await ready(mf);
    broken.send(new Uint8Array([0xff, 0x00, 0x13, 0x37]));
    const error = await broken.next();
    assert.ok(error.error, JSON.stringify(error));
    await eventually(() => broken.closed(), "the malformed socket closes");
    other.send(fixture.testThinInsertNote(2n, "still served"));
    assert.deepEqual(await other.next(), { id: 2, written: true });
    other.close();
  } finally {
    await mf.dispose();
  }
});

test("after a panic the object starts afresh on its storage", async () => {
  const mf = start(mkdtempSync(join(tmpdir(), "jazz-do-panic-")));
  try {
    const before = await ready(mf);
    before.send(fixture.testThinInsertNote(2n, "before the panic"));
    assert.deepEqual(await before.next(), { id: 2, written: true });

    const panicked = await testRoute(mf, "panic").catch((error) => error);
    assert.ok(panicked instanceof Error || panicked.status >= 500, String(panicked?.status));
    await eventually(() => before.closed(), "sockets close after the panic");
    assert.equal(before.closeCode(), 1011);

    // The write the panic interrupted, inside the object's storage
    // transaction, did not stay.
    const rows = await testRoute(mf, "panic-rows");
    assert.deepEqual(await rows.json(), { rows: 0 });

    // A fresh core, on a fresh wasm instance, over the same storage.
    const after = await ready(mf);
    after.send(fixture.testThinQueryNotes(2n));
    assert.deepEqual(await after.next(), { id: 2, titles: ["before the panic"] });
    after.close();
    assert.equal(await (await mf.dispatchFetch("http://core/health")).text(), "ok");
  } finally {
    await mf.dispose();
  }
});
test("a Durable Object core keeps its app's accounts", async () => {
  const persist = mkdtempSync(join(tmpdir(), "jazz-do-accounts-"));
  const open = () =>
    new Miniflare({
      modules: true,
      scriptPath: join(here, "host-worker.mjs"),
      modulesRoot: join(here, "../.."),
      modulesRules: [
        { type: "ESModule", include: ["**/*.js", "**/*.mjs"] },
        { type: "CompiledWasm", include: ["**/*.wasm"] },
      ],
      compatibilityDate: "2026-04-01",
      durableObjects: { JAZZ: { className: "JazzCore", useSQLite: true } },
      durableObjectsPersist: persist,
      bindings: { JAZZ_CORE_SECRET: SECRET },
    });
  const post = (mf, path, headers, body) =>
    mf.dispatchFetch(`http://core/apps/${APP}/admin/accounts/${path}`, {
      method: "POST",
      headers: { "content-type": "application/json", ...headers },
      body: JSON.stringify(body),
    });
  const asBackend = { "X-Jazz-Backend-Secret": SECRET };
  const asAdmin = { "X-Jazz-Admin-Secret": SECRET };
  const alice = { identity: { issuer: "https://idp.example", subject: "alice" } };
  let mf;
  try {
    mf = open();
    // A backend vouches for its users: it registers and resolves them.
    const registered = await post(mf, "login-or-register", asBackend, alice);
    assert.equal(registered.status, 200);
    const account = (await registered.json()).account;
    const resolved = await post(mf, "resolve", asBackend, alice);
    assert.equal((await resolved.json()).account, account);
    // Refusals are sent without a body: the secret is checked first, and
    // Node's fetch cannot answer a 401 to a request that streamed one.
    const refused = (path, headers) =>
      mf.dispatchFetch(`http://core/apps/${APP}/admin/accounts/${path}`, {
        method: "POST",
        headers,
      });
    // A wrong admin secret is not excused by a right backend one.
    const wrong = await refused("resolve", { ...asBackend, "X-Jazz-Admin-Secret": "w".repeat(40) });
    assert.equal(wrong.status, 401);
    // Revoking sessions is the admin's.
    assert.equal((await refused("revoke-sessions", asBackend)).status, 401);
    const asked = { ...alice, revokedBefore: 1000 };
    assert.equal((await post(mf, "revoke-sessions", asAdmin, asked)).status, 200);
    const unknown = await post(mf, "nonsense", asAdmin, alice);
    assert.equal(unknown.status, 404);
    const malformed = await mf.dispatchFetch(`http://core/apps/${APP}/admin/accounts/resolve`, {
      method: "POST",
      headers: asBackend,
      body: "{",
    });
    assert.equal(malformed.status, 400);
    await mf.dispose();

    // The next instance knows alice's account.
    mf = open();
    const again = await post(mf, "resolve", asBackend, alice);
    assert.equal((await again.json()).account, account);
    assert.equal(await (await mf.dispatchFetch("http://core/health")).text(), "ok");
  } finally {
    await mf?.dispose();
    rmSync(persist, { recursive: true, force: true });
  }
});

test("each account route takes the secrets native's does", async () => {
  const mf = start(mkdtempSync(join(tmpdir(), "jazz-do-account-auth-")));
  const wrong = "w".repeat(40);
  const as = {
    none: {},
    wrong: { "X-Jazz-Backend-Secret": wrong },
    "wrong admin, right backend": { "X-Jazz-Admin-Secret": wrong, "X-Jazz-Backend-Secret": SECRET },
    backend: { "X-Jazz-Backend-Secret": SECRET },
    admin: { "X-Jazz-Admin-Secret": SECRET },
    both: { "X-Jazz-Admin-Secret": SECRET, "X-Jazz-Backend-Secret": SECRET },
    "credential, backend": {
      "X-Jazz-Backend-Credential": SECRET,
      "X-Jazz-Backend-Access": "backend",
    },
    "credential, admin": { "X-Jazz-Backend-Credential": SECRET, "X-Jazz-Backend-Access": "admin" },
    "credential, no access": { "X-Jazz-Backend-Credential": SECRET },
    "wrong credential": { "X-Jazz-Backend-Credential": wrong, "X-Jazz-Backend-Access": "admin" },
  };
  const admits = {
    vouching: ["backend", "admin", "both", "credential, backend", "credential, admin"],
    admin: ["admin", "both", "credential, admin"],
  };
  const routes = {
    resolve: "vouching",
    "login-or-register": "vouching",
    "found-local-first": "vouching",
    link: "admin",
    revoke: "admin",
    "revoke-sessions": "admin",
  };
  try {
    for (const [route, authority] of Object.entries(routes)) {
      for (const [who, headers] of Object.entries(as)) {
        // No body: the secrets are checked first, and an admitted request
        // then fails on its (missing) JSON.
        const response = await mf.dispatchFetch(`http://core/apps/${APP}/admin/accounts/${route}`, {
          method: "POST",
          headers,
        });
        const expected = admits[authority].includes(who) ? 400 : 401;
        assert.equal(response.status, expected, `${route} as ${who}`);
      }
    }
  } finally {
    await mf.dispose();
  }
});

test("revoking a user's sessions ends their stated sessions and refuses older ones", async () => {
  const mf = start(mkdtempSync(join(tmpdir(), "jazz-do-revoke-")));
  const identity = { issuer: "https://idp.example", subject: "alice" };
  let bundle;
  const statedAt = (authenticatedAt) =>
    JSON.stringify({
      peer_identity: fixture.testUserIdentity(identity.issuer, identity.subject),
      bundle,
      auth: {
        backend_session: {
          issuer: identity.issuer,
          user_id: identity.subject,
          claims: {},
          authenticatedAt,
        },
      },
    });
  const as = async (authenticatedAt) => {
    const socket = await connect(mf, backend);
    socket.send(statedAt(authenticatedAt));
    socket.send(fixture.testThinHello());
    return [socket, await socket.next()];
  };
  try {
    // A user session is pinned to the permissions the backend published.
    const published = await mf.dispatchFetch(`http://core/apps/${APP}/admin/bundles`, {
      method: "POST",
      headers: { "X-Jazz-Admin-Secret": SECRET, "content-type": "application/json" },
      body: fixture.testDeployRequest(SCHEMA),
    });
    bundle = (await published.json()).bundle;
    const [alice, hello] = await as(1000);
    assert.deepEqual(hello, { hello: true, heartbeat: false });

    const revoked = await mf.dispatchFetch(
      `http://core/apps/${APP}/admin/accounts/revoke-sessions`,
      {
        method: "POST",
        headers: { "X-Jazz-Admin-Secret": SECRET, "content-type": "application/json" },
        body: JSON.stringify({ identity, revokedBefore: 2000 }),
      },
    );
    assert.equal(revoked.status, 200);
    assert.match((await alice.next()).error ?? "", /session revoked/);
    await eventually(() => alice.closed(), "alice's socket closes");

    const [, older] = await as(1500);
    assert.match(older.error ?? "", /session revoked/);
    const [later, fresh] = await as(3000);
    assert.deepEqual(
      fresh,
      { hello: true, heartbeat: false },
      "a session authenticated after the mark is admitted",
    );
    later.close();
  } finally {
    await mf.dispose();
  }
});

// As native's `ws_a_vouched_device_account_is_admitted_at_every_stage`.
test("a device account the backend vouches for is admitted under refuse, and nothing else is", async () => {
  const mf = start(mkdtempSync(join(tmpdir(), "jazz-do-vouched-")));
  try {
    const published = await mf.dispatchFetch(`http://core/apps/${APP}/admin/bundles`, {
      method: "POST",
      headers: { "X-Jazz-Admin-Secret": SECRET, "content-type": "application/json" },
      body: fixture.testDeployRequest(SCHEMA),
    });
    const { bundle } = await published.json();
    const staged = await mf.dispatchFetch(
      `http://core/apps/${APP}/admin/accounts/device-account-settings`,
      {
        method: "POST",
        headers: { "X-Jazz-Admin-Secret": SECRET, "content-type": "application/json" },
        body: JSON.stringify({ classicalKeys: "refuse" }),
      },
    );
    assert.equal(staged.status, 200, await staged.clone().text());
    const { appId } = await (
      await mf.dispatchFetch("http://core/app", { headers: backend })
    ).json();
    const guest = JSON.parse(fixture.testGuest(9, appId, BigInt(Math.floor(Date.now() / 1000))));
    const session = (extra) => ({
      account_id: JSON.parse(guest.peer)[0],
      issuer: guest.issuer,
      user_id: guest.subject,
      claims: {},
      authMode: "device-account",
      ...extra,
    });
    const vouched = session({ deviceAccountVouched: true });
    const first = async (headers, auth, extra = {}) => {
      const socket = await connect(mf, headers);
      socket.send(JSON.stringify({ peer_identity: guest.peer, bundle, auth, ...extra }));
      socket.send(fixture.testThinHello());
      const answer = await socket.next();
      return [answer, socket];
    };

    const admin = async (path, body) => {
      const response = await mf.dispatchFetch(`http://core/apps/${APP}/admin/accounts/${path}`, {
        method: "POST",
        headers: { "X-Jazz-Admin-Secret": SECRET, "content-type": "application/json" },
        body: JSON.stringify(body),
      });
      assert.ok(response.ok, `${path}: ${response.status} ${await response.clone().text()}`);
    };
    // The core doesn't know the account yet: `refuse` judges it.
    const [early] = await first(backend, { backend_session: vouched });
    assert.match(early.error ?? JSON.stringify(early), /post_quantum_required/);
    const identity = { issuer: guest.issuer, subject: guest.subject };
    await admin("device-account-settings", { classicalKeys: "accept", allowLowering: true });
    await admin("found-local-first", { identity });
    await admin("device-account-settings", { classicalKeys: "refuse" });

    // By the upgrade's credential, or by the prelude's secret.
    for (const [headers, auth] of [
      [backend, { backend_session: vouched }],
      [{}, { backend_secret: SECRET, backend_session: vouched }],
    ]) {
      const [hello, socket] = await first(headers, auth);
      assert.deepEqual(hello, { hello: true, heartbeat: false });
      socket.send(fixture.testThinSchema(1n, SCHEMA));
      assert.deepEqual(await socket.next(), { id: 1, ok: true });
      socket.close();
    }

    const postQuantum = /post_quantum_required/;
    const relay = { "X-Jazz-Backend-Credential": SECRET };
    const statement = { deviceAccountVouched: true };
    for (const [name, headers, auth, refusal, extra] of [
      ["no secret", {}, { backend_session: vouched }, /admits only its app's backend/],
      [
        "a wrong secret",
        {},
        { backend_secret: "x".repeat(40), backend_session: vouched },
        /Invalid backend secret/,
      ],
      ["a relayed client", relay, { backend_session: vouched }, /Session required/],
      ["no statement", backend, { backend_session: session() }, postQuantum],
      [
        "a statement that isn't true",
        backend,
        { backend_session: session({ deviceAccountVouched: "true" }) },
        postQuantum,
      ],
      [
        "a device's own Ed25519 proof",
        relay,
        { jwt_token: guest.proof, ...statement },
        postQuantum,
        { local_first_audience: appId, ...statement },
      ],
      [
        "that proof beside a vouched session",
        backend,
        { jwt_token: guest.proof, backend_session: vouched },
        postQuantum,
      ],
    ]) {
      const [answer] = await first(headers, auth, extra);
      assert.match(answer.error ?? JSON.stringify(answer), refusal, name);
    }

    // Once the app retires the device's key, its word is no longer enough:
    // the open sessions end, and the next are refused, vouched for or not.
    await admin("device-account-settings", { classicalKeys: "accept", allowLowering: true });
    const { deviceAccountVouched: _, ...unvouched } = vouched;
    const open = [];
    for (const backend_session of [vouched, unvouched]) {
      const headers = { ...backend, "X-Jazz-Socket-Lifecycle": "hibernate" };
      const [hello, socket] = await first(headers, { backend_session });
      assert.deepEqual(hello, { hello: true, heartbeat: false });
      open.push(socket);
    }
    // What each socket would wake from hibernation with.
    const saved = (await (await mf.dispatchFetch("http://core/test/saved")).json()).filter(
      (bytes) => bytes.length > 0,
    );
    assert.equal(saved.length, open.length);
    const restore = async (bytes) =>
      (
        await mf.dispatchFetch("http://core/test/restore", {
          method: "POST",
          body: Uint8Array.from(bytes),
        })
      ).text();
    for (const bytes of saved) assert.equal(await restore(bytes), "restored");
    await admin("revoke", { approver: identity, target: identity });
    for (const socket of open) {
      assert.match((await socket.next()).error ?? "", /account identity revoked/);
      await eventually(() => socket.closed(), "the retired key's socket closes");
    }
    for (const bytes of saved) assert.equal(await restore(bytes), "session revoked");
    for (const backend_session of [vouched, unvouched]) {
      const [again] = await first(backend, { backend_session });
      assert.match(again.error ?? JSON.stringify(again), /account identity revoked/);
    }
  } finally {
    await mf.dispose();
  }
});

test("a guest the backend relays syncs by its own proof, until its identity is revoked", async () => {
  const mf = start(mkdtempSync(join(tmpdir(), "jazz-do-guest-")));
  const audience = "https://my-app.example";
  const guest = JSON.parse(fixture.testGuest(7, audience, BigInt(Math.floor(Date.now() / 1000))));
  const principal = { issuer: guest.issuer, subject: guest.subject };
  try {
    const published = await mf.dispatchFetch(`http://core/apps/${APP}/admin/bundles`, {
      method: "POST",
      headers: { "X-Jazz-Admin-Secret": SECRET, "content-type": "application/json" },
      body: fixture.testDeployRequest(SCHEMA),
    });
    const { bundle } = await published.json();
    const relay = async (proof) => {
      // As jazz-tools relays a guest: the backend credential with no
      // access, and a stand-in in the prelude's secret slot.
      const socket = await connect(mf, { "X-Jazz-Backend-Credential": SECRET });
      socket.send(
        JSON.stringify({
          peer_identity: guest.peer,
          auth: { jwt_token: proof, backend_secret: "stated-by-backend-credential" },
          local_first_audience: audience,
          bundle,
        }),
      );
      socket.send(fixture.testThinHello());
      return [socket, await socket.next()];
    };

    const [, forged] = await relay(guest.proof.slice(0, -4) + "AAAA");
    assert.ok(forged.error, JSON.stringify(forged));

    const [socket, hello] = await relay(guest.proof);
    assert.deepEqual(hello, { hello: true, heartbeat: false });
    socket.send(fixture.testThinSchema(1n, SCHEMA));
    assert.deepEqual(await socket.next(), { id: 1, ok: true });
    socket.send(fixture.testThinInsertNote(2n, "by a guest"));
    assert.deepEqual(await socket.next(), { id: 2, written: true });

    // Another identity's assignment changing leaves the guest's socket be.
    const other = await mf.dispatchFetch(
      `http://core/apps/${APP}/admin/accounts/login-or-register`,
      {
        method: "POST",
        headers: { "X-Jazz-Backend-Secret": SECRET, "content-type": "application/json" },
        body: JSON.stringify({
          identity: { issuer: "https://idp.example", subject: "someone-else" },
        }),
      },
    );
    assert.equal(other.status, 200);
    socket.send(fixture.testThinInsertNote(3n, "still a guest"));
    assert.deepEqual(await socket.next(), { id: 3, written: true });

    // Revoking the guest's identity ends its live socket.
    const revoked = await mf.dispatchFetch(`http://core/apps/${APP}/admin/accounts/revoke`, {
      method: "POST",
      headers: { "X-Jazz-Admin-Secret": SECRET, "content-type": "application/json" },
      body: JSON.stringify({ approver: principal, target: principal }),
    });
    assert.equal(revoked.status, 204, await revoked.clone().text());
    assert.match((await socket.next()).error ?? "", /identity is not authorized/);
    await eventually(() => socket.closed(), "the guest's socket closes");
  } finally {
    await mf.dispose();
  }
});

// jazz#5553: the app's backend signing key, for its trusted backend only,
// derived from the configured core secret so every deployment and object
// restart hands out the same key.
test("hands the app's backend one signing key, derived from the core secret", async () => {
  const mf = start(undefined);
  try {
    const appId = (
      await (
        await mf.dispatchFetch("http://core/app", {
          headers: { "X-Jazz-Backend-Credential": SECRET, "X-Jazz-Backend-Access": "backend" },
        })
      ).json()
    ).appId;
    const key = (headers) =>
      mf.dispatchFetch(`http://core/apps/${APP}/admin/backend-signing-key`, { headers });
    const expected = createHmac("sha256", SECRET)
      .update(`jazz-backend-signing-v1\0${appId}`)
      .digest("base64url");
    for (const headers of [
      { "X-Jazz-Admin-Secret": SECRET },
      { "X-Jazz-Backend-Credential": SECRET, "X-Jazz-Backend-Access": "admin" },
    ]) {
      const response = await key(headers);
      assert.equal(response.status, 200);
      assert.equal(response.headers.get("cache-control"), "no-store");
      assert.deepEqual(await response.json(), { key: expected });
    }
    for (const headers of [
      {},
      { "X-Jazz-Backend-Secret": SECRET },
      { "X-Jazz-Backend-Credential": SECRET },
      { "X-Jazz-Backend-Credential": SECRET, "X-Jazz-Backend-Access": "backend" },
      { "X-Jazz-Admin-Secret": "x".repeat(40) },
    ]) {
      const response = await key(headers);
      assert.equal(response.status, 401, JSON.stringify(headers));
      assert.ok(!(await response.text()).includes(expected));
    }
  } finally {
    await mf.dispose();
  }
});

test("an encrypted app deploys to a Durable Object core, which keeps its declarations and applies the account rules", async () => {
  const persist = mkdtempSync(join(tmpdir(), "jazz-do-encrypted-"));
  const open = () =>
    new Miniflare({
      modules: true,
      scriptPath: join(here, "host-worker.mjs"),
      modulesRoot: join(here, "../.."),
      modulesRules: [
        { type: "ESModule", include: ["**/*.js", "**/*.mjs"] },
        { type: "CompiledWasm", include: ["**/*.wasm"] },
      ],
      compatibilityDate: "2026-04-01",
      durableObjectsPersist: persist,
      durableObjects: { JAZZ: { className: "JazzCore", useSQLite: true } },
      bindings: { JAZZ_CORE_SECRET: SECRET },
    });
  const admin = { "X-Jazz-Admin-Secret": SECRET, "content-type": "application/json" };
  const post = (mf, route, body) =>
    mf.dispatchFetch(`http://core/apps/${APP}/${route}`, {
      method: "POST",
      headers: route.startsWith("admin/accounts/") ? vouch : admin,
      body,
    });
  const identity = (digit) => ({
    issuer: "urn:jazz:local-first",
    subject: `${String(digit).repeat(8)}-${String(digit).repeat(4)}-4${String(digit).repeat(3)}-8${String(digit).repeat(3)}-${String(digit).repeat(12)}`,
  });
  const vouch = { "X-Jazz-Backend-Secret": SECRET, "content-type": "application/json" };
  try {
    let mf = open();
    const deployed = await post(mf, "admin/bundles", fixture.testEncryptedDeployBody(false));
    assert.equal(deployed.status, 200, await deployed.clone().text());
    const published = await deployed.json();
    assert.equal(published.changed, true);

    // The same deployment again changes nothing; one that retypes an
    // encrypted column of the deployed version is refused.
    const again = await post(mf, "admin/bundles", fixture.testEncryptedDeployBody(false));
    assert.equal((await again.json()).changed, false);
    const retyped = await post(mf, "admin/bundles", fixture.testEncryptedDeployBody(true));
    assert.equal(retyped.status, 422);
    assert.match((await retyped.json()).error, /deployed with other encryption declarations/);

    // A device account founded for another audience is refused by an
    // encrypting app; one in the app's own namespace is founded.
    const foreign = await post(
      mf,
      "admin/accounts/found-local-first",
      JSON.stringify({ identity: identity(1), audience: "https://other.example" }),
    );
    assert.equal(foreign.status, 400);
    assert.match(await foreign.text(), /its own app id only/);
    const own = await post(
      mf,
      "admin/accounts/found-local-first",
      JSON.stringify({ identity: identity(2) }),
    );
    assert.equal(own.status, 200, await own.clone().text());
    await mf.dispose();

    // After a restart the declarations are still kept.
    mf = open();
    const restarted = await post(mf, "admin/bundles", fixture.testEncryptedDeployBody(true));
    assert.equal(restarted.status, 422);
    assert.equal(
      (await (await post(mf, "admin/bundles", fixture.testEncryptedDeployBody(false))).json())
        .changed,
      false,
    );
    await mf.dispose();
  } finally {
    rmSync(persist, { recursive: true, force: true });
  }
});

// An encrypting app's system tables over a session's socket, under the
// policies Jazz derives for them:
//
//   alice ──device request──► written
//   alice ──device keys (her own request's)──► written
//   mallory ──device request──► written
//   mallory ──device keys naming alice's request──► refused
test("an encrypting app's system tables take a session's own writes over its socket and refuse another's", async () => {
  const mf = new Miniflare({
    modules: true,
    scriptPath: join(here, "host-worker.mjs"),
    modulesRoot: join(here, "../.."),
    modulesRules: [
      { type: "ESModule", include: ["**/*.js", "**/*.mjs"] },
      { type: "CompiledWasm", include: ["**/*.wasm"] },
    ],
    compatibilityDate: "2026-04-01",
    durableObjects: { JAZZ: { className: "JazzCore", useSQLite: true } },
    bindings: { JAZZ_CORE_SECRET: SECRET },
  });
  try {
    const body = fixture.testEncryptedDeployBody(false);
    const deployed = await mf.dispatchFetch(`http://core/apps/${APP}/admin/bundles`, {
      method: "POST",
      headers: { "X-Jazz-Admin-Secret": SECRET, "content-type": "application/json" },
      body,
    });
    assert.equal(deployed.status, 200, await deployed.clone().text());
    const { bundle } = await deployed.json();
    // These device accounts sign in with Ed25519 alone (their backend states
    // them, publishing no key): keep accepting that, as an app keeping older
    // clients does, before a first sign-in decides a new app's "refuse".
    const staged = await mf.dispatchFetch(
      `http://core/apps/${APP}/admin/accounts/device-account-settings`,
      {
        method: "POST",
        headers: { "X-Jazz-Admin-Secret": SECRET, "content-type": "application/json" },
        body: JSON.stringify({ classicalKeys: "accept" }),
      },
    );
    assert.equal(staged.status, 200, await staged.clone().text());
    const { appId } = await (
      await mf.dispatchFetch("http://core/app", {
        headers: { "X-Jazz-Backend-Credential": SECRET, "X-Jazz-Backend-Access": "backend" },
      })
    ).json();
    const { schemas, targetSchemaHash } = JSON.parse(body);
    const schema = JSON.stringify(schemas.find((entry) => entry.hash === targetSchemaHash).schema);

    // A device account of the app's own namespace, relayed by the backend
    // as jazz-tools relays a local-first user, past its Hello and schema.
    const session = async (seed) => {
      const guest = JSON.parse(
        fixture.testGuest(seed, appId, BigInt(Math.floor(Date.now() / 1000))),
      );
      const socket = await connect(mf, { "X-Jazz-Backend-Credential": SECRET });
      socket.send(
        JSON.stringify({
          peer_identity: guest.peer,
          auth: { jwt_token: guest.proof, backend_secret: "stated-by-backend-credential" },
          local_first_audience: appId,
          bundle,
        }),
      );
      socket.send(fixture.testThinHello());
      assert.deepEqual(await socket.next(), { hello: true, heartbeat: false });
      socket.send(fixture.testThinSchema(1n, schema));
      assert.deepEqual(await socket.next(), { id: 1, ok: true });
      return socket;
    };
    const alice = await session(3);
    const mallory = await session(4);

    const device = new Uint8Array(16).fill(0xd1);
    const keys = {
      publicKey: [1, 2, 3],
      mechanism: "m",
      version: 1,
      signingPublicKey: [4, 5, 6],
      signingMechanism: "s",
      signingVersion: 1,
    };
    const insert = (socket, id, table, row, cells) =>
      socket.send(fixture.testThinInsertRow(id, table, row, JSON.stringify(cells)));

    insert(alice, 2n, "__e2ee_device_requests", device, { ...keys, nonceCommitment: [7] });
    assert.deepEqual(await alice.next(), { id: 2, written: true });
    const deviceId = { uuid: "d1d1d1d1-d1d1-d1d1-d1d1-d1d1d1d1d1d1" };
    insert(alice, 3n, "__e2ee_device_keys", new Uint8Array(16).fill(0xa1), { deviceId, ...keys });
    assert.deepEqual(await alice.next(), { id: 3, written: true });

    // mallory's session writes its own request, but may not publish keys
    // for alice's.
    insert(mallory, 2n, "__e2ee_device_requests", new Uint8Array(16).fill(0xd2), {
      ...keys,
      nonceCommitment: [8],
    });
    assert.deepEqual(await mallory.next(), { id: 2, written: true });
    insert(mallory, 3n, "__e2ee_device_keys", new Uint8Array(16).fill(0xb1), { deviceId, ...keys });
    const refused = await mallory.next();
    assert.equal(refused.id, 3);
    assert.match(
      refused.error ?? "",
      /INSERT policy denied the new row in `__e2ee_device_keys`/,
      JSON.stringify(refused),
    );

    alice.close();
    mallory.close();
  } finally {
    await mf.dispose();
  }
});
