/// <reference types="vite/client" />

/**
 * Browser integration tests for the SharedWorker + IndexedDB runtime.
 *
 * Runs in a real Chromium browser via @vitest/browser + playwright.
 * Uses real jazz-wasm, a real SharedWorker, and real IndexedDB storage.
 *
 * Server sync tests use a real jazz-tools server spawned by global-setup.
 *
 * Part 2 of the bridge suite: local and server sync, subscriptions,
 * transaction identities and write rejection. See worker-bridge.test.ts.
 */

import { describe, it, expect, vi } from "vitest";
import {
  createBrowserTestDb as createDb,
  acquireBrowserTestAccount,
  createSyncedDb,
  sleep,
  uniqueDbName,
  waitForCondition,
  withTimeout,
} from "./support.js";
import { createDb as createPublicDb } from "../../src/runtime/default-create-db.js";
import { generateAuthSecret } from "../../src/runtime/auth-secret-store.js";
import { createJazzServerTransportControl, jazzAppUser, jazzCore } from "./testing-server.js";
import { type BrowserInspectorControlRequest } from "../../src/runtime/native-runtime/browser-worker-protocol.js";
import {
  listWorkerContexts,
  listWorkerLifecycle,
  app,
  projects,
  todos,
  Todo,
  maintainedIndexedApp,
  maintainedIndexedTodos,
  MaintainedIndexedTodo,
  transactionIdentityApp,
  transactionIdentityPermissions,
  readOnlyPermissions,
  recoveryTerminalPermissions,
  allTodos,
  todosByProject,
  waitForTodos,
  publishSyncServerSchemaAndPermissions,
  publishPermissionsForServer,
  useSharedWorkerBridgeHarness,
} from "./worker-bridge-harness.js";

describe("SharedWorker bridge with IndexedDB", () => {
  const { ctx, track, trackSubscription, untrack, shutdownDbAndWorker } =
    useSharedWorkerBridgeHarness();

  it("reopens the local database in the browser after server invalidation and restarts live queries", async () => {
    const server = await publishSyncServerSchemaAndPermissions("reset-client-dbs");
    const db = await createSyncedDb(ctx, "reset-client-dbs", generateAuthSecret(), server);
    const snapshots: string[][] = [];
    trackSubscription(
      db.subscribe(allTodos, (rows) => snapshots.push(rows.map((row) => row.title).sort())),
    );
    await db.insert(todos, { title: "kept", done: false }).wait({ tier: "global" });
    await db.disconnect();
    await db.insert(todos, { title: "offline", done: false }).wait({ tier: "local" });
    await waitForCondition(
      async () => snapshots.at(-1)?.includes("offline") === true,
      5000,
      "offline edit is visible",
    );
    const core = jazzCore(server);
    const response = await fetch(`${core.serverUrl}/apps/${core.appId}/admin/client-dbs/reset`, {
      method: "POST",
      headers: { "X-Jazz-Admin-Secret": core.adminSecret },
    });
    expect(response.status).toBe(200);
    await db.reconnect();
    await waitForCondition(
      async () => snapshots.at(-1)?.join(",") === "kept",
      15000,
      "live query reopens with server rows",
    );
    await db.insert(todos, { title: "after", done: false }).wait({ tier: "global" });
    await waitForCondition(
      async () => snapshots.at(-1)?.join(",") === "after,kept",
      5000,
      "new writes reach the original listener",
    );
    expect((await db.all(todos, { tier: "remote" })).map((row) => row.title).sort()).toEqual([
      "after",
      "kept",
    ]);
  }, 30000);

  it("uploads concurrent large values through persistent browser storage", async () => {
    const server = await publishSyncServerSchemaAndPermissions("pending-large-values");
    const db = await createSyncedDb(ctx, "pending-large-values", generateAuthSecret(), server);
    await db.insert(todos, { title: "warmup", done: false }).wait({ tier: "global" });
    const bodies = ["a".repeat(512 * 1024), "b".repeat(512 * 1024)];
    const writes = bodies.map((title) => db.insert(todos, { title, done: false }));
    await withTimeout(
      Promise.all(writes.map((write) => write.wait({ tier: "global" }))),
      30_000,
      "both large browser writes settle",
    );
    const rows = await db.all(todos, { tier: "remote" });
    for (const title of bodies) expect(rows.some((row) => row.title === title)).toBe(true);
  }, 60_000);

  // -------------------------------------------------------------------------
  // 5. Durable insert resolves at local tier
  // -------------------------------------------------------------------------

  it("insert resolves when local acks", async () => {
    const db = track(
      await createDb({
        appId: "test-app",
        driver: { type: "persistent", dbName: uniqueDbName("with-ack") },
      }),
    );

    // insert("local") should resolve once the worker persistence has it
    const result = db.insert(todos, { title: "Durable", done: false });
    await result.wait({ tier: "local" });
  });

  // -------------------------------------------------------------------------
  // 6. Subscription through worker bridge
  // -------------------------------------------------------------------------

  it("subscriptions fire on insert", async () => {
    const db = track(
      await createDb({
        appId: "test-app",
        driver: { type: "persistent", dbName: uniqueDbName("subscribe") },
      }),
    );

    const received: Todo[][] = [];

    const unsub = trackSubscription(
      db.subscribe(allTodos, (rows) => {
        received.push(rows);
      }),
    );

    db.insert(todos, { title: "Observed", done: false });

    // Wait for subscription to fire
    await waitForCondition(
      async () => received.some((r) => r.length > 0),
      3000,
      "Subscription should fire after insert",
    );

    const last = received[received.length - 1];
    expect(last.length).toBe(1);
    expect(last[0].title).toBe("Observed");

    unsub();
  });

  it("posts a local write's frame to the worker before a render its listeners queued", async () => {
    const db = track(
      await createDb({
        appId: "test-app",
        driver: { type: "persistent", dbName: uniqueDbName("frame-before-render") },
      }),
    );
    const log: string[] = [];
    let rendersQueued = 0;
    const unsub = trackSubscription(
      db.subscribe(allTodos, (rows) => {
        if (!rows.some((row) => row.title === "Sent before render")) return;
        rendersQueued += 1;
        // Like React's useSyncExternalStore: the listener queues a long
        // synchronous render as a microtask.
        queueMicrotask(() => {
          log.push("render start");
          const until = performance.now() + 200;
          while (performance.now() < until) {
            // a long synchronous render
          }
          log.push("render end");
        });
      }),
    );
    await db.insert(todos, { title: "warmup", done: false }).wait({ tier: "local" });
    await sleep(50);

    const postMessage = MessagePort.prototype.postMessage;
    MessagePort.prototype.postMessage = function (
      this: MessagePort,
      ...args: Parameters<MessagePort["postMessage"]>
    ) {
      if ((args[0] as { type?: unknown } | null)?.type === "frames") log.push("frames");
      return postMessage.apply(this, args);
    } as MessagePort["postMessage"];
    try {
      db.insert(todos, { title: "Sent before render", done: false });
      await waitForCondition(
        async () => log.includes("render end") && log.includes("frames"),
        5000,
        "the write is rendered and posted to the worker",
      );
    } finally {
      MessagePort.prototype.postMessage = postMessage;
    }
    expect(rendersQueued).toBeGreaterThan(0);
    expect(log.indexOf("frames")).toBeLessThan(log.indexOf("render start"));
    unsub();
  });

  it("subscriptions fire when using queries with filters", async () => {
    const db = track(
      await createDb({
        appId: "test-app",
        driver: { type: "persistent", dbName: uniqueDbName("subscribe") },
      }),
    );

    const received: Todo[][] = [];

    const {
      value: { id: projectId },
    } = db.insert(projects, { name: "Observed Project" });
    const unsub = trackSubscription(
      db.subscribe(todosByProject(projectId), (rows) => {
        received.push(rows);
      }),
    );

    db.insert(todos, { title: "Observed", done: false, projectId });
    const {
      value: { id: anotherProjectId },
    } = db.insert(projects, { name: "Ignored Project" });
    db.insert(todos, {
      title: "Not observed",
      done: false,
      projectId: anotherProjectId,
    });

    // Wait for subscription to fire
    await waitForCondition(
      async () => received.some((r) => r.length > 0),
      3000,
      "Subscription should fire after insert",
    );

    const last = received[received.length - 1];
    expect(last.length).toBe(1);
    expect(last[0].title).toBe("Observed");

    unsub();
  });

  it("maintains an IndexedDB-backed equality window across a tombstone", async () => {
    const db = track(
      await createDb({
        appId: "test-app",
        driver: {
          type: "persistent",
          dbName: uniqueDbName("maintained-equality-window-tombstone"),
        },
      }),
    );
    const openWindow = app.todos.where({ done: false }).orderBy("title", "asc").limit(2);
    const snapshots: Todo[][] = [];
    const unsubscribe = trackSubscription(
      db.subscribe(openWindow, (rows) => snapshots.push(rows), { tier: "local-first" }),
    );

    const alpha = await db.insert(todos, { title: "alpha", done: false }).wait({ tier: "local" });
    await db.insert(todos, { title: "bravo", done: false }).wait({ tier: "local" });
    await db.insert(todos, { title: "charlie", done: false }).wait({ tier: "local" });

    await waitForCondition(
      async () =>
        snapshots.some((rows) => rows.map((row) => row.title).join(",") === "alpha,bravo"),
      8_000,
      "maintained equality query should retain its ordered local window",
    );

    await db.delete(todos, alpha.id).wait({ tier: "local" });
    await waitForCondition(
      async () =>
        snapshots.some((rows) => rows.map((row) => row.title).join(",") === "bravo,charlie"),
      8_000,
      "tombstoning the first window member should promote the next equality match",
    );
    expect((await db.all(openWindow, { tier: "local-first" })).map((row) => row.title)).toEqual([
      "bravo",
      "charlie",
    ]);
    unsubscribe();
  });

  it("tiered subscriptions gate the first callback until the worker's settled snapshot content is local", async () => {
    const syncServer = await publishSyncServerSchemaAndPermissions("subscribe-global-gated");
    const sharedLocalAuthToken = generateAuthSecret();
    const seeder = track(
      await createDb({
        appId: syncServer.appId,
        driver: {
          type: "persistent",
          dbName: uniqueDbName("subscribe-global-gated-seeder"),
        },
        serverUrl: syncServer.serverUrl,
        secret: sharedLocalAuthToken,
      }),
    );

    const {
      value: { id: projectId },
    } = seeder.insert(projects, { name: `server-project-${Date.now()}` });
    await seeder.all(app.projects.where({ id: projectId }), { tier: "remote" });

    const expectedTitles: string[] = [];
    for (let i = 0; i < 12; i += 1) {
      const title = `server-seeded-${i}`;
      expectedTitles.push(title);
      await seeder.insert(todos, { title, done: i % 2 === 0, projectId }).wait({ tier: "global" });
    }
    await seeder.shutdown();
    ctx.untrack(seeder);

    const fresh = track(
      await createDb({
        appId: syncServer.appId,
        driver: {
          type: "persistent",
          dbName: uniqueDbName("subscribe-global-gated-fresh"),
        },
        serverUrl: syncServer.serverUrl,
        secret: sharedLocalAuthToken,
      }),
    );
    const snapshots: Todo[][] = [];
    const unsubscribe = trackSubscription(
      fresh.subscribe(
        todosByProject(projectId),
        (rows) => {
          snapshots.push(rows);
        },
        { tier: "remote" },
      ),
    );

    await waitForCondition(
      async () => snapshots.some((snapshot) => snapshot.length === expectedTitles.length),
      15000,
      "global tier subscription should deliver the settled snapshot",
    );

    const firstSnapshot = snapshots[0];
    expect(firstSnapshot).toHaveLength(expectedTitles.length);
    expect(firstSnapshot.map((row) => row.title).sort()).toEqual([...expectedTitles].sort());

    unsubscribe();
  }, 90000);

  /**
   * The browser worker uses the same maintained indexed source as native
   * subscriptions.  A fresh remote reader must hydrate its settled snapshot,
   * keep an empty intersected equality source live for its first insert, and
   * apply enter/leave changes when either equality changes.
   *
   * writer ──global write──► server ──settled indexed source──► fresh worker
   *                                                         └──► subscription
   */
  it("maintains indexed remote subscriptions through IndexedDB worker hydration", async () => {
    const syncServer = await publishSyncServerSchemaAndPermissions(
      "maintained-indexed-worker-hydration",
      undefined,
      maintainedIndexedApp.wasmSchema,
    );
    const sharedLocalAuthToken = generateAuthSecret();
    const writer = track(
      await createDb({
        appId: syncServer.appId,
        driver: {
          type: "persistent",
          dbName: uniqueDbName("maintained-indexed-worker-writer"),
        },
        serverUrl: syncServer.serverUrl,
        secret: sharedLocalAuthToken,
      }),
    );
    const seededTitle = `indexed-seeded-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
    const seededFirst = await writer
      .insert(maintainedIndexedTodos, { title: seededTitle, done: false })
      .wait({ tier: "global" });
    const seededSecond = await writer
      .insert(maintainedIndexedTodos, { title: seededTitle, done: false })
      .wait({ tier: "global" });
    const expectedSeededIds = [seededFirst.id, seededSecond.id].sort();

    const fresh = track(
      await createDb({
        appId: syncServer.appId,
        driver: {
          type: "persistent",
          dbName: uniqueDbName("maintained-indexed-worker-fresh"),
        },
        serverUrl: syncServer.serverUrl,
        secret: sharedLocalAuthToken,
      }),
    );

    const settledSnapshots: MaintainedIndexedTodo[][] = [];
    const stopSettled = trackSubscription(
      fresh.subscribe(
        maintainedIndexedTodos.where({ title: seededTitle, done: false }),
        (rows) => settledSnapshots.push(rows),
        { tier: "remote" },
      ),
    );
    await waitForCondition(
      async () => settledSnapshots.length > 0,
      15_000,
      "fresh IndexedDB worker must receive an authoritative settled indexed snapshot",
    );
    // The first global callback is authoritative, not merely nonempty: a
    // partial hydration that delivers either matching row is a failure.
    expect(settledSnapshots[0]).toHaveLength(2);
    expect(settledSnapshots[0]?.map((row) => row.id).sort()).toEqual(expectedSeededIds);
    expect(settledSnapshots[0]?.every((row) => row.title === seededTitle && !row.done)).toBe(true);
    // Keep the opening live long enough to catch a duplicated, partial, or
    // stale settled snapshot before retiring this subscription.
    await sleep(500);
    expect(settledSnapshots).toHaveLength(1);
    stopSettled();

    const emptyTitle = `indexed-empty-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
    const emptySnapshots: MaintainedIndexedTodo[][] = [];
    const stopEmpty = trackSubscription(
      fresh.subscribe(
        maintainedIndexedTodos.where({ title: emptyTitle, done: false }),
        (rows) => emptySnapshots.push(rows),
        {
          tier: "remote",
        },
      ),
    );
    await waitForCondition(
      async () => emptySnapshots.some((rows) => rows.length === 0),
      15_000,
      "empty intersected equality source must settle before its first matching insert",
    );
    await writer
      .insert(maintainedIndexedTodos, { title: emptyTitle, done: false })
      .wait({ tier: "global" });
    await waitForCondition(
      async () =>
        emptySnapshots.some(
          (rows) => rows.length === 1 && rows[0]?.title === emptyTitle && rows[0]?.done === false,
        ),
      15_000,
      "first matching remote insert must enter an initially empty indexed subscription",
    );
    await sleep(500);
    expect(
      emptySnapshots.filter(
        (rows) => rows.length === 1 && rows[0]?.title === emptyTitle && rows[0]?.done === false,
      ),
    ).toHaveLength(1);
    stopEmpty();

    const transitionTitle = `indexed-transition-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
    const transition = await writer
      .insert(maintainedIndexedTodos, { title: transitionTitle, done: true })
      .wait({ tier: "global" });
    const transitionSnapshots: MaintainedIndexedTodo[][] = [];
    const stopTransition = trackSubscription(
      fresh.subscribe(
        maintainedIndexedTodos.where({ title: transitionTitle, done: false }),
        (rows) => transitionSnapshots.push(rows),
        { tier: "remote" },
      ),
    );
    const matchingTransition = { id: transition.id, title: transitionTitle, done: false };
    const expectedTransitionSnapshots: { id: string; title: string; done: boolean }[][] = [];
    const assertTransitionSnapshots = () => {
      expect(
        transitionSnapshots.map((rows) => rows.map(({ id, title, done }) => ({ id, title, done }))),
      ).toEqual(expectedTransitionSnapshots);
    };
    const awaitTransitionSnapshot = async (
      cursor: number,
      expectedRows: { id: string; title: string; done: boolean }[],
      message: string,
    ) => {
      await waitForCondition(async () => transitionSnapshots.length > cursor, 15_000, message);
      expectedTransitionSnapshots.push(expectedRows);
      assertTransitionSnapshots();
    };
    await awaitTransitionSnapshot(
      0,
      [],
      "non-matching indexed row must not appear in the initial intersected snapshot",
    );
    let transitionCursor = transitionSnapshots.length;
    await writer
      .update(maintainedIndexedTodos, transition.id, { done: false })
      .wait({ tier: "global" });
    await awaitTransitionSnapshot(
      transitionCursor,
      [matchingTransition],
      "changing an indexed equality must enter the remote maintained subscription",
    );
    transitionCursor = transitionSnapshots.length;
    await writer
      .update(maintainedIndexedTodos, transition.id, { title: `${transitionTitle}-outside` })
      .wait({ tier: "global" });
    await awaitTransitionSnapshot(
      transitionCursor,
      [],
      "changing title equality must leave the remote maintained subscription",
    );
    transitionCursor = transitionSnapshots.length;
    await writer
      .update(maintainedIndexedTodos, transition.id, { title: transitionTitle })
      .wait({ tier: "global" });
    await awaitTransitionSnapshot(
      transitionCursor,
      [matchingTransition],
      "restoring title equality must re-enter the remote maintained subscription",
    );
    transitionCursor = transitionSnapshots.length;
    await writer
      .update(maintainedIndexedTodos, transition.id, { done: true })
      .wait({ tier: "global" });
    await awaitTransitionSnapshot(
      transitionCursor,
      [],
      "changing done equality back must leave the remote maintained subscription",
    );
    await sleep(500);
    assertTransitionSnapshots();
    stopTransition();
  }, 120000);

  it("delivers an initial scoped subscription snapshot after seeding many synced rows", async () => {
    const sharedLocalAuthToken = generateAuthSecret();
    const syncServer = await publishSyncServerSchemaAndPermissions("subscribe-initial-snapshot");
    const db = await createSyncedDb(
      ctx,
      "subscribe-initial-snapshot",
      sharedLocalAuthToken,
      syncServer,
    );

    const insertedIds: string[] = [];
    for (let i = 0; i < 120; i += 1) {
      const { id } = await db
        .insert(todos, { title: `seeded-${i}`, done: i % 2 === 0 })
        .wait({ tier: "local" });
      insertedIds.push(id);
    }

    const targetId = insertedIds[0];
    const received: Todo[][] = [];
    const unsub = trackSubscription(
      db.subscribe(todos.where({ id: targetId }), (rows) => {
        received.push(rows);
      }),
    );

    await waitForCondition(
      async () =>
        received.some((rows) => rows.length === 1 && rows[0]?.id === targetId && rows[0]?.title),
      8000,
      "Seeded synced row should appear in initial scoped subscription snapshot",
    );

    const last = received[received.length - 1];
    expect(last).toHaveLength(1);
    expect(last[0].id).toBe(targetId);
    expect(last[0].title).toBe("seeded-0");

    unsub();
  }, 60000);

  it("delivers an initial scoped subscription snapshot for backend-signed-in synced rows", async () => {
    const backend = await publishSyncServerSchemaAndPermissions("subscribe-initial-backend");
    const db = track(
      await createDb({
        ...(await jazzAppUser(backend, "subscribe-initial-backend")),
        driver: {
          type: "persistent",
          dbName: uniqueDbName("subscribe-initial-backend"),
        },
      }),
    );

    const insertedIds: string[] = [];
    for (let i = 0; i < 120; i += 1) {
      const { id } = await db
        .insert(todos, { title: `seeded-backend-${i}`, done: i % 2 === 0 })
        .wait({ tier: "local" });
      insertedIds.push(id);
    }

    const targetId = insertedIds[0];
    const received: Todo[][] = [];
    const unsub = trackSubscription(
      db.subscribe(todos.where({ id: targetId }), (rows) => {
        received.push(rows);
      }),
    );

    await waitForCondition(
      async () =>
        received.some((rows) => rows.length === 1 && rows[0]?.id === targetId && rows[0]?.title),
      8000,
      "Backend-signed-in seeded row should appear in initial scoped subscription snapshot",
    );

    const last = received[received.length - 1];
    expect(last).toHaveLength(1);
    expect(last[0].id).toBe(targetId);
    expect(last[0].title).toBe("seeded-backend-0");

    unsub();
  }, 60000);

  // -------------------------------------------------------------------------
  // 7. Server sync through worker
  // -------------------------------------------------------------------------

  it("propagates synced row from client A to client B", async () => {
    const syncServer = await publishSyncServerSchemaAndPermissions("sync-a-to-b");
    const sharedLocalAuthToken = generateAuthSecret();
    const dbA = await createSyncedDb(ctx, "sync-a", sharedLocalAuthToken, syncServer);
    const dbB = await createSyncedDb(ctx, "sync-b", sharedLocalAuthToken, syncServer);

    const title = `sync-a-to-b-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
    await withTimeout(
      dbA.insert(todos, { title, done: false }).wait({ tier: "local" }),
      10000,
      "A insert(worker) did not resolve",
    );

    const rowsOnB = await waitForTodos(
      dbB,
      (rows) => rows.some((row) => row.title === title),
      "A -> B propagation",
      20000,
    );
    expect(rowsOnB.some((row) => row.title === title)).toBe(true);
  }, 60000);

  it("propagates synced row from client B to client A", async () => {
    const syncServer = await publishSyncServerSchemaAndPermissions("sync-b-to-a");
    const sharedLocalAuthToken = generateAuthSecret();
    const dbA = await createSyncedDb(ctx, "sync-a-reverse", sharedLocalAuthToken, syncServer);
    const dbB = await createSyncedDb(ctx, "sync-b-reverse", sharedLocalAuthToken, syncServer);

    const title = `sync-b-to-a-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
    await withTimeout(
      dbB.insert(todos, { title, done: true }).wait({ tier: "local" }),
      10000,
      "B insert(worker) did not resolve",
    );

    const rowsOnA = await waitForTodos(
      dbA,
      (rows) => rows.some((row) => row.title === title),
      "B -> A propagation",
      20000,
    );
    expect(rowsOnA.some((row) => row.title === title)).toBe(true);
  }, 60000);

  /**
   * Two fresh foreground runtimes can share a persistent worker. Each runtime
   * starts with an empty HLC register, so their first writes must not alias
   * one transaction identity when the browser gives both writes the same
   * millisecond.
   *
   * alice tab A ──insert project────────────► shared worker ──► server
   * alice tab B ──insert large branch doc───► shared worker ──► server
   */
  it("prevents foreground transaction identity aliasing in one millisecond", async () => {
    const syncServer = await publishSyncServerSchemaAndPermissions(
      "distinct-client-tx-ids",
      transactionIdentityPermissions,
      transactionIdentityApp.wasmSchema,
    );
    const secret = generateAuthSecret();
    const dbName = uniqueDbName("distinct-client-tx-ids");
    const config = {
      appId: syncServer.appId,
      serverUrl: syncServer.serverUrl,
      secret,
      driver: { type: "persistent" as const, dbName },
      schema: transactionIdentityApp,
    };
    const first = track(await createDb(config));
    const second = track(await createDb(config));
    const fixedNow = Date.now();
    const now = vi.spyOn(Date, "now").mockReturnValue(fixedNow);
    const { project, document } = (() => {
      try {
        const project = first.insert(transactionIdentityApp.projects, {
          name: "shared-worker project",
        });
        const document = second.insert(
          transactionIdentityApp.documents,
          {
            branch: "main",
            title: "first title",
            projectId: project.value.id,
            body: "large browser value ".repeat(20_000),
          },
          { branch: "main" },
        );
        return { project, document };
      } finally {
        now.mockRestore();
      }
    })();
    const projectTxId = await project.txId;
    const documentTxId = await document.txId;
    expect(documentTxId).not.toBe(projectTxId);
    await withTimeout(
      Promise.all([project.wait({ tier: "global" }), document.wait({ tier: "global" })]),
      20_000,
      "aliased foreground transactions did not both settle globally",
    );
  }, 60_000);

  /**
   * Two independent browser storage replicas can intentionally share every
   * logical input (app, schema, server, author, and first-write clock). Their
   * `dbName` is the physical-storage locator only, so each opens a separate
   * SharedWorker + Wasm + IndexedDB realm and must receive a distinct durable
   * replica node. The public TxIds are therefore distinct even at one fixed
   * first-write clock, both settle, and each replica can be reopened.
   */
  it("keeps public transaction identities distinct across physical browser replicas", async () => {
    const syncServer = await publishSyncServerSchemaAndPermissions(
      "distinct-physical-replica-tx-ids",
      transactionIdentityPermissions,
      transactionIdentityApp.wasmSchema,
    );
    const secret = generateAuthSecret();
    const firstName = uniqueDbName("physical-replica-a");
    const secondName = uniqueDbName("physical-replica-b");
    const config = (dbName: string) => ({
      appId: syncServer.appId,
      serverUrl: syncServer.serverUrl,
      secret,
      driver: { type: "persistent" as const, dbName },
      schema: transactionIdentityApp,
    });
    const [first, second] = await Promise.all([
      createDb(config(firstName)),
      createDb(config(secondName)),
    ]);
    track(first);
    track(second);

    const fixedNow = Date.now();
    const now = vi.spyOn(Date, "now").mockReturnValue(fixedNow);
    const { firstWrite, secondWrite } = (() => {
      try {
        return {
          firstWrite: first.insert(transactionIdentityApp.projects, {
            name: "physical replica a project",
          }),
          secondWrite: second.insert(transactionIdentityApp.projects, {
            name: "physical replica b project",
          }),
        };
      } finally {
        now.mockRestore();
      }
    })();
    const [firstTxId, secondTxId] = await Promise.all([firstWrite.txId, secondWrite.txId]);
    expect(firstTxId).not.toBe(secondTxId);
    await withTimeout(
      Promise.all([firstWrite.wait({ tier: "global" }), secondWrite.wait({ tier: "global" })]),
      20_000,
      "physical-replica writes did not both settle globally",
    );

    await first.shutdown();
    await second.shutdown();
    untrack(first);
    untrack(second);
    const [reopenedFirst, reopenedSecond] = await Promise.all([
      createDb(config(firstName)),
      createDb(config(secondName)),
    ]);
    track(reopenedFirst);
    track(reopenedSecond);
    await expect(
      reopenedFirst.all(transactionIdentityApp.projects, { tier: "local-first" }),
    ).resolves.toEqual(
      expect.arrayContaining([expect.objectContaining({ id: firstWrite.value.id })]),
    );
    await expect(
      reopenedSecond.all(transactionIdentityApp.projects, { tier: "local-first" }),
    ).resolves.toEqual(
      expect.arrayContaining([expect.objectContaining({ id: secondWrite.value.id })]),
    );
  }, 60_000);

  it("resolves insert wait at global tier through the worker bridge", async () => {
    const syncServer = await publishSyncServerSchemaAndPermissions("sync-wait-edge");
    const sharedLocalAuthToken = generateAuthSecret();
    const db = await createSyncedDb(ctx, "sync-wait-edge", sharedLocalAuthToken, syncServer);

    const title = `wait-edge-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
    const inserted = db.insert(todos, { title, done: false });
    const { value: insertedTodo } = inserted;

    await withTimeout(
      inserted.wait({ tier: "global" }),
      10000,
      "insert wait(global) did not resolve",
    );

    expect(insertedTodo.id).toBeTruthy();
    expect(insertedTodo.title).toBe(title);

    const rowsAtGlobal = await waitForTodos(
      db,
      (rows) => rows.some((row) => row.id === insertedTodo.id && row.title === title),
      "insert wait(global) row becomes queryable at global tier",
      20000,
      "remote",
    );
    expect(rowsAtGlobal.some((row) => row.id === insertedTodo.id)).toBe(true);
  }, 60000);

  it("rejects backend credentials through the SharedWorker relay", async () => {
    const syncServer = await publishSyncServerSchemaAndPermissions(
      "sync-admin-write-authority",
      readOnlyPermissions,
    );
    // A browser worker is a persistent client runtime, never a trusted
    // backend. Keeping backend credentials out of it avoids handing a
    // privileged capability to browser storage or worker ports.
    await expect(
      createPublicDb({
        appId: syncServer.appId,
        serverUrl: syncServer.serverUrl,
        adminSecret: syncServer.adminSecret,
        driver: {
          type: "persistent",
          dbName: uniqueDbName("sync-admin-write-authority"),
        },
        schema: app,
      } as never),
    ).rejects.toThrow("account_handle_required");
  });

  it("server permissions check rejects client optimistic insert - wait notification", async () => {
    const syncServer = await publishSyncServerSchemaAndPermissions(
      "sync-wait-edge",
      readOnlyPermissions,
    );

    const sharedLocalAuthToken = generateAuthSecret();
    const db = await createSyncedDb(ctx, "sync-wait-edge", sharedLocalAuthToken, syncServer);

    const insertResult = db.insert(todos, { title: "Rejected", done: false });
    const txId = await insertResult.txId;
    await expect(insertResult.wait({ tier: "global" })).rejects.toMatchObject({
      name: "PersistedWriteRejectedError",
      transactionId: txId,
      code: "permission_denied",
    });

    const todosAfterRevert = await db.all(allTodos, { tier: "local-first" });
    expect(todosAfterRevert.length).toBe(0);
  });

  /**
   * 1. Two in-memory `Db`s attach to the same persistent browser worker.
   * 2. One DB inserts a row.
   * 3. The other DB receives the optimistic row through its subscription.
   * 4. The server rejects the transaction.
   * 5. The persistent worker rolls back.
   * 6. The writer DB rolls back.
   * 7. The other in-memory DB rolls back as well.
   */
  it("rejected write from one live peer reverts every attached peer", async () => {
    const syncServer = await publishSyncServerSchemaAndPermissions(
      "sync-cross-peer-rejection",
      readOnlyPermissions,
    );
    const secret = generateAuthSecret();
    const dbName = uniqueDbName("sync-cross-peer-rejection");
    const config = {
      appId: syncServer.appId,
      serverUrl: syncServer.serverUrl,
      secret,
      driver: { type: "persistent" as const, dbName },
      schema: app,
    };
    // Both `Db`s attach to the same persistent worker
    const appPeer = track(await createDb(config));
    const writerPeer = track(await createDb(config));

    await Promise.all([
      appPeer.all(allTodos, { tier: "remote" }),
      writerPeer.all(allTodos, { tier: "remote" }),
    ]);
    // Disconnect from server so both in-memory `Db`s receive the optimistic insert
    // before the server rejection
    await appPeer.disconnect();

    const rejected = writerPeer.insert(todos, {
      title: "Rejected from the other peer",
      done: false,
    });
    await rejected.wait({ tier: "local" });
    await waitForCondition(
      async () => (await appPeer.all(allTodos, { tier: "local-first" })).length === 1,
      5000,
      "non-originating app peer should observe the optimistic insert",
    );

    await appPeer.reconnect();
    await expect(rejected.wait({ tier: "global" })).rejects.toMatchObject({
      name: "PersistedWriteRejectedError",
      code: "permission_denied",
    });
    expect(await writerPeer.all(allTodos, { tier: "local-first" })).toEqual([]);
    expect(await appPeer.all(allTodos, { tier: "remote" })).toEqual([]);
    await waitForCondition(
      async () => (await appPeer.all(allTodos, { tier: "local-first" })).length === 0,
      5000,
      "non-originating app peer should receive the rejection rollback",
    );
  });

  it("server permissions check rejects client optimistic insert - onMutationError notification", async () => {
    const syncServer = await publishSyncServerSchemaAndPermissions(
      "sync-wait-edge",
      readOnlyPermissions,
    );

    const sharedLocalAuthToken = generateAuthSecret();
    const db = await createSyncedDb(ctx, "sync-wait-edge", sharedLocalAuthToken, syncServer);

    const mutationErrorSpy = vi.fn();
    db.onMutationError(mutationErrorSpy);

    const insertResult = db.insert(todos, { title: "Rejected", done: false });
    const txId = await insertResult.txId;
    try {
      await waitForCondition(
        async () => mutationErrorSpy.mock.calls.length > 0,
        5000,
        "onMutationError handler should be called",
      );
    } catch (error) {
      console.error("[mutation notification failure]", {
        transactionAllocated: txId !== undefined,
        callbackCount: mutationErrorSpy.mock.calls.length,
      });
      // #2677: Read the existing redacted ledger only after failure. A global-tier wait
      // would consume rejection handling and change the behavior under test.
      const inspection = (async () => {
        const port = await db.openInspectorControlPort();
        port.start();
        try {
          return await withTimeout(listWorkerLifecycle(port), 1000, "worker lifecycle reply");
        } finally {
          port.postMessage({ type: "close" } satisfies BrowserInspectorControlRequest);
          port.close();
        }
      })();
      try {
        console.error(
          "[mutation notification worker lifecycle]",
          await withTimeout(inspection, 1500, "worker lifecycle inspection"),
        );
      } catch (diagnosticError) {
        console.error("[mutation notification inspection unavailable]", String(diagnosticError));
      }
      throw error;
    }
    expect(mutationErrorSpy).toHaveBeenCalledWith({
      code: "permission_denied",
      reason: "Write rejected by server authorization",
      detail: "INSERT policy denied the new row in `todos`",
      rows: [{ table: "todos", id: insertResult.value.id }],
      handled: false,
      transaction: {
        transactionId: txId,
        kind: "mergeable",
        sealed: true,
        latestSettlement: {
          kind: "rejected",
          transactionId: txId,
          code: "permission_denied",
          reason: "Write rejected by server authorization",
        },
      },
    });
    expect(mutationErrorSpy).toHaveBeenCalledTimes(1);

    const todosAfterRevert = await db.all(allTodos, { tier: "local-first" });
    expect(todosAfterRevert.length).toBe(0);
  });

  it("tells onMutationError of a refusal that comes after its wait timed out", async () => {
    const syncServer = await publishSyncServerSchemaAndPermissions(
      "sync-late-refusal",
      readOnlyPermissions,
    );
    const db = await createSyncedDb(ctx, "sync-late-refusal", generateAuthSecret(), syncServer);
    const mutationErrorSpy = vi.fn();
    db.onMutationError(mutationErrorSpy);
    await db.all(allTodos, { tier: "remote" });

    await db.disconnect();
    const inserted = db.insert(todos, { title: "Rejected late", done: false });
    await expect(inserted.wait({ tier: "global", timeoutMs: 200 })).rejects.not.toMatchObject({
      name: "PersistedWriteRejectedError",
    });
    expect(mutationErrorSpy).not.toHaveBeenCalled();
    await db.reconnect();

    await waitForCondition(
      async () => mutationErrorSpy.mock.calls.length > 0,
      5000,
      "the late refusal should reach onMutationError",
    );
    expect(mutationErrorSpy).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({
        code: "permission_denied",
        handled: false,
        rows: [{ table: "todos", id: inserted.value.id }],
      }),
    );
  });

  it("wait() prevents onMutationError handler from firing", async () => {
    const syncServer = await publishSyncServerSchemaAndPermissions(
      "sync-wait-edge",
      readOnlyPermissions,
    );

    const sharedLocalAuthToken = generateAuthSecret();
    const db = await createSyncedDb(ctx, "sync-wait-edge", sharedLocalAuthToken, syncServer);

    const mutationErrorSpy = vi.fn();
    db.onMutationError(mutationErrorSpy);

    const insertResult = db.insert(todos, { title: "Rejected", done: false });
    await expect(insertResult.wait({ tier: "global" })).rejects.toMatchObject({
      name: "PersistedWriteRejectedError",
      transactionId: insertResult.txId,
      code: "permission_denied",
    });
    expect(mutationErrorSpy).not.toHaveBeenCalled();
  });

  it("does not send a live rejection to a runtime attached after its originating peer closes", async () => {
    const syncServer = await publishSyncServerSchemaAndPermissions(
      "sync-on-mutation-error-restart",
    );

    const dbName = uniqueDbName("sync-on-mutation-error-restart");
    const account = await acquireBrowserTestAccount({
      appId: syncServer.appId,
      serverUrl: syncServer.serverUrl,
      key: dbName,
    });
    const createPersistentDb = (serverUrl?: string) =>
      createDb({
        appId: syncServer.appId,
        driver: { type: "persistent" as const, dbName },
        serverUrl,
        account,
      });

    const dbBeforeRestart = track(await createPersistentDb(syncServer.serverUrl));
    const durableControl = dbBeforeRestart.insert(todos, {
      title: "Durable control across rejection restart",
      done: false,
    });
    await durableControl.wait({ tier: "global" });
    await publishPermissionsForServer(syncServer, readOnlyPermissions);

    const mutationErrorSpy = vi.fn();
    dbBeforeRestart.onMutationError(mutationErrorSpy);

    const insertResult = dbBeforeRestart.insert(todos, {
      title: "Rejected across restart",
      done: false,
    });
    const txId = await insertResult.txId;

    await waitForCondition(
      async () => mutationErrorSpy.mock.calls.length > 0,
      5000,
      "onMutationError handler should receive rejection before restart",
    );
    expect(mutationErrorSpy).toHaveBeenCalledWith({
      code: "permission_denied",
      reason: "Write rejected by server authorization",
      detail: "INSERT policy denied the new row in `todos`",
      rows: [{ table: "todos", id: insertResult.value.id }],
      handled: false,
      transaction: {
        transactionId: txId,
        kind: "mergeable",
        sealed: true,
        latestSettlement: {
          kind: "rejected",
          transactionId: txId,
          code: "permission_denied",
          reason: "Write rejected by server authorization",
        },
      },
    });

    const inspectorControl = await dbBeforeRestart.openInspectorControlPort();
    inspectorControl.start();
    const [initialContext] = await listWorkerContexts(inspectorControl);
    expect(initialContext).toBeDefined();
    // Persistent browser roots are scoped by the auth session. Inspector
    // contexts deliberately report that physical name, not the caller's raw
    // driver.dbName; retain it only as an opaque same-root handle across the
    // worker restart below.
    const workerDbName = initialContext!.dbName;
    try {
      await shutdownDbAndWorker(dbBeforeRestart, inspectorControl);

      const dbAfterAcknowledgement = track(await createPersistentDb(undefined));
      const replayAfterAckSpy = vi.fn();
      dbAfterAcknowledgement.onMutationError(replayAfterAckSpy);
      expect(await dbAfterAcknowledgement.all(allTodos, { tier: "local-first" })).toEqual([
        durableControl.value,
      ]);
      const secondInspectorControl = await dbAfterAcknowledgement.openInspectorControlPort();
      secondInspectorControl.start();
      const [secondContext] = (await listWorkerContexts(secondInspectorControl)).filter(
        (context) => context.dbName === workerDbName,
      );
      expect(secondContext?.workerRealmId).not.toBe(initialContext?.workerRealmId);
      // The destroyed worker context rehydrated the settled local view, but the
      // original tab's application notification is not a backlog for a later tab.
      await sleep(500);
      expect(replayAfterAckSpy).not.toHaveBeenCalled();

      await shutdownDbAndWorker(dbAfterAcknowledgement, secondInspectorControl);

      const dbAfterSecondRestart = track(await createPersistentDb(undefined));
      expect(await dbAfterSecondRestart.all(allTodos, { tier: "local-first" })).toEqual([
        durableControl.value,
      ]);
      const thirdInspectorControl = await dbAfterSecondRestart.openInspectorControlPort();
      thirdInspectorControl.start();
      const [thirdContext] = (await listWorkerContexts(thirdInspectorControl)).filter(
        (context) => context.dbName === workerDbName,
      );
      expect(thirdContext?.workerRealmId).not.toBe(secondContext?.workerRealmId);
      thirdInspectorControl.postMessage({
        type: "close",
      } satisfies BrowserInspectorControlRequest);
    } finally {
      inspectorControl.postMessage({ type: "close" } satisfies BrowserInspectorControlRequest);
    }
  });

  // alpha.60 adopter pass V3: an update made offline under permissions that
  // allowed it, uploaded after the deployment tightened them, is refused;
  // the writer hears of it and the row returns to the accepted version.
  it("reports an offline update a tightened deployment refuses", async () => {
    const syncServer = await publishSyncServerSchemaAndPermissions("offline-update-tightened");
    const dbName = uniqueDbName("offline-update-tightened");
    const account = await acquireBrowserTestAccount({
      appId: syncServer.appId,
      serverUrl: syncServer.serverUrl,
      key: dbName,
    });
    const openDb = (serverUrl?: string) =>
      createDb({
        appId: syncServer.appId,
        driver: { type: "persistent" as const, dbName },
        serverUrl,
        account,
      });

    const online = track(await openDb(syncServer.serverUrl));
    const row = online.insert(todos, { title: "accepted", done: false });
    await row.wait({ tier: "global" });
    const inspector = await online.openInspectorControlPort();
    inspector.start();
    await shutdownDbAndWorker(online, inspector);

    // Offline: the update is allowed by the permissions this client knows.
    const offline = track(await openDb(undefined));
    expect((await offline.all(allTodos, { tier: "local-first" })).length).toBe(1);
    await offline.update(todos, row.value.id, { title: "offline edit" }).wait({ tier: "local" });
    const offlineInspector = await offline.openInspectorControlPort();
    offlineInspector.start();
    await shutdownDbAndWorker(offline, offlineInspector);

    // The deployment comes back with updates forbidden.
    const tightened = await publishPermissionsForServer(syncServer, readOnlyPermissions);
    const reconnected = track(await openDb(tightened.serverUrl));
    const errors = vi.fn();
    reconnected.onMutationError(errors);
    await reconnected.all(allTodos, { tier: "remote" });

    await waitForCondition(
      () => errors.mock.calls.length > 0,
      10_000,
      `the refused offline update reaches onMutationError (sync status ${JSON.stringify(
        reconnected.getSyncStatus(),
      )})`,
    );
    expect(errors.mock.calls[0]![0]).toMatchObject({ code: "permission_denied" });
    await waitForCondition(
      async () =>
        (await reconnected.all(allTodos, { tier: "local-first" }))
          .map((todo) => todo.title)
          .join() === "accepted",
      5000,
      "the row returns to its accepted version",
    );
  });

  // The same with the tab open throughout, as the adopter saw it: the
  // backend goes down, the update is made, the backend comes back tightened
  // at the address the tab knows.
  it("reports an offline update a tightened deployment refuses to a tab open throughout", async () => {
    const syncServer = await publishSyncServerSchemaAndPermissions("offline-update-open-tab");
    const control = await createJazzServerTransportControl(syncServer.serverUrl);
    try {
      const dbName = uniqueDbName("offline-update-open-tab");
      const account = await acquireBrowserTestAccount({
        appId: syncServer.appId,
        serverUrl: control.url,
        key: dbName,
      });
      const db = track(
        await createDb({
          appId: syncServer.appId,
          driver: { type: "persistent" as const, dbName },
          serverUrl: control.url,
          account,
        }),
      );
      const errors = vi.fn();
      db.onMutationError(errors);
      const row = db.insert(todos, { title: "accepted", done: false });
      await row.wait({ tier: "global" });

      await control.down();
      await db.update(todos, row.value.id, { title: "offline edit" }).wait({ tier: "local" });
      const later = db.update(todos, row.value.id, { title: "second offline edit" });
      const laterOutcome = later.wait({ tier: "global" }).then(
        () => "accepted",
        (error: unknown) => error,
      );

      const tightened = await publishPermissionsForServer(syncServer, readOnlyPermissions);
      await control.up(tightened.serverUrl);

      await waitForCondition(
        async () => errors.mock.calls.length > 0,
        20_000,
        "the refused offline edit reaches onMutationError",
      );
      expect(errors.mock.calls[0]![0]).toMatchObject({ code: "permission_denied" });
      const outcome = await withTimeout(
        laterOutcome,
        10_000,
        "the later edit's global wait settles",
      );
      expect(String(outcome)).toMatch(/permission denied/i);
      await waitForCondition(
        async () =>
          (await db.all(allTodos, { tier: "local-first" })).map((todo) => todo.title).join() ===
          "accepted",
        5000,
        "the row returns to its accepted version",
      );
      // The refusal of the edit waited for only locally reaches the
      // listener once; the later edit's refusal went to its global wait.
      await sleep(500);
      expect(errors).toHaveBeenCalledTimes(1);
    } finally {
      await control.stop();
    }
  }, 60_000);

  it("delivers a rejection to a runtime attached while the worker rehydrates", async () => {
    const syncServer = await publishSyncServerSchemaAndPermissions(
      "sync-on-mutation-error-undelivered-restart",
      readOnlyPermissions,
    );

    const dbName = uniqueDbName("sync-on-mutation-error-undelivered-restart");
    const account = await acquireBrowserTestAccount({
      appId: syncServer.appId,
      serverUrl: syncServer.serverUrl,
      key: dbName,
    });
    const createPersistentDb = (serverUrl?: string) =>
      createDb({
        appId: syncServer.appId,
        driver: { type: "persistent" as const, dbName },
        serverUrl,
        account,
      });

    const dbBeforeRestart = track(await createPersistentDb(undefined));
    const insertResult = dbBeforeRestart.insert(todos, {
      title: "Rejected replayed after restart",
      done: false,
    });
    await withTimeout(
      insertResult.wait({ tier: "local" }),
      5000,
      "pending rejected insert should be durably recorded locally before restart",
    );

    const inspectorBeforeRestart = await dbBeforeRestart.openInspectorControlPort();
    inspectorBeforeRestart.start();
    const [contextBeforeRestart] = await listWorkerContexts(inspectorBeforeRestart);
    expect(contextBeforeRestart).toBeDefined();
    const workerDbName = contextBeforeRestart!.dbName;
    await shutdownDbAndWorker(dbBeforeRestart, inspectorBeforeRestart);

    const dbAfterRestart = track(await createPersistentDb(syncServer.serverUrl));
    const replayAfterRestartSpy = vi.fn();
    dbAfterRestart.onMutationError(replayAfterRestartSpy);

    // Run a query to set up the runtime
    await dbAfterRestart.all(allTodos, { tier: "remote" });
    const inspectorAfterRestart = await dbAfterRestart.openInspectorControlPort();
    inspectorAfterRestart.start();
    const [contextAfterRestart] = (await listWorkerContexts(inspectorAfterRestart)).filter(
      (context) => context.dbName === workerDbName,
    );
    expect(contextAfterRestart?.workerRealmId).not.toBe(contextBeforeRestart?.workerRealmId);

    await waitForCondition(
      async () => (await dbAfterRestart.all(allTodos, { tier: "local-first" })).length === 0,
      5000,
      "rejected transaction should not rehydrate into the restarted local view",
    );
    // This runtime is already attached when the restored worker receives the
    // settlement, so it is a live notification rather than unsupported
    // cross-lifecycle toast continuity. A later runtime still only observes
    // the reconciled row state below.
    await waitForCondition(
      () => replayAfterRestartSpy.mock.calls.length === 1,
      5000,
      "attached runtime should receive the restored worker's live rejection",
    );

    await shutdownDbAndWorker(dbAfterRestart, inspectorAfterRestart);

    const dbAfterSecondRestart = track(await createPersistentDb(undefined));
    expect(await dbAfterSecondRestart.all(allTodos, { tier: "local-first" })).toEqual([]);
    const inspectorAfterSecondRestart = await dbAfterSecondRestart.openInspectorControlPort();
    inspectorAfterSecondRestart.start();
    const [contextAfterSecondRestart] = (
      await listWorkerContexts(inspectorAfterSecondRestart)
    ).filter((context) => context.dbName === workerDbName);
    expect(contextAfterSecondRestart?.workerRealmId).not.toBe(contextAfterRestart?.workerRealmId);
    inspectorAfterSecondRestart.postMessage({
      type: "close",
    } satisfies BrowserInspectorControlRequest);
  });

  /**
   * Physical browser receipt for the complete identity/recovery path. The
   * first `createDb` acquires a foreground lease; after its SharedWorker ends,
   * a successor lease attaches to the reopened durable replica. The recovered
   * relay must route each former foreground terminal exactly once: rejection
   * is one live callback, acceptance is one normal Global row.
   */
  it("settles recovered accepted and rejected foreground writes exactly once", async () => {
    const syncServer = await publishSyncServerSchemaAndPermissions(
      "sync-recovery-terminal-pair",
      recoveryTerminalPermissions,
    );
    const dbName = uniqueDbName("sync-recovery-terminal-pair");
    const account = await acquireBrowserTestAccount({
      appId: syncServer.appId,
      serverUrl: syncServer.serverUrl,
      key: dbName,
    });
    const createPersistentDb = (serverUrl?: string) =>
      createDb({
        appId: syncServer.appId,
        driver: { type: "persistent" as const, dbName },
        serverUrl,
        account,
      });

    const first = track(await createPersistentDb(undefined));
    const accepted = first.insert(todos, {
      title: "accepted after worker restart",
      done: false,
    });
    const rejected = first.insert(todos, {
      title: "rejected after worker restart",
      done: true,
    });
    const rejectedTxId = await rejected.txId;
    await withTimeout(
      Promise.all([accepted.wait({ tier: "local" }), rejected.wait({ tier: "local" })]),
      5000,
      "foreground writes should be durable in the worker before restart",
    );

    await shutdownDbAndWorker(first);

    const successor = track(await createPersistentDb(syncServer.serverUrl));
    const mutationErrors = vi.fn();
    successor.onMutationError(mutationErrors);
    // `createDb` is intentionally lazy. Attach the foreground runtime before
    // opening the inspector so this receipt observes the same public startup
    // path as an application's first local query.
    await successor.all(allTodos, { tier: "local-first" });

    await waitForCondition(
      async () => {
        const rows = await successor.all(allTodos, { tier: "local-first" });
        return rows.length === 1 && rows[0]?.id === accepted.value.id;
      },
      10_000,
      "recovered accepted write should settle once into the successor local view",
    );
    await waitForCondition(
      () => mutationErrors.mock.calls.length === 1,
      10_000,
      "recovered rejection should produce exactly one live successor callback",
    );
    expect(mutationErrors).toHaveBeenCalledWith(
      expect.objectContaining({
        code: "permission_denied",
        transaction: expect.objectContaining({ transactionId: rejectedTxId }),
      }),
    );

    await successor.all(allTodos, { tier: "remote" });
    await sleep(250);
    expect(mutationErrors).toHaveBeenCalledTimes(1);
    await expect(successor.all(allTodos, { tier: "local-first" })).resolves.toEqual([
      expect.objectContaining({ id: accepted.value.id, title: "accepted after worker restart" }),
    ]);

    await shutdownDbAndWorker(successor);

    const later = track(await createPersistentDb(undefined));
    const laterErrors = vi.fn();
    later.onMutationError(laterErrors);
    await expect(later.all(allTodos, { tier: "local-first" })).resolves.toEqual([
      expect.objectContaining({ id: accepted.value.id }),
    ]);
    await sleep(250);
    expect(laterErrors).not.toHaveBeenCalled();
    await later.shutdown();
    untrack(later);
  }, 60_000);
});
