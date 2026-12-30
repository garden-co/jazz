import { afterEach, describe, expect, it } from "vitest";
import { generateAuthSecret, type Db } from "../../src/index.js";
import type { TestPermissionsFile } from "../../src/testing/test-app.js";
import {
  TestCleanup,
  createBrowserTestDb,
  uniqueDbName,
  waitForCondition,
  withTimeout,
} from "./support.js";
import { app, type Org } from "./apps/include-subscriptions/jazz.generated.js";
import permissions from "./apps/include-subscriptions/jazz.permissions.json";
import {
  deploy,
  getJazzServerInfo,
  jazzAppUser,
  jazzAppUserUrl,
  loginAtJazzAppUser,
  signUpAtJazzApp,
  startJazzApp,
} from "./testing-server.js";

// The app (apps/include-subscriptions): orgs, their todos, user checks and
// check notes, every table open to every user.
type OrgWithDeepIncludes = Org & {
  todosViaOrg?: Array<{
    id: string;
    title?: string;
    user_checksViaTodo?: Array<{
      id: string;
      check_notesViaUser_check?: Array<{ id: string; body: string }>;
    }>;
  }>;
};

const ctx = new TestCleanup();

afterEach(async () => {
  await ctx.cleanup();
});

describe("websocket include subscriptions", () => {
  /**
   * A client may attach several independently bound strict-global reads after an
   * authority has accepted a serializable transaction. Each attachment
   * needs its own current authority receipt; one must not strand the others.
   *
   * owner ──serializable todo──► server
   * observer ──three Global attachments──► server ──current receipts──► observer
   */
  it("covers concurrent global queries attached after a serializable commit", async () => {
    const {
      appId,
      serverUrl: coreUrl,
      adminSecret,
    } = await getJazzServerInfo(uniqueDbName("serializable-then-global-coverage"));
    const serverUrl = await publishSchemaAndPermissions(appId, coreUrl, adminSecret, permissions);

    const sharedSecret = generateAuthSecret();
    const owner = await openDb(
      appId,
      serverUrl,
      adminSecret,
      "serializable-then-global-owner",
      sharedSecret,
    );
    const observer = await openDb(
      appId,
      serverUrl,
      adminSecret,
      "serializable-then-global-observer",
      sharedSecret,
    );
    await ensureNativeRuntimeAdapterReady(owner);
    await ensureNativeRuntimeAdapterReady(observer);

    const org = await owner.insert(app.orgs, { name: "North" }).wait({ tier: "global" });
    expect(await observer.all(app.orgs.where({ id: org.id }), { tier: "remote" })).toMatchObject([
      { id: org.id },
    ]);
    const write = await owner.serializableTransaction((transaction) => {
      const todo = transaction.insert(app.todos, { title: "Ship", org_id: org.id });
      const check = transaction.insert(app.user_checks, { org_id: org.id, todo_id: todo.id });
      const note = transaction.insert(app.check_notes, {
        body: "ready",
        org_id: org.id,
        user_check_id: check.id,
      });
      return { todo, check, note };
    });
    const { todo, check, note } = await withTimeout(
      write.wait(),
      15_000,
      "serializable transaction did not reach the authority",
    );

    let subscribedTodoIds: string[] = [];
    ctx.trackSubscription(
      observer.subscribe(
        app.todos.where({ org_id: org.id }),
        (rows) => {
          subscribedTodoIds = rows.map((row) => row.id);
        },
        { tier: "remote" },
      ),
    );
    let cancelledUpdates = 0;
    const cancelBeforeOpening = observer.subscribe(
      app.user_checks.where({ todo_id: todo.id }),
      () => {
        cancelledUpdates += 1;
      },
      { tier: "remote" },
    );
    cancelBeforeOpening();

    const [todos, checks, notes] = await withTimeout(
      Promise.all([
        observer.all(app.todos.where({ org_id: org.id }), { tier: "remote" }),
        observer.all(app.user_checks.where({ todo_id: todo.id }), { tier: "remote" }),
        observer.all(app.check_notes.where({ user_check_id: check.id }), { tier: "remote" }),
      ]),
      20_000,
      "concurrent strict-global query coverage did not settle",
    );
    await waitForCondition(
      async () => subscribedTodoIds.includes(todo.id),
      10_000,
      "overlapping subscription admission did not settle",
    );
    expect(cancelledUpdates).toBe(0);
    expect(todos.map((row) => row.id)).toEqual([todo.id]);
    expect(checks.map((row) => ({ id: row.id, todoId: row.todo_id }))).toEqual([
      { id: check.id, todoId: todo.id },
    ]);
    expect(notes.map((row) => ({ id: row.id, checkId: row.user_check_id }))).toEqual([
      { id: note.id, checkId: check.id },
    ]);
  }, 45_000);

  it("delivers depth-3 reverse include material from client A to client B subscribe", async () => {
    const {
      appId,
      serverUrl: coreUrl,
      adminSecret,
    } = await getJazzServerInfo(uniqueDbName("include-subscriptions"));
    const serverUrl = await publishSchemaAndPermissions(appId, coreUrl, adminSecret, permissions);

    const sharedSecret = generateAuthSecret();
    const dbA = await openDb(
      appId,
      serverUrl,
      adminSecret,
      "include-subscriptions-a",
      sharedSecret,
    );
    const dbB = await openDb(
      appId,
      serverUrl,
      adminSecret,
      "include-subscriptions-b",
      sharedSecret,
    );
    await ensureNativeRuntimeAdapterReady(dbA);
    await ensureNativeRuntimeAdapterReady(dbB);

    const snapshots: OrgWithDeepIncludes[][] = [];
    const selectedIncludeQuery = app.orgs
      .include({
        todosViaOrg: app.todos.select("title").include({
          user_checksViaTodo: { check_notesViaUser_check: true },
        }),
      })
      .requireIncludes();
    const unsubscribe = ctx.trackSubscription(
      dbB.subscribe(
        selectedIncludeQuery,
        (rows) => {
          snapshots.push(rows as OrgWithDeepIncludes[]);
        },
        { tier: "remote" },
      ),
    );
    await waitForCondition(
      async () => snapshots.length > 0,
      10_000,
      "client B subscribe did not produce an initial snapshot",
    );
    expect(snapshots).toEqual([[]]);

    const org = await withTimeout(
      dbA.insert(app.orgs, { name: "Acme" }).wait({ tier: "global" }),
      10_000,
      "client A org insert did not reach the server",
    );
    const todo = await withTimeout(
      dbA.insert(app.todos, { title: "ship it", org_id: org.id }).wait({ tier: "global" }),
      10_000,
      "client A todo insert did not reach the server",
    );
    const userCheck = await withTimeout(
      dbA.insert(app.user_checks, { org_id: org.id, todo_id: todo.id }).wait({ tier: "global" }),
      10_000,
      "client A user_check insert did not reach the server",
    );

    const note = await withTimeout(
      dbA
        .insert(app.check_notes, {
          body: "looks good",
          org_id: org.id,
          user_check_id: userCheck.id,
        })
        .wait({ tier: "global" }),
      10_000,
      "client A check_note insert did not reach the server",
    );

    await waitForCondition(
      async () =>
        snapshots.some(
          (rows) =>
            includesNote(rows, org.id, todo.id, userCheck.id, note.id) &&
            hasProjectedTodo(rows, org.id, todo.id, "ship it"),
        ),
      15_000,
      `client B subscribe received client A's projected depth-3 reverse include; snapshots=${JSON.stringify(
        snapshots.slice(-3),
      )}`,
    );
    expect(
      snapshots.filter(
        (rows) =>
          includesNote(rows, org.id, todo.id, userCheck.id, note.id) &&
          hasProjectedTodo(rows, org.id, todo.id, "ship it"),
      ),
    ).toHaveLength(1);

    await withTimeout(
      dbA.update(app.todos, todo.id, { title: "ship it again" }).wait({ tier: "global" }),
      10_000,
      "client A todo update did not reach the server",
    );

    await waitForCondition(
      async () =>
        snapshots.some((rows) => hasProjectedTodo(rows, org.id, todo.id, "ship it again")),
      15_000,
      `client B subscribe received projected client A todo update; snapshots=${JSON.stringify(
        snapshots.slice(-3),
      )}`,
    );
    expect(
      snapshots.filter((rows) => hasProjectedTodo(rows, org.id, todo.id, "ship it again")),
    ).toHaveLength(1);

    unsubscribe();
    expect(
      snapshots.some((rows) => includesNote(rows, org.id, todo.id, userCheck.id, note.id)),
    ).toBe(true);
    expect(snapshots.some((rows) => hasProjectedTodo(rows, org.id, todo.id, "ship it again"))).toBe(
      true,
    );
  }, 60_000);

  it("keeps overlapping forward-include carriers canonical after a live global insert", async () => {
    const {
      appId,
      serverUrl: coreUrl,
      adminSecret,
    } = await getJazzServerInfo(uniqueDbName("overlapping-forward-include-carriers"));
    const serverUrl = await publishSchemaAndPermissions(appId, coreUrl, adminSecret, permissions);

    const sharedSecret = generateAuthSecret();
    const authority = await openDb(
      appId,
      serverUrl,
      adminSecret,
      "overlapping-forward-include-authority",
      sharedSecret,
    );
    const browser = await openDb(
      appId,
      serverUrl,
      adminSecret,
      "overlapping-forward-include-browser",
      sharedSecret,
    );
    await ensureNativeRuntimeAdapterReady(authority);
    await ensureNativeRuntimeAdapterReady(browser);

    const org = await authority
      .insert(app.orgs, { name: "overlap parent" })
      .wait({ tier: "global" });
    const todo = await authority
      .insert(app.todos, { title: "unrelated browser read", org_id: org.id })
      .wait({ tier: "global" });
    const userCheck = await authority
      .insert(app.user_checks, { org_id: org.id, todo_id: todo.id })
      .wait({ tier: "global" });

    const includingSnapshots: Array<
      Array<{ id: string; org?: { id: string }; user_check?: { id: string } }>
    > = [];
    const refFilteredSnapshots: Array<Array<{ id: string }>> = [];
    const including = ctx.trackSubscription(
      browser.subscribe(
        app.check_notes
          .where({ org_id: org.id })
          .include({ org: true, user_check: true })
          .requireIncludes(),
        (rows) => includingSnapshots.push(rows as (typeof includingSnapshots)[number]),
        { tier: "remote" },
      ),
    );
    const refFiltered = ctx.trackSubscription(
      browser.subscribe(
        app.check_notes.where({ user_check_id: userCheck.id }),
        (rows) => refFilteredSnapshots.push(rows as (typeof refFilteredSnapshots)[number]),
        { tier: "remote" },
      ),
    );
    await waitForCondition(
      async () => includingSnapshots.length > 0 && refFilteredSnapshots.length > 0,
      10_000,
      "fresh browser replica did not hydrate both overlapping subscriptions",
    );
    await new Promise<void>((resolve) => setTimeout(resolve, 500));

    const note = await withTimeout(
      authority
        .insert(app.check_notes, {
          body: "live authoritative overlap",
          org_id: org.id,
          user_check_id: userCheck.id,
        })
        .wait({ tier: "global" }),
      10_000,
      "authoritative insert did not settle globally",
    );
    await waitForCondition(
      async () =>
        includingSnapshots.some(
          (rows) =>
            rows.length === 1 &&
            rows[0]?.id === note.id &&
            rows[0]?.org?.id === org.id &&
            rows[0]?.user_check?.id === userCheck.id,
        ) && refFilteredSnapshots.some((rows) => rows.length === 1 && rows[0]?.id === note.id),
      15_000,
      `overlapping include/ref carriers did not project the live row exactly once; including=${JSON.stringify(
        includingSnapshots.slice(-4),
      )}; refFiltered=${JSON.stringify(refFilteredSnapshots.slice(-4))}`,
    );

    expect(
      includingSnapshots.filter((rows) => rows.length === 1 && rows[0]?.id === note.id),
    ).toHaveLength(1);
    expect(
      refFilteredSnapshots.filter((rows) => rows.length === 1 && rows[0]?.id === note.id),
    ).toHaveLength(1);
    including();
    refFiltered();
  }, 60_000);

  // The comparison with a claim the user doesn't have is false, wherever in
  // the permission it stands: the related rows it doesn't open are left out,
  // and the read answers.
  it("reads related rows whose permission ends with a claim the user lacks", async () => {
    const core = await getJazzServerInfo(uniqueDbName("include-missing-claim"));
    const read = "title = 'open' or session.claims.editor = true or session.claims.admin = true";
    const restricted = {
      ...permissions,
      tables: { ...permissions.tables, todos: { ...permissions.tables.todos, read } },
    };
    await deploy({ ...core, app, permissions: restricted });
    const backend = await startJazzApp(core, { schema: app, permissions: restricted });
    const open = async (user: string, claims: Record<string, unknown>) =>
      ctx.track(
        await createBrowserTestDb({
          ...(await jazzAppUser(backend, user, claims)),
          driver: { type: "persistent", dbName: uniqueDbName(user) },
        }),
      );
    const editor = await open("editor", { editor: true });
    const org = await editor.insert(app.orgs, { name: "Acme" }).wait({ tier: "global" });
    const add = (title: string) =>
      editor.insert(app.todos, { title, org_id: org.id }).wait({ tier: "global" });
    await add("open");
    await add("draft");

    const query = app.orgs.include({ todosViaOrg: true });
    const titles = (rows: OrgWithDeepIncludes[]) =>
      rows.flatMap((row) => (row.todosViaOrg ?? []).map((todo) => todo.title)).sort();
    const lives: Array<{ shown: () => string; opened: string[]; user: string }> = [];
    for (const [user, claims, readable] of [
      ["no-claim", {}, ["open"]],
      ["false-claim", { editor: false }, ["open"]],
      ["true-claim", { editor: true }, ["draft", "open"]],
    ] as const) {
      const db = await open(user, claims);
      const rows = await withTimeout(
        db.all(query, { tier: "remote" }),
        15_000,
        `${user}: the one-time read did not answer`,
      );
      expect(titles(rows as OrgWithDeepIncludes[]), user).toEqual(readable);
      let shown = "nothing";
      ctx.trackSubscription(
        db.subscribe(
          query,
          (rows) => {
            shown = titles(rows as OrgWithDeepIncludes[]).join();
          },
          { tier: "remote" },
        ),
      );
      await waitForCondition(
        async () => shown === readable.join(),
        10_000,
        `${user}: the live read did not open`,
      );
      lives.push({ shown: () => shown, opened: [...readable, "open"], user });
    }
    await add("open");
    for (const { shown, opened, user } of lives) {
      await waitForCondition(
        async () => shown() === [...opened].sort().join(),
        10_000,
        `${user}: the live read did not follow`,
      );
    }
  }, 90_000);

  /**
   * first tab (no claim) ──┐
   *                        ├──► one shared worker ──► server
   * next tab (editor) ─────┘
   */
  it.each([
    ["with the first tab open", false],
    ["with the first tab closed", true],
  ])(
    "reads, follows and saves in a tab opened after the user's claims changed, %s",
    async (_, closed) => {
      const core = await getJazzServerInfo(uniqueDbName("include-changed-claims"));
      const read = "title = 'open' or session.claims.editor = true";
      const restricted = {
        ...permissions,
        tables: {
          ...permissions.tables,
          todos: { ...permissions.tables.todos, read },
        },
      };
      await deploy({ ...core, app, permissions: restricted });
      const backend = await startJazzApp(core, {
        schema: app,
        permissions: restricted,
      });
      const serverUrl = await jazzAppUserUrl(backend, "member", {});
      const dbName = uniqueDbName("include-changed-claims");
      const openTab = async () =>
        ctx.track(
          await createBrowserTestDb({
            appId: backend.appId,
            serverUrl,
            account: await loginAtJazzAppUser(backend.appId, serverUrl),
            driver: { type: "persistent", dbName },
          }),
        );
      const query = app.orgs.include({ todosViaOrg: true });
      const titles = (rows: OrgWithDeepIncludes[]) =>
        rows
          .flatMap((row) => (row.todosViaOrg ?? []).map((todo) => todo.title))
          .sort()
          .join();
      const follow = (db: Db) => {
        let shown = "nothing";
        ctx.trackSubscription(
          db.subscribe(query, (rows) => {
            shown = titles(rows as OrgWithDeepIncludes[]);
          }),
        );
        return (want: string, tab: string) =>
          waitForCondition(async () => shown === want, 15_000, `${tab} tab's list: not ${want}`);
      };

      const editor = ctx.track(
        await createBrowserTestDb({
          ...(await jazzAppUser(backend, "editor", { editor: true })),
          driver: { type: "persistent", dbName: uniqueDbName("include-changed-claims-editor") },
        }),
      );
      const org = await editor.insert(app.orgs, { name: "Acme" }).wait({ tier: "global" });
      const add = (db: Db, title: string) => db.insert(app.todos, { title, org_id: org.id });
      await add(editor, "open").wait({ tier: "global" });
      await add(editor, "draft").wait({ tier: "global" });
      const first = await openTab();
      await follow(first)("open", "first");

      await signUpAtJazzApp(backend, serverUrl, "member", { editor: true });
      const waiting = add(first, "from-first");
      await waiting.wait({ tier: "local" });
      const next = await openTab();
      const shows = follow(next);
      const saved = add(next, "from-next");
      if (closed) {
        await saved.wait({ tier: "local" });
        await first.shutdown();
      }
      await withTimeout(
        saved.wait({ tier: "global" }),
        15_000,
        "The next tab's save did not settle",
      );
      const all = "draft,from-first,from-next,open";
      await shows(all, "next");
      const rows = await withTimeout(
        next.all(query, { tier: "remote" }),
        15_000,
        "The next tab's one-time read did not answer",
      );
      expect(titles(rows as OrgWithDeepIncludes[])).toBe(all);
      if (closed) return;
      await waiting.wait({ tier: "global" });
      await add(first, "later").wait({ tier: "global" });
      await shows("draft,from-first,from-next,later,open", "next");
    },
    90_000,
  );
});

async function openDb(
  appId: string,
  serverUrl: string,
  _adminSecret: string,
  label: string,
  secret: string,
): Promise<Db> {
  return ctx.track(
    await createBrowserTestDb({
      appId,
      serverUrl,
      secret,
      driver: { type: "persistent", dbName: uniqueDbName(label) },
    }),
  );
}

async function publishSchemaAndPermissions(
  appId: string,
  serverUrl: string,
  adminSecret: string,
  permissions: TestPermissionsFile,
): Promise<string> {
  const core = { appId, serverUrl, adminSecret };
  await deploy({ ...core, app, permissions: permissions });
  // Clients sync through the app's backend; return its URL.
  return (await startJazzApp(core, { schema: app, permissions })).serverUrl;
}

function includesNote(
  rows: OrgWithDeepIncludes[],
  orgId: string,
  todoId: string,
  userCheckId: string,
  noteId: string,
): boolean {
  return rows.some(
    (org) =>
      org.id === orgId &&
      Array.isArray(org.todosViaOrg) &&
      org.todosViaOrg.some(
        (todo) =>
          todo.id === todoId &&
          Array.isArray(todo.user_checksViaTodo) &&
          todo.user_checksViaTodo.some(
            (userCheck) =>
              userCheck.id === userCheckId &&
              Array.isArray(userCheck.check_notesViaUser_check) &&
              userCheck.check_notesViaUser_check.some((note) => note.id === noteId),
          ),
      ),
  );
}

function hasProjectedTodo(
  rows: OrgWithDeepIncludes[],
  orgId: string,
  todoId: string,
  title: string,
): boolean {
  return rows.some((org) => {
    if (org.id !== orgId) return false;
    if (!Array.isArray(org.todosViaOrg)) return false;
    const todo = org.todosViaOrg.find((candidate) => candidate.id === todoId);
    return (
      todo?.title === title &&
      !("org_id" in todo) &&
      !("org" in todo) &&
      Array.isArray(todo.user_checksViaTodo)
    );
  });
}

async function ensureNativeRuntimeAdapterReady(db: Db): Promise<void> {
  (db as unknown as { getClient(schema: unknown): unknown }).getClient(app.wasmSchema);
}
