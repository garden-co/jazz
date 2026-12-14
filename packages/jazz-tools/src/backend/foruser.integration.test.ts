import { randomUUID } from "node:crypto";
import { afterEach, describe, expect, it } from "vitest";
import { testApp } from "../testing/index.js";
import { createJazz, memory } from "./index.js";

// `client.forUser({ userId, claims })` on the main backend (#5500): the db
// `client.forUser(session)` gives for a request of the user's, for a backend that verified
// the user itself (an OAuth or MCP token it can revoke) and has no request.
// `authenticate` is never asked: the caller vouches for the user and the
// claims. The db is policy-scoped as that user, writes are theirs, and the
// claims are exactly those passed.

const app = testApp({
  tables: {
    todos: { columns: { title: "string", owner: "uuid" } },
    topics: { columns: { title: "string" } },
    memos: { columns: { title: "string" } },
  },
});
const permissions = {
  format: 1,
  tables: {
    todos: { read: "owner = session.user", insert: "owner = session.user" },
    topics: { read: "session.claims.role = 'editor'", insert: "session.claims.role = 'editor'" },
    memos: { read: "session.claims.org.role = 'admin'", insert: "true" },
  },
};

const cleanups: Array<() => Promise<unknown>> = [];
afterEach(async () => {
  while (cleanups.length) await cleanups.pop()!().catch(() => undefined);
});

/**
 * The app's `authenticate`: a header names the user, as an `editor`. It
 * counts its calls, so a test can tell that `forUser` never makes one.
 */
function countingAuth() {
  const calls: string[] = [];
  const authenticate = (request: Request) => {
    const userId = request.headers.get("x-test-user");
    calls.push(userId ?? "(none)");
    return userId
      ? {
          userId,
          claims: { role: "editor" },
          expiresAt: Math.floor(Date.now() / 1000) + 3600,
        }
      : null;
  };
  return { authenticate, calls };
}

async function open(
  authenticate: (request: Request) => unknown = () => null,
  { ready = true } = {},
) {
  const created = createJazz({
    app,
    permissions,
    store: memory(),
    authenticate: authenticate as never,
  });
  const jazz = ready ? await created.ready() : created;
  cleanups.push(() => jazz.close());
  const client = await jazz.createClient();
  cleanups.push(() => client.close());
  return { jazz, client };
}

const asUser = (userId: string) =>
  new Request("http://app.example/api", { headers: { "x-test-user": userId } });

const outcome = (write: { wait(options: { tier: "global" }): Promise<unknown> }) =>
  write.wait({ tier: "global" }).then(
    () => "accepted",
    (error: { code?: string; message?: string }) => error.code ?? error.message,
  );

describe("client.forUser", () => {
  it("acts as the user under their permissions, with writes attributed to them", async () => {
    const { authenticate, calls } = countingAuth();
    const { jazz, client } = await open(authenticate);
    const alice = await jazz.createAccountFor("alice");
    const bob = await jazz.createAccountFor("bob");
    const alicesRow = await client.db
      .insert(app.todos, { title: "alice's", owner: alice })
      .wait({ tier: "global" });
    const bobsRow = await client.db
      .insert(app.todos, { title: "bob's", owner: bob })
      .wait({ tier: "global" });

    const db = await client.forUser({ userId: "alice" });
    // Reads: her rows only.
    const seen = await db.all(app.todos);
    expect(seen.map((todo) => todo.id)).toEqual([alicesRow.id]);
    expect(seen.map((todo) => todo.id)).not.toContain(bobsRow.id);
    // Writes: as her, and stamped as her account.
    const written = await db
      .insert(app.todos, { title: "from an MCP tool", owner: alice })
      .wait({ tier: "global" });
    const [stamped] = await client.db.all(
      app.todos.where({ id: written.id }).select("title", "$createdBy"),
    );
    expect(stamped?.$createdBy).toMatchObject({ account: alice });
    // A write her policy refuses is refused.
    expect(await outcome(db.insert(app.todos, { title: "as bob", owner: bob }))).toBe(
      "permission_denied",
    );
    expect(await outcome(db.insert(app.todos, { title: "as no one", owner: randomUUID() }))).toBe(
      "permission_denied",
    );
    // The refusal doesn't break the db's later writes.
    expect(await outcome(db.insert(app.todos, { title: "later", owner: alice }))).toBe("accepted");

    // The same account and view `client.forUser(session)` gives for a request of hers.
    const viaRequest = await client.forUser((await jazz.sessionFor(asUser("alice")))!);
    expect((await viaRequest.all(app.todos)).map((todo) => todo.title).sort()).toEqual(
      (await db.all(app.todos)).map((todo) => todo.title).sort(),
    );
    expect(calls).toEqual(["alice"]);
  }, 60_000);

  it("never calls authenticate: the caller vouches for the user", async () => {
    const { authenticate, calls } = countingAuth();
    const { jazz, client } = await open(authenticate);
    const alice = await jazz.createAccountFor("alice");
    const db = await client.forUser({ userId: "alice" });
    expect(await outcome(db.insert(app.todos, { title: "ok", owner: alice }))).toBe("accepted");
    expect(calls).toEqual([]);

    // Even with an `authenticate` that signs everyone out, forUser acts: the
    // check is the caller's, not Jazz's.
    const signedOut = await open(() => null);
    const carol = await signedOut.jazz.createAccountFor("carol");
    await expect(signedOut.jazz.sessionFor(asUser("carol"))).resolves.toBeNull();
    const asCarol = await signedOut.client.forUser({ userId: "carol" });
    expect(await outcome(asCarol.insert(app.todos, { title: "ok", owner: carol }))).toBe(
      "accepted",
    );
  }, 60_000);

  it("passes the claims through, and only those", async () => {
    const { authenticate } = countingAuth();
    const { jazz, client } = await open(authenticate);
    await jazz.createAccountFor("alice");
    const topic = await client.db.insert(app.topics, { title: "roadmap" }).wait({ tier: "global" });

    // The policy reads `session.claims.role`.
    const editor = await client.forUser({ userId: "alice", claims: { role: "editor" } });
    expect((await editor.all(app.topics)).map((row) => row.id)).toEqual([topic.id]);
    expect(await outcome(editor.insert(app.topics, { title: "by an editor" }))).toBe("accepted");

    const viewer = await client.forUser({ userId: "alice", claims: { role: "viewer" } });
    expect(await viewer.all(app.topics)).toEqual([]);
    expect(await outcome(viewer.insert(app.topics, { title: "by a viewer" }))).toBe(
      "permission_denied",
    );

    // No claims means `{}`: not the claims `authenticate` would give her
    // (`editor`), since it isn't asked.
    const none = await client.forUser({ userId: "alice" });
    expect(await none.all(app.topics)).toEqual([]);
    const fromRequest = await client.forUser((await jazz.sessionFor(asUser("alice")))!);
    expect((await fromRequest.all(app.topics)).length).toBeGreaterThan(0);

    // The db keeps the claims it was opened with: changing the object
    // afterwards changes nothing.
    const claims: Record<string, unknown> = { role: "viewer" };
    const copied = await client.forUser({ userId: "alice", claims });
    claims.role = "editor";
    expect(await copied.all(app.topics)).toEqual([]);
    // Nested claims reach the policy, and are copied too.
    const memo = await client.db.insert(app.memos, { title: "board" }).wait({ tier: "global" });
    const admin = await client.forUser({ userId: "alice", claims: { org: { role: "admin" } } });
    expect((await admin.all(app.memos)).map((row) => row.id)).toEqual([memo.id]);
    const nested = { org: { role: "member" } };
    const member = await client.forUser({ userId: "alice", claims: nested });
    nested.org.role = "admin";
    expect(await member.all(app.memos)).toEqual([]);
  }, 60_000);

  it("never creates an account, and says which user has none", async () => {
    const { jazz, client } = await open();
    await expect(client.forUser({ userId: "dave" })).rejects.toMatchObject({
      name: "NoJazzAccountError",
      code: "no_account",
      userId: "dave",
    });
    // Asking made no account: creating one is still a fresh creation, and
    // forUser then acts on it.
    const dave = await jazz.createAccountFor("dave");
    const db = await client.forUser({ userId: "dave" });
    const row = await db.insert(app.todos, { title: "dave's", owner: dave }).wait({
      tier: "global",
    });
    const [stamped] = await client.db.all(
      app.todos.where({ id: row.id }).select("title", "$createdBy"),
    );
    expect(stamped?.$createdBy).toMatchObject({ account: dave });
  }, 60_000);

  it("refuses a missing user id and claims that aren't a plain object", async () => {
    const { jazz, client } = await open();
    await jazz.createAccountFor("alice");
    await expect(client.forUser({ userId: "" })).rejects.toThrow(/pass the user's id/);
    await expect(client.forUser({ userId: undefined as unknown as string })).rejects.toThrow(
      /pass the user's id/,
    );
    // Data structuredClone can't copy is refused, not dropped.
    await expect(
      client.forUser({ userId: "alice", claims: { check: () => true } }),
    ).rejects.toThrow(/claims must hold plain data/);
    for (const claims of [null, [], "editor", 1, new Map()]) {
      await expect(
        client.forUser({ userId: "alice", claims: claims as unknown as Record<string, unknown> }),
      ).rejects.toThrow(/claims must be a plain object/);
    }
    // An object without a prototype is a plain object too.
    const bare = Object.assign(Object.create(null) as Record<string, unknown>, { role: "editor" });
    await expect(client.forUser({ userId: "alice", claims: bare })).resolves.toBeDefined();
  }, 60_000);

  it("works without explicitly awaiting jazz.ready()", async () => {
    const { jazz, client } = await open(() => null, { ready: false });
    const alice = await jazz.createAccountFor("alice");
    const db = await client.forUser({ userId: "alice" });
    expect(await outcome(db.insert(app.todos, { title: "early", owner: alice }))).toBe("accepted");
  }, 60_000);
});
