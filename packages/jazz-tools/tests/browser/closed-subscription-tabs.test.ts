import { afterEach, expect, it } from "vitest";
import { ReadTier } from "../../src/index.js";
import { createJazzClient } from "../../src/session/create-jazz-session.js";
import { createDb as createLocalFirstDb } from "../../src/runtime/default-create-db.js";
import { uniqueDbName, waitForCondition } from "./support.js";
import { openSessionTab } from "./session-tab.js";
import { sessionTabApp as app } from "./session-tab-schema.js";
import {
  createJazzServerTransportControl,
  deploy,
  getJazzServerInfo,
  jazzAppFetch,
  jazzAppVisitor,
  startJazzApp,
} from "./testing-server.js";

// Two tabs of one app share the worker that syncs. This tab sees the other
// tab's write through a subscription while the server hasn't answered, and
// closes the subscription. Only then does the server answer: this tab must
// still hear what it decided. The connection is held, so that order is certain.
//
//   other tab ─write─► worker ─held─✕ server
//                        └─► this tab sees it, closes its subscription
//   the connection goes on ─► server decides ─► worker ─► this tab

const permissions = {
  $schema: "https://jazz.tools/schemas/jazz.permissions.schema.json",
  format: 1,
  tables: { tasks: { read: "true", insert: "title != 'refused'", delete: "true" } },
};

const cleanups: Array<() => unknown> = [];
afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

async function twoTabs(name: string) {
  const core = await getJazzServerInfo(uniqueDbName(name));
  await deploy({ ...core, app, permissions });
  const backend = await startJazzApp(core, { schema: app, permissions });
  const connection = await createJazzServerTransportControl(await jazzAppVisitor(backend));
  cleanups.push(() => connection.stop());
  // The backend answers no CORS: send the session's own requests to it from Node.
  const pageFetch = globalThis.fetch;
  globalThis.fetch = ((input: RequestInfo | URL, init?: RequestInit) => {
    const url = input instanceof Request ? input.url : String(input);
    return url.startsWith(new URL(connection.url).origin)
      ? jazzAppFetch(input, init)
      : pageFetch(input, init);
  }) as typeof fetch;
  cleanups.push(() => (globalThis.fetch = pageFetch));

  const session = await createJazzClient({
    serverUrl: connection.url,
    fetch: jazzAppFetch,
    initial: "device",
    client: async () => ({ createClient: createLocalFirstDb }),
    localFirst: "now",
  });
  cleanups.push(() => session.close());
  const db = session.db;
  const other = await openSessionTab(name, connection.url, { localFirst: "now" });
  cleanups.push(() => other.close());
  // One device account, so one store and one worker.
  expect((await other.state()).account).toBe(session.getSnapshot().user!.accountId);

  await other.insert("kept");
  const titles = async (tier: ReadTier) =>
    (await db.all(app.tasks, { tier })).map((task) => task.title).sort();
  expect(await titles(ReadTier.Remote)).toEqual(["kept"]);

  return {
    other,
    titles,
    /**
     * Run `write` in the other tab while the connection is held, and close
     * this tab's subscription once it showed `shown`. Then let the server
     * answer. Resolves once this tab has a later write that the server took.
     */
    async writeAndStopWatching(write: () => Promise<void>, shown: string[]) {
      let seen: string[] = [];
      const stopWatching = db.subscribe(app.tasks, (rows) => {
        seen = rows.map((task) => task.title).sort();
      });
      const shows = (expected: string[]) =>
        waitForCondition(
          async () => JSON.stringify(seen) === JSON.stringify(expected),
          15_000,
          `This tab's subscription should show ${expected.join(", ") || "no task"}`,
        );
      await shows(["kept"]);
      await connection.block();
      await write();
      await shows(shown);
      stopWatching();
      // The worker has taken this write, so it knows the subscription is gone.
      await db.insert(app.tasks, { title: "stopped-watching" }).wait({ tier: "local" });

      await connection.unblock();
      // The server answers in order: it decided the write above before this one.
      await other.insert("later");
      expect(await titles(ReadTier.Remote)).toContain("later");
    },
  };
}

it("takes back another tab's refused insert after closing the subscription that showed it", async () => {
  const { other, titles, writeAndStopWatching } = await twoTabs("closed-subscription-refused");
  await writeAndStopWatching(() => other.insertLocally("refused"), ["kept", "refused"]);
  expect((await other.state()).titles).toEqual(["kept", "later", "stopped-watching"]);
  expect(await titles(ReadTier.LocalFirst)).toEqual(["kept", "later", "stopped-watching"]);
}, 90_000);

it("reads another tab's accepted deletion after closing the subscription that showed it", async () => {
  const { other, titles, writeAndStopWatching } = await twoTabs("closed-subscription-deleted");
  await writeAndStopWatching(() => other.deleteLocally("kept"), []);
  expect((await other.state()).titles).toEqual(["later", "stopped-watching"]);
  expect(await titles(ReadTier.Remote)).toEqual(["later", "stopped-watching"]);
}, 90_000);
