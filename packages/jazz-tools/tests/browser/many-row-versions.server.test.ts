import { afterEach, describe, expect, it } from "vitest";
import { generateAuthSecret, type Db } from "../../src/index.js";
import { app } from "./apps/disconnect-todos/jazz.generated.js";
import permissions from "./apps/disconnect-todos/jazz.permissions.json";
import { TestCleanup, createBrowserTestDb, uniqueDbName, waitForCondition } from "./support.js";
import { deploy, getJazzServerInfo, startJazzApp } from "./testing-server.js";

// The app (apps/disconnect-todos): todos everyone may read and write.
const ROWS = 200;

/** How many calls deep a function of this browser's workers can go. */
function workerCallDepth(): Promise<number> {
  const source = `let depth = 0;
    const call = () => { depth++; call(); };
    try { call(); } catch {}
    postMessage(depth);`;
  const url = URL.createObjectURL(new Blob([source], { type: "text/javascript" }));
  const worker = new Worker(url);
  return new Promise<number>((resolve, reject) => {
    worker.onmessage = (event) => resolve(event.data);
    worker.onerror = reject;
  }).finally(() => {
    worker.terminate();
    URL.revokeObjectURL(url);
  });
}

const ctx = new TestCleanup();
afterEach(async () => {
  await ctx.cleanup();
});

describe("many changed rows", () => {
  // Reading more than 64 row versions at once binds 512 of them in one
  // statement. Its expression must stay shallow: the stack of a Safari
  // worker is small, and SQLite recurses once per level (jazz#6844). Only a
  // browser started with a small stack shows it, as the nightly
  // webkit-small-stack job does.
  it("are read from history on a small stack", async (test) => {
    // @jazz-ignore #6844: needs a browser started with a small stack, as in the nightly webkit-small-stack job
    test.skip((await workerCallDepth()) > 5_000, "this browser's workers have a large stack");
    const core = await getJazzServerInfo(uniqueDbName("many-row-versions"));
    await deploy({ ...core, app, permissions });
    const server = await startJazzApp(core, { schema: app, permissions });
    const secret = generateAuthSecret();
    const open = async (label: string): Promise<Db> =>
      ctx.track(
        await createBrowserTestDb({
          appId: server.appId,
          serverUrl: server.serverUrl,
          secret,
          driver: { type: "persistent", dbName: uniqueDbName(label) },
        }),
      );
    const writer = await open("many-versions-writer");
    const ids: string[] = [];
    for (let i = 0; i < ROWS; i++) {
      const write = writer.insert(app.todos, { title: `v0-${i}`, done: false });
      ids.push((await write.wait({ tier: "global" })).id);
    }

    const reader = await open("many-versions-reader");
    let titles: string[] = [];
    let error: unknown;
    ctx.trackSubscription(
      reader.subscribe(app.todos, {
        onUpdate: (rows) => {
          titles = rows.map((row) => row.title);
        },
        onError: (next) => {
          error = next;
        },
      }),
    );
    const sees = (version: number) =>
      waitForCondition(
        async () =>
          error !== undefined ||
          (titles.length === ROWS && titles.every((title) => title.startsWith(`v${version}-`))),
        30_000,
        `the reader did not catch up on version ${version}`,
      );
    await sees(0);
    await reader.disconnect();
    for (const version of [1, 2]) {
      await Promise.all(
        ids.map((id, i) =>
          writer.update(app.todos, id, { title: `v${version}-${i}` }).wait({ tier: "global" }),
        ),
      );
    }
    await reader.reconnect();
    await sees(2);
    // Every past version, which the worker reads from its history.
    const past = app.$history.todos.where({ id: { in: ids } });
    expect(await reader.all(past, { tier: "remote" })).toHaveLength(3 * ROWS);
    expect(error).toBeUndefined();
  }, 120_000);
});
