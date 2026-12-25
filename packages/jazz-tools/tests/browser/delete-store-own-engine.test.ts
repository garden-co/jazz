import { afterEach, describe, expect, it, vi } from "vitest";
import fullGlueUrl from "jazz-wasm?url";
import { createJazzClient } from "../../src/session/create-jazz-session.js";
import { createDb as createLocalFirstDb } from "../../src/runtime/default-create-db.js";
import { deleteLocalFirstStore } from "../../src/runtime/delete-local-first-store.js";
import { resolveDefaultPersistentDbName, type DbConfig } from "../../src/runtime/db.js";
import { uniqueDbName, waitForCondition } from "./support.js";
import { vfsPages, vfsPath } from "./idb-vfs.js";
import {
  sessionTabApp as app,
  sessionTabPermissions as permissions,
} from "./session-tab-schema.js";
import { deploy, getJazzServerInfo, jazzAppFetch, startJazzApp } from "./testing-server.js";

// A store's broker worker loads one WASM asset for life, and a delete reaches
// the worker that opened the store. So a sign-out with `clearOnSignOut` has to
// name the app's own engine files as opening the store did, or it is refused.

const cleanups: Array<() => Promise<unknown>> = [];
afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup().catch(() => {});
  vi.restoreAllMocks();
  localStorage.clear();
});

const wasmUrl = new URL("jazz_wasm_bg.wasm", new URL(fullGlueUrl, location.href));

describe.each<{ name: string; runtimeSources?: DbConfig["runtimeSources"] }>([
  { name: "Jazz's own engine files" },
  {
    name: "an own wasmUrl",
    runtimeSources: { wasmUrl: wasmUrl.href, wasmVersion: "delete-store" },
  },
  {
    name: "a relative wasmUrl",
    runtimeSources: { wasmUrl: wasmUrl.pathname, wasmVersion: "delete-store-relative" },
  },
])("deleting a store with $name", ({ runtimeSources }) => {
  /** Opens sessions of one guest on a shared device. */
  async function sharedDevice(deleteStore = deleteLocalFirstStore) {
    const info = await getJazzServerInfo(uniqueDbName("delete-store-own-engine"));
    await deploy({ ...info, app, permissions });
    const { serverUrl: url } = await startJazzApp(info, { schema: app, permissions });
    // The backend answers no CORS: send the session's own requests to it from Node.
    const pageFetch = globalThis.fetch;
    globalThis.fetch = ((input: RequestInfo | URL, init?: RequestInit) => {
      const target = input instanceof Request ? input.url : String(input);
      return target.startsWith(new URL(url).origin)
        ? jazzAppFetch(input, init)
        : pageFetch(input, init);
    }) as typeof fetch;
    cleanups.push(async () => {
      globalThis.fetch = pageFetch;
    });
    return async () => {
      const session = await createJazzClient({
        serverUrl: url,
        fetch: jazzAppFetch,
        initial: "device",
        clearOnSignOut: true,
        localFirst: "now",
        client: async () => ({
          createClient: createLocalFirstDb,
          deleteLocalFirstStore: deleteStore,
        }),
        ...(runtimeSources ? { runtimeSources } : {}),
      });
      cleanups.push(() => session.close());
      return session;
    };
  }
  type Session = Awaited<ReturnType<Awaited<ReturnType<typeof sharedDevice>>>>;

  /** Writes a task, and says how many pages of the store hold it from then on. */
  async function writeTask(session: Session, title: string) {
    const { db } = session;
    await db.insert(app.tasks, { title }).wait({ tier: "global" });
    const path = await vfsPath(resolveDefaultPersistentDbName(db.getConfig()));
    const holding = async () => (await vfsPages(path, title)).holding;
    await waitForCondition(
      async () => (await holding()) > 0,
      15_000,
      "The task should reach the device's store",
    );
    return holding;
  }

  const titles = async (session: Session) =>
    (await session.db.all(app.tasks, { tier: "remote" })).map((task) => task.title);

  it("wipes at the sign-out, and the same page signs in again", async () => {
    const open = await sharedDevice();
    const session = await open();
    const holding = await writeTask(session, "private");
    const key = session.exportDeviceKey();

    await session.signOut();
    expect(await holding()).toBe(0);

    await session.restoreDeviceAccount(key);
    expect(await titles(session)).toEqual(["private"]);
    // Its new store is wiped as well.
    await session.signOut();
    expect(await holding()).toBe(0);
  }, 60_000);

  it("keeps the store while another client has it open", async () => {
    const open = await sharedDevice();
    const here = await open();
    const holding = await writeTask(here, "shared");
    const there = await open();
    expect(await titles(there)).toEqual(["shared"]);

    const target = there.db.getConfig() as Parameters<typeof deleteLocalFirstStore>[0];
    await here.close();
    expect(await deleteLocalFirstStore(target)).toBe("held");
    expect(await holding()).toBeGreaterThan(0);
    expect(await titles(there)).toEqual(["shared"]);

    await there.signOut();
    expect(await holding()).toBe(0);
  }, 60_000);

  it("opens a store whose worker first got a delete", async () => {
    const open = await sharedDevice();
    const first = await open();
    const holding = await writeTask(first, "left behind");
    const key = first.exportDeviceKey();
    const target = first.db.getConfig() as Parameters<typeof deleteLocalFirstStore>[0];
    await first.close();

    // The page asks for no store of this account but to delete it.
    expect(await deleteLocalFirstStore(target)).toBe("deleted");
    expect(await holding()).toBe(0);
    const next = await open();
    await next.restoreDeviceAccount(key);
    expect(await titles(next)).toEqual(["left behind"]);
  }, 60_000);

  it("wipes at the page's next chance when the first wipe failed", async () => {
    vi.spyOn(console, "warn").mockImplementation(() => {});
    vi.spyOn(console, "error").mockImplementation(() => {});
    let failures = 1;
    const open = await sharedDevice(async (config) => {
      if (failures-- > 0) throw new Error("the worker didn't answer");
      return deleteLocalFirstStore(config);
    });
    const session = await open();
    const holding = await writeTask(session, "kept once");

    await session.signOut();
    expect(await holding()).toBeGreaterThan(0);
    // What the page does when it becomes visible again.
    document.dispatchEvent(new Event("visibilitychange"));
    await waitForCondition(
      async () => (await holding()) === 0,
      20_000,
      "The page should wipe the store its first try left",
    );
  }, 60_000);
});
