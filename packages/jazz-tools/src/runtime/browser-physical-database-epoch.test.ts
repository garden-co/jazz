import { describe, expect, it, vi } from "vitest";
import {
  acquireBrowserPhysicalDatabaseEpoch,
  BrowserPhysicalDatabaseBusyError,
  browserWorkerIdentity,
  canJoinBrowserPhysicalDatabase,
} from "./browser-physical-database-epoch.js";

function testLocks(held = new Set<string>()) {
  return {
    async request<T>(
      name: string,
      _options: { mode: "exclusive"; ifAvailable: true },
      callback: (lock: object | null) => Promise<T> | T,
    ): Promise<T> {
      if (held.has(name)) return await callback(null);
      held.add(name);
      try {
        return await callback({});
      } finally {
        held.delete(name);
      }
    },
  };
}

describe("browser physical database epoch", () => {
  it("does not let a second worker realm recover a live physical root", async () => {
    const locks = testLocks();
    const first = await acquireBrowserPhysicalDatabaseEpoch("same-root", locks);

    // Planted positive: without an origin-wide lifetime lock, two asset-scoped
    // SharedWorkers both consider themselves fresh and each retires the
    // other's live foreground-node lease pool.
    await expect(acquireBrowserPhysicalDatabaseEpoch("same-root", locks)).rejects.toBeInstanceOf(
      BrowserPhysicalDatabaseBusyError,
    );

    // A caller that needs to reopen immediately must wait for the browser's
    // lock callback to have actually returned, not merely for the release
    // request to be queued.
    await first.release();
    const successor = await acquireBrowserPhysicalDatabaseEpoch("same-root", locks);
    expect(successor.id).not.toBe(first.id);
    await successor.release();
  });

  it("tells a page to wait while another tab uses the root that no worker holds", async () => {
    const own = "jazz:browser-database-worker:build-1:generation-0";
    const held = new Set<string>();
    vi.stubGlobal("navigator", {
      locks: { query: async () => ({ held: [...held].map((name) => ({ name })) }) },
    });
    const canJoin = (inUse: boolean) =>
      canJoinBrowserPhysicalDatabase("shared-root", "build-1:generation-", async () => inUse);
    try {
      expect(await canJoin(true)).toBe(false);
      expect(await canJoin(false)).toBe(true);
      // Its own worker has it: those tabs are of this build.
      held.add("jazz:browser-physical-database:shared-root").add(own);
      expect(await canJoin(true)).toBe(true);
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it("tells its own worker from another deployment's of the same name by its address", async () => {
    const held = new Set<string>();
    vi.stubGlobal("navigator", {
      locks: { query: async () => ({ held: [...held].map((name) => ({ name })) }) },
    });
    const name = "jazz-runtime:generation-0";
    vi.stubGlobal("name", name);
    vi.stubGlobal("location", { href: "https://app.example/worker-1.js" });
    const canJoin = (url: string) =>
      canJoinBrowserPhysicalDatabase("shared-root", browserWorkerIdentity(name, url));
    try {
      const epoch = await acquireBrowserPhysicalDatabaseEpoch("shared-root", testLocks(held));
      expect(await canJoin("https://app.example/worker-1.js")).toBe(true);
      expect(await canJoin("https://app.example/worker-2.js")).toBe(false);
      await epoch.release();
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it("tells a page whether its own worker holds the root", async () => {
    const held = new Set<string>();
    const locks = testLocks(held);
    vi.stubGlobal("navigator", {
      locks: { query: async () => ({ held: [...held].map((name) => ({ name })) }) },
    });
    vi.stubGlobal("name", "build-2:generation-1");
    const canJoin = (worker: string) =>
      canJoinBrowserPhysicalDatabase("shared-root", `${worker}:generation-`);
    try {
      expect(await canJoin("build-1")).toBe(true);
      const epoch = await acquireBrowserPhysicalDatabaseEpoch("shared-root", locks);
      expect(await canJoin("build-1")).toBe(false);
      expect(await canJoin("build-2")).toBe(true);
      await epoch.release();
      await vi.waitFor(() => expect(held.size).toBe(0));
      expect(await canJoin("build-1")).toBe(true);
    } finally {
      vi.unstubAllGlobals();
    }
  });
});
