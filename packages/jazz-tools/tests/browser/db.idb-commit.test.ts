import { describe, expect, it } from "vitest";
import { generateAuthSecret } from "../../src/index.js";
import { createBrowserTestDb as createDb, uniqueDbName, waitForCondition } from "./support.js";
import {
  todos,
  useSharedWorkerBridgeHarness,
  workerFaultBundleUrl,
} from "./worker-bridge-harness.js";

describe("IndexedDB transactions of the browser store", () => {
  const { track } = useSharedWorkerBridgeHarness();

  // In WebKit 26, a worker that goes away during an explicit `commit()` leaves
  // the database locked for every later tab. Newer versions don't, so this
  // looks at the calls and not at the lock.
  it("end by themselves, without an explicit commit()", async () => {
    const name = uniqueDbName("idb-commit");
    const reports: string[] = [];
    const channel = new BroadcastChannel(name);
    channel.onmessage = ({ data }) => reports.push(data);
    const worker = new URL(await workerFaultBundleUrl(), location.href);
    worker.searchParams.set("idbReports", name);
    try {
      const db = track(
        await createDb({
          appId: crypto.randomUUID(),
          secret: generateAuthSecret(),
          driver: { type: "persistent", dbName: name },
          runtimeSources: { brokerWorkerUrl: worker.href, wasmVersion: "idb-commit-test" },
        }),
      );
      for (let index = 0; index < 5; index++) {
        const before = reports.length;
        await db.insert(todos, { title: `task ${index}`, done: false }).wait({ tier: "local" });
        await waitForCondition(
          async () => reports.length > before,
          5_000,
          "a stored write should have ended an IndexedDB transaction",
        );
      }
      expect(reports).not.toContain("commit() called");
    } finally {
      channel.close();
    }
  }, 60_000);
});
