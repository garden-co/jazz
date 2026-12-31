import { describe, expect, it } from "vitest";
import { server } from "vitest/browser";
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
  // looks at the calls and not at the lock. In the other engines a busy worker
  // would store later without the call.
  const commits = server.browser !== "webkit";
  it(`${commits ? "end with" : "end by themselves, without"} an explicit commit()`, async () => {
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
        const ended = () => reports.filter((report) => report === "complete").length;
        const before = ended();
        await db.insert(todos, { title: `task ${index}`, done: false }).wait({ tier: "local" });
        await waitForCondition(
          async () => ended() > before,
          5_000,
          "a stored write should have ended an IndexedDB transaction",
        );
      }
      const calls = reports.filter((report) => report === "commit() called").length;
      if (commits) expect(calls).toBeGreaterThanOrEqual(5);
      else expect(calls).toBe(0);
    } finally {
      channel.close();
    }
  }, 60_000);
});
