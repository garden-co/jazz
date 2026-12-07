import { afterEach, describe, expect, it } from "vitest";
import appFile from "../../tests/fixtures/encrypted/jazz.app.json";
import permissionsFile from "../../tests/fixtures/encrypted/jazz.permissions.json";
import { loadNapiModule } from "../runtime/testing/napi-runtime-test-utils.js";
import {
  cleanUpTestApp,
  openEncryptedTestDevice,
  pollTestValue as until,
  serveEncryptedTestApp,
  testApp,
} from "../testing/index.js";
import { type EncryptionReport, unreadableRows } from "./index.js";

// Encrypted text columns end to end on Node, through jazz-napi built with the
// `e2ee-text-merge` gate (E2EE protocol §5.7): two devices edit one encrypted
// `"merge": "text"` cell at once, one of them offline, and both read the
// merge a plaintext app would show. CI runs this file in its gate-on job
// (`test-e2ee-text-merge-napi`); a gate-off binding skips it.

/**
 * Whether the jazz-napi under test takes encrypted text columns. With
 * JAZZ_E2EE_TEXT_MERGE=1 (CI's gate-on job) a gate-off binding is a failure.
 */
async function textMergeGate(): Promise<boolean> {
  const napi = (await loadNapiModule()) as { __testE2eeTextMerge?: () => boolean };
  const gated = napi.__testE2eeTextMerge?.() === true;
  if (process.env.JAZZ_E2EE_TEXT_MERGE === "1" && !gated)
    throw new Error(
      "JAZZ_E2EE_TEXT_MERGE=1, but the jazz-napi under test is built without the gate",
    );
  return gated;
}

const gated = await textMergeGate();

/**
 * The encrypted fixture app with `tasks.body`, an encrypted text column, and
 * tasks their project's readers may update: saving a merge is an update.
 */
function files() {
  const source = structuredClone(appFile) as unknown as {
    tables: {
      tasks: {
        columns: Record<string, unknown>;
        encryption: { columns: Record<string, unknown> };
      };
    };
  };
  source.tables.tasks.columns.body = { type: "bytes", merge: "text" };
  source.tables.tasks.encryption.columns.body = "string";
  const permissions = structuredClone(permissionsFile);
  (permissions.tables.tasks as Record<string, string>).update = "allowedTo.read(project)";
  return { app: testApp(JSON.stringify(source)), permissions };
}

const BASE = "The cat sat.";
const ALICE = "The black cat sat.";
const BOB = "The cat slept.";
/** What a plaintext app shows for the two edits above. */
const MERGED = "The black cat slept.";

const cleanups: Array<() => Promise<unknown>> = [];
afterEach(() => cleanUpTestApp(cleanups));

describe.runIf(gated)("encrypted text columns, gate on", () => {
  async function start() {
    const { app, permissions } = files();
    const host = await serveEncryptedTestApp({ app, permissions }, cleanups);
    const device = () => openEncryptedTestDevice(host, { app, permissions }, cleanups);
    return { app, host, alice: await device(), bob: await device() };
  }

  it("reads concurrent edits as the plaintext merge, saved by the writer", async () => {
    const { app, alice, bob } = await start();
    const { tasks, projects } = app;
    const project = await alice.db
      .insert(projects, { name: "Notes", ownerId: alice.account })
      .wait({ tier: "global" });
    await alice.db.encryption.members
      .add({ table: "projects", id: project.id }, bob.account)
      .wait({ tier: "global" });
    const task = await alice.db
      .insert(tasks, { projectId: project.id, title: "a note", body: BASE })
      .wait({ tier: "global" });
    await alice.db.encryption.keys.deliver();

    const body = async (device: typeof alice) => {
      const rows = await device.db.all(tasks, { tier: "remote" });
      return rows.find((row) => row.id === task.id)?.body;
    };
    const reads = (device: typeof alice, want: string) =>
      until(
        async () => ((await body(device)) === want ? want : undefined),
        () => `the body to read ${JSON.stringify(want)}`,
      );
    await reads(bob, BASE);
    // Bob writes the space once while online, as a device that has been
    // editing has: a device checks a space's key before its first write to
    // it, which it can't do offline.
    await bob.db
      .insert(tasks, { projectId: project.id, title: "bob's note", body: "" })
      .wait({ tier: "global" });

    await bob.db.disconnect();
    await alice.db
      .update(tasks, task.id, { body: ALICE }, { editedFrom: { body: BASE } })
      .wait({ tier: "global" });
    bob.db.update(tasks, task.id, { body: BOB }, { editedFrom: { body: BASE } });
    await bob.db.reconnect();

    for (const device of [bob, alice]) await reads(device, MERGED);
    const saved = await until(async () => {
      const metrics = await bob.db.encryption.mergeResolutionMetrics();
      return metrics.unresolved === 0 && metrics.inFlight === 0 && metrics.resolvedByWriter >= 1
        ? metrics
        : undefined;
    }, "the writer to save the merge");
    expect(saved).toMatchObject({ unresolved: 0, oldestUnresolvedMs: null, refused: 0 });

    // `editedFrom` edits the merged value, as in a plaintext app.
    await alice.db
      .update(
        tasks,
        task.id,
        { body: "The black cat slept all day." },
        { editedFrom: { body: MERGED } },
      )
      .wait({ tier: "global" });
    await reads(bob, "The black cat slept all day.");
    const read = await alice.db.all(tasks, { tier: "remote" });
    expect(unreadableRows(read)).toEqual([]);
  });

  it("has a typed report for each merge diagnostic and a typed merge-pending code", () => {
    // Compile-time checks: these reports and codes are part of the API.
    const reports: EncryptionReport[] = [
      { type: "merge-fallback", table: "tasks", id: "t", column: "body" },
      { type: "merge-mismatch", table: "tasks", id: "t", column: "body" },
      {
        type: "merge-resolution-refused",
        table: "tasks",
        id: "t",
        column: "body",
        reason: "malformed",
      },
    ];
    expect(reports.map((report) => report.type)).toEqual([
      "merge-fallback",
      "merge-mismatch",
      "merge-resolution-refused",
    ]);
  });

  it("starts with empty metrics", async () => {
    const { alice } = await start();
    expect(await alice.db.encryption.mergeResolutionMetrics()).toEqual({
      unresolved: 0,
      oldestUnresolvedMs: null,
      inFlight: 0,
      resolvedByWriter: 0,
      resolvedByWrite: 0,
      resolvedByFallback: 0,
      adopted: 0,
      retried: 0,
      refused: 0,
    });
  });
});
