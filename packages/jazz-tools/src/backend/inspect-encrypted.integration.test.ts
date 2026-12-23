import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { app } from "../../tests/fixtures/encrypted/jazz.generated.js";
import permissions from "../../tests/fixtures/encrypted/jazz.permissions.json";
import {
  cleanUpTestApp,
  openEncryptedTestDevice,
  serveEncryptedTestApp,
} from "../testing/index.js";
import type { Jazz } from "./index.js";

// The Inspector API over tables with end-to-end encrypted columns: a device
// client writes them, the backend relays them and holds no keys.

const SECRET = "only the device reads this";
const savedNodeEnv = process.env.NODE_ENV;
const cleanups: Array<() => Promise<unknown>> = [];
afterEach(async () => {
  process.env.NODE_ENV = savedNodeEnv;
  await cleanUpTestApp(cleanups);
});

async function call(serverUrl: string, body: unknown) {
  const response = await fetch(`${serverUrl}/inspect/api`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body),
  });
  const text = await response.text();
  expect(text).not.toContain(SECRET);
  return { status: response.status, body: JSON.parse(text) };
}

describe("Inspector on encrypted tables", () => {
  let jazz: Jazz;
  let serverUrl: string;
  let device: Awaited<ReturnType<typeof openEncryptedTestDevice>>;
  let projectId: string;
  let id: string;

  beforeEach(async () => {
    // No `inspect` hook: a local request in development is let in, and may write.
    process.env.NODE_ENV = "development";
    const host = await serveEncryptedTestApp({ app, permissions, storage: "memory" }, cleanups);
    ({ jazz, serverUrl } = host);
    device = await openEncryptedTestDevice(host, { app, permissions }, cleanups);
    const project = await device.db
      .insert(app.projects, { name: "Plans", ownerId: device.account })
      .wait({ tier: "global" });
    projectId = project.id;
    const task = await device.db
      .insert(app.tasks, { projectId, title: SECRET, label: "urgent" })
      .wait({ tier: "global" });
    id = task.id;
  });

  it("lists the plain columns and marks the encrypted ones", async () => {
    const row = { id, projectId, title: "[encrypted]", label: "urgent", note: null };
    const all = await call(serverUrl, { op: "query", query: { table: "tasks" } });
    expect(all).toMatchObject({ status: 200, body: { rows: [row] } });
    expect(all.body.rows[0]).toEqual(row);

    // What the Inspector page asks for, and a filter on a plain column.
    const page = await call(serverUrl, {
      op: "query",
      query: {
        table: "tasks",
        select: ["*", "$createdAt"],
        where: { label: "urgent" },
        orderBy: [["label", "asc"]],
      },
    });
    expect(page.body.rows).toEqual([{ ...row, $createdAt: expect.any(String) }]);

    const only = await call(serverUrl, {
      op: "query",
      query: { table: "tasks", select: ["title"] },
    });
    expect(only.body.rows).toEqual([{ id, title: "[encrypted]" }]);
    const some = await call(serverUrl, {
      op: "query",
      query: { table: "tasks", select: ["label"] },
    });
    expect(some.body.rows).toEqual([{ id, label: "urgent" }]);

    const got = await call(serverUrl, { op: "get", table: "tasks", id });
    expect(got.body.row).toMatchObject(row);
    expect(
      (await call(serverUrl, { op: "get", table: "tasks", id, column: "label" })).body.value,
    ).toBe("urgent");
  });

  it("describes encrypted columns with the types the app declares", async () => {
    const { tables } = (await call(serverUrl, { op: "schema" })).body;
    expect(tables.tasks.columns.map((column: { name: string }) => column.name)).toEqual([
      "projectId",
      "title",
      "label",
      "note",
    ]);
    expect(tables.tasks.columns[1]).toEqual({
      name: "title",
      column_type: { type: "Text" },
      nullable: false,
      encrypted: true,
    });
    expect(tables.tasks.columns[2]).not.toHaveProperty("encrypted");
  });

  it("says why it can't filter, sort, read one value or list history", async () => {
    for (const query of [
      { table: "tasks", where: { title: SECRET.slice(0, 4) } },
      { table: "tasks", orderBy: [["title", "asc"]] },
    ]) {
      expect(await call(serverUrl, { op: "query", query })).toMatchObject({
        status: 501,
        body: { error: "not_supported", message: expect.stringMatching(/by title: encrypted/) },
      });
    }
    expect(await call(serverUrl, { op: "get", table: "tasks", id, column: "title" })).toMatchObject(
      {
        status: 501,
        body: { message: expect.stringMatching(/tasks\.title: it is encrypted/) },
      },
    );
    expect(await call(serverUrl, { op: "history", table: "tasks", id })).toMatchObject({
      status: 501,
      body: { message: expect.stringMatching(/history of a table with encrypted columns/) },
    });
    // A table without encrypted columns in the same app keeps its history.
    const plain = await call(serverUrl, { op: "history", table: "projects", id: projectId });
    expect(plain.body.versions).toHaveLength(1);
  });

  it("writes the plain columns, leaving the encrypted value to the device", async () => {
    const update = (values: Record<string, unknown>) =>
      call(serverUrl, { op: "write", ops: [{ kind: "update", table: "tasks", id, values }] });
    expect((await update({ label: "later" })).body.ids).toEqual([id]);
    expect(await update({ title: "overwritten" })).toMatchObject({
      status: 403,
      body: { message: expect.stringMatching(/encrypted columns are written by clients/) },
    });
    const [task] = await device.db.all(app.tasks.where({ id }), { tier: "remote" });
    expect(task).toMatchObject({ title: SECRET, label: "later" });

    await call(serverUrl, { op: "write", ops: [{ kind: "delete", table: "tasks", id }] });
    expect((await call(serverUrl, { op: "get", table: "tasks", id })).body.row).toBeNull();
  });

  it("explains reads for a user outside the project", async () => {
    await jazz.createAccountFor("outsider");
    const answer = await call(serverUrl, {
      op: "explain",
      query: { table: "tasks" },
      as: "outsider",
    });
    expect(answer).toMatchObject({
      status: 200,
      body: { rows: [{ id, allowed: false, row: { title: "[encrypted]" } }] },
    });
  });
});
