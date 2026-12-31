// A permission that ends by comparing a claim the user doesn't have, on a
// Durable Object core: the comparison is false, and reads of related rows
// answer, one-time and live. The object's SQL host refuses a statement that
// binds more values than it names.
import { describe, expect, it, vi } from "vitest";
import { testApp } from "../../src/testing/index.js";
import { hostBuilt } from "./host.js";
import { inAnHour, setupTestApp } from "./test-app.js";

const app = testApp({
  tables: {
    folders: {
      columns: { name: "string" },
      relations: { pages: { reverse: "pages", relation: "folder" } },
    },
    pages: {
      columns: { folderId: "uuid", title: "string", open: "boolean" },
      relations: { folder: { rel: "folders", column: "folderId" } },
    },
  },
});
const permissions = {
  format: 1,
  tables: {
    folders: { read: "true" },
    pages: { read: "open = true or session.claims.editor = true or session.claims.admin = true" },
  },
};

describe.skipIf(!hostBuilt && !process.env.CI)("a missing claim on a Durable Object", () => {
  const { appOn, signInAs, cleanups } = setupTestApp("while-connected", { app, permissions });

  it.each([
    { has: "no claim", claims: {}, editor: false },
    { has: "a false claim", claims: { editor: false }, editor: false },
    { has: "a true claim", claims: { editor: true }, editor: true },
  ])(
    "reads related rows, one-time and live, with $has",
    async ({ claims, editor }) => {
      const { jazz, client, origin } = await appOn((request) => {
        const userId = request.headers.get("x-test-user");
        return userId ? { userId, claims, expiresAt: inAnHour() } : null;
      });
      const backend = await jazz.createClient();
      cleanups.push(() => backend.close());
      const folder = await backend.db.insert(app.folders, { name: "f" }).wait({ tier: "global" });
      const page = (title: string, open: boolean) =>
        backend.db.insert(app.pages, { folderId: folder.id, title, open }).wait({ tier: "global" });
      await page("open", true);
      await page("draft", false);

      signInAs(origin, "alice");
      const { db } = await client();
      const query = app.folders.include({ pages: true });
      const titles = (rows: ReadonlyArray<{ pages?: ReadonlyArray<{ title: string }> }>) =>
        rows.flatMap((row) => (row.pages ?? []).map((page) => page.title)).sort();
      const before = editor ? ["draft", "open"] : ["open"];
      expect(titles(await db.all(query, { tier: "remote" }))).toEqual(before);
      let shown: string[] | undefined;
      const stop = db.subscribe(query, (rows) => (shown = titles(rows)), { tier: "remote" });
      cleanups.push(async () => stop());
      await vi.waitFor(() => expect(shown).toEqual(before), { timeout: 10_000 });
      await page("open 2", true);
      await page("draft 2", false);
      const after = editor ? ["draft", "draft 2", "open", "open 2"] : ["open", "open 2"];
      await vi.waitFor(() => expect(shown).toEqual(after), { timeout: 10_000 });
    },
    60_000,
  );
});
