// `jazz.truncateHistory` and `jazz.eraseRows` of rows with long texts on a
// real Jazz core in a Durable Object, whose chunks are in its SQLite or in a
// bucket. The object serves nothing else during a request, so it does a long
// removal over several of them.
import { join } from "node:path";
import { beforeAll, describe, expect, it, vi } from "vitest";
import { createJazz, remote } from "../../src/backend/index.js";
import { testApp } from "../../src/testing/index.js";
import { bundleWorker } from "./bundle.js";
import { startDurableObjectCore } from "./harness.js";
import { hostBuilt } from "./host.js";

const app = testApp({ tables: { notes: { columns: { body: "string" } } } });
const permissions = { format: 1, tables: { notes: { read: "true", insert: "true" } } };
const REPLACED = "#REPLACED#";

/** Deterministic text without repeats. */
function text(seed: number, length: number): string {
  let state = (seed * 2654435761) >>> 0 || 1;
  let out = "";
  for (let i = 0; i < length; i++) {
    state ^= state << 13;
    state >>>= 0;
    state ^= state >>> 17;
    state ^= state << 5;
    state >>>= 0;
    out += String.fromCharCode(97 + (state % 26));
  }
  return out;
}

describe.skipIf(!hostBuilt && !process.env.CI)("truncating long texts on a Durable Object", () => {
  let script: string;
  beforeAll(async () => {
    script = await bundleWorker(join(__dirname, "real-core-worker.ts"));
  });

  it.each(["sqlite", "s3"])(
    "keeps every text, with chunks in %s",
    async (blobs) => {
      const bucket = new Map<string, Buffer>();
      const core = await startDurableObjectCore({
        script,
        bindings: {
          TEST_BLOBS: blobs,
          AWS_ACCESS_KEY_ID: "test-id",
          AWS_SECRET_ACCESS_KEY: "test-secret",
        },
        outboundService: async (request) => {
          const { pathname } = new URL(request.url);
          if (request.method === "PUT") {
            bucket.set(pathname, Buffer.from(await request.arrayBuffer()));
            return new Response();
          }
          if (request.method === "DELETE") {
            bucket.delete(pathname);
            return new Response(null, { status: 204 });
          }
          const object = bucket.get(pathname);
          return new Response(object ? new Uint8Array(object) : null, {
            status: object ? 200 : 404,
          });
        },
      });
      const replacedInBucket = () =>
        [...bucket.values()].filter((object) => object.includes(REPLACED)).length;
      const appId = await core.appId();
      const jazz = createJazz({
        app,
        permissions,
        store: remote({ url: core.url, appId, secret: core.secret }),
      });
      const { db, close } = await (await jazz.ready()).createClient();
      try {
        // Alice's notes, over 2 MB of them: each held a passage at first.
        // Bob's note was made from the text of one.
        const notes = new Map<string, string>();
        for (let n = 1; n <= 24; n++) {
          const body = text(n, 100 * 1024);
          const { id } = await db
            .insert(app.notes, { body: body.slice(0, 500) + REPLACED + body.slice(500) })
            .wait({ tier: "global" });
          await db.update(app.notes, id, { body }).wait({ tier: "global" });
          notes.set(id, body);
        }
        const alices = [...notes.keys()];
        const shared = text(99, 100 * 1024);
        const first = await db.insert(app.notes, { body: shared }).wait({ tier: "global" });
        const edited = shared.slice(0, 500) + REPLACED + shared.slice(500);
        await db.update(app.notes, first.id, { body: edited }).wait({ tier: "global" });
        const bobs = await db.insert(app.notes, { body: shared }).wait({ tier: "global" });
        notes.set(bobs.id, shared);
        if (blobs === "s3") {
          await vi.waitFor(() => expect(replacedInBucket()).toBeGreaterThanOrEqual(24), 30_000);
        }

        // One request does a part, and says that it isn't done.
        const route = `${core.url}/apps/${appId}/admin/history/truncate`;
        const part = await fetch(route, {
          method: "POST",
          headers: { "X-Jazz-Admin-Secret": core.secret, "content-type": "application/json" },
          body: JSON.stringify({ table: "notes", ids: alices }),
        });
        expect(part.status).toBe(503);
        await part.text();
        // The call sends as many as it takes.
        const truncation = await jazz.truncateHistory(app.notes, alices);
        expect([...truncation.rows].sort()).toEqual([...alices].sort());
        expect(truncation.versionsDeleted).toBe(24);
        expect((await jazz.truncateHistory(app.notes, alices)).versionsDeleted).toBe(0);
        expect((await jazz.eraseRows(app.notes, [first.id])).rows).toEqual([first.id]);

        const after = alices[0]!;
        notes.set(after, notes.get(after)! + "(after)");
        await db.update(app.notes, after, { body: notes.get(after)! }).wait({ tier: "global" });
        const reader = await jazz.createClient();
        const rows = await reader.db.all(app.notes, { tier: "remote" });
        await reader.close();
        expect(new Map(rows.map((row) => [row.id, row.body]))).toEqual(notes);
        if (blobs === "s3") {
          await vi.waitFor(() => expect(replacedInBucket()).toBe(0), 30_000);
        }
      } finally {
        await close();
        await jazz.close();
        await core.dispose();
      }
    },
    120_000,
  );
});
