import { describe, expect, it } from "vitest";
import { createPolicyTestApp, testApp } from "../testing/index.js";

const app = testApp({
  tables: {
    files: {
      columns: { name: "string", folder: "string", body: "bytes" },
      indexes: ["folder"],
    },
  },
});

const permissions = {
  tables: {
    files: { read: "true", insert: "$createdBy.account = session.user" },
  },
};

const owner = {
  issuer: "https://auth.files.example",
  user_id: "owner",
  account_id: "00000000-0000-4000-8000-0000000000aa",
  claims: {},
  authMode: "external" as const,
};

function body(seed: number, length: number): Uint8Array {
  const bytes = new Uint8Array(length);
  let state = seed | 1;
  for (let i = 0; i < length; i++) {
    state ^= state << 13;
    state ^= state >>> 17;
    state ^= state << 5;
    bytes[i] = state & 0xff;
  }
  return bytes;
}

describe("db.keepOffline", () => {
  it("keeps a query's files on the device and reports their bytes", async () => {
    const policyApp = await createPolicyTestApp(app, permissions, expect);
    try {
      const db = policyApp.as(owner);
      const length = 512 * 1024;
      db.insert(app.files, { name: "a", folder: "docs", body: body(1, length) });
      db.insert(app.files, { name: "b", folder: "docs", body: body(2, length) });
      db.insert(app.files, { name: "c", folder: "other", body: body(3, length) });

      const kept = await db.keepOffline(app.files.where({ folder: "docs" }), ["body"]);
      expect(typeof kept.id).toBe("number");
      const again = await db.keepOffline(app.files.where({ folder: "docs" }), ["body"]);
      expect(again.id).toBe(kept.id);

      await expect
        .poll(() => kept.progress(), { timeout: 10_000 })
        .toEqual({ totalBytes: 2 * length, doneBytes: 2 * length, state: "done" });

      await kept.release();
      await expect(kept.progress()).resolves.toBeNull();
    } finally {
      await policyApp.shutdown();
    }
  }, 30_000);

  it("refuses a column that is not a bytes or string column", async () => {
    const policyApp = await createPolicyTestApp(app, permissions, expect);
    try {
      const db = policyApp.as(owner);
      await expect(db.keepOffline(app.files, ["nope"])).rejects.toThrow();
    } finally {
      await policyApp.shutdown();
    }
  }, 30_000);
});
