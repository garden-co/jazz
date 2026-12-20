import { expect, it, vi } from "vitest";
import { Db } from "../runtime/db.js";
import { DefaultRuntimeSource } from "../runtime/default-runtime-source.js";
import { Encryption } from "./index.js";

it("compacts the requested space through db.encryption and returns the host result", async () => {
  const result = {
    deleted: 100,
    complete: false,
    skipped: [{ accountId: "bob", reason: "ledger-version" }],
  };
  const call = vi.fn(async () => JSON.stringify(result));
  const runtime = new DefaultRuntimeSource();
  const encryption = new Encryption({
    encryptionCall: call,
    encryptionState: () => JSON.stringify({ status: "active" }),
    takeEncryptionReports: () => [],
  });
  vi.spyOn(runtime, "encryptionHandle").mockReturnValue(encryption);
  const db = Db.create({ appId: "compact-test" }, runtime);
  try {
    const space = { table: "projects", id: "project-1" };
    await expect(db.encryption.keys.compact(space)).resolves.toEqual(result);
    expect(call).toHaveBeenCalledExactlyOnceWith("keysCompact", space);
  } finally {
    await db.shutdown();
  }
});
