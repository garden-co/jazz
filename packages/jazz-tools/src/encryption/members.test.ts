import { expect, it, vi } from "vitest";
import type { WasmSchema } from "../drivers/types.js";
import { PersistedWriteRejectedError } from "../runtime/client.js";
import type { Db } from "../runtime/db.js";
import { Members } from "./index.js";

it("builds member filters from both parts of the observed space address", async () => {
  const space = { table: "projects", id: "project-1" };
  const address = { scopeId: "projects-table-id", identifier: space.id };
  const resolve = vi.fn(async () => address);
  const members = new Members(resolve);
  expect(await members.where(space)).toEqual(address);
  expect(await members.where(space, "bob")).toEqual({ ...address, accountId: "bob" });
  expect(resolve.mock.calls).toEqual([[space], [space]]);
});

it("removes a member again after a conflict met while reading, three times at most", async () => {
  const conflict = new PersistedWriteRejectedError(
    "tx" as never,
    "transaction_conflict",
    "Retry the transaction",
  );
  const all = vi.fn();
  const remove = vi.fn();
  const serializableTransaction = vi.fn(async (run: (tx: unknown) => Promise<number>) => {
    const removed = await run({ all, delete: remove });
    return { wait: async () => removed };
  });
  const members = new Members(async () => ({ scopeId: "scope", identifier: "project-1" }), {
    db: { serializableTransaction } as unknown as Db,
    schema: { __e2ee_members: { columns: [] } } as unknown as WasmSchema,
  });
  vi.spyOn(members, "where").mockResolvedValue({ scopeId: "scope", identifier: "project-1" });
  const space = { table: "projects", id: "project-1" };

  all.mockRejectedValueOnce(conflict).mockResolvedValueOnce([{ id: "member-1" }]);
  await expect(members.remove(space, "bob")).resolves.toBe(1);
  expect(all).toHaveBeenCalledTimes(2);
  expect(remove).toHaveBeenCalledTimes(1);

  all.mockClear().mockRejectedValue(conflict);
  await expect(members.remove(space, "bob")).rejects.toBe(conflict);
  expect(all).toHaveBeenCalledTimes(3);
});
