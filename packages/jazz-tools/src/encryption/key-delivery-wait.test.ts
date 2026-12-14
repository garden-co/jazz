import { describe, expect, it, vi } from "vitest";
import {
  setAfterGlobalWait,
  WriteHandle,
  WriteResult,
  WriteWaitTimeoutError,
  type JazzClient,
} from "../runtime/client.js";
import { KeyDeliveryPendingError, waitForKeyDeliveries, type MemberRow } from "./index.js";

const row = (id: string, accountId: string): MemberRow => ({
  id,
  scopeId: "projects-table-id",
  identifier: "project-1",
  accountId,
});

/** A client whose writes reach every tier at once. */
const client = () =>
  ({
    waitForTransaction: vi.fn(async () => undefined),
    waitForSerializableTransaction: vi.fn(async () => undefined),
  }) as unknown as JazzClient;

describe("waitForKeyDeliveries", () => {
  it("resolves once every added member's delivery settled", async () => {
    const delivered = vi.fn(async (rows: string[]) => ({
      members: rows.map((id) => ({ id, status: "delivered" as const })),
    }));
    await waitForKeyDeliveries(delivered, [row("r1", "bob"), row("r2", "carol")], undefined);
    expect(delivered).toHaveBeenCalledWith(["r1", "r2"]);
  });

  it("rejects with each pending member's row and reason", async () => {
    const offline =
      "database: NotObserved: acquiring a key needs the authority: this client is offline";
    const delivered = async () => ({
      members: [
        { id: "r1", status: "delivered" as const },
        { id: "r2", status: "pending" as const, reason: offline },
      ],
    });
    const error = await waitForKeyDeliveries(
      delivered,
      [row("r1", "bob"), row("r2", "carol")],
      undefined,
    ).catch((error: unknown) => error);
    expect(error).toBeInstanceOf(KeyDeliveryPendingError);
    const pending = error as KeyDeliveryPendingError;
    expect(pending.code).toBe("key-delivery-pending");
    expect(pending.members).toEqual([{ row: row("r2", "carol"), reason: offline }]);
    expect(pending.row.accountId).toBe("carol");
    expect(pending.message).toContain("don't retry the add");
  });

  it("treats a row the runtime has nothing to wait for as settled", async () => {
    const delivered = async () => ({ members: [{ id: "r1", status: "none" as const }] });
    await expect(
      waitForKeyDeliveries(delivered, [row("r1", "bob")], undefined),
    ).resolves.toBeUndefined();
  });

  it("rejects with a timeout once what is left of the wait passes", async () => {
    vi.useFakeTimers();
    try {
      const never = () => new Promise<never>(() => {});
      const waited = waitForKeyDeliveries(never, [row("r1", "bob")], 50).catch(
        (error: unknown) => error,
      );
      await vi.advanceTimersByTimeAsync(50);
      const error = await waited;
      expect(error).toBeInstanceOf(WriteWaitTimeoutError);
      expect((error as WriteWaitTimeoutError).tier).toBe("global");
    } finally {
      vi.useRealTimers();
    }
  });
});

describe("a write's wait and the added members' deliveries", () => {
  it("waits for them at the global tier only", async () => {
    const after = vi.fn(async () => undefined);
    const handle = setAfterGlobalWait(new WriteHandle(1 as never, client()), after);
    await handle.wait({ tier: "local" });
    expect(after).not.toHaveBeenCalled();
    await handle.wait({ tier: "global" });
    expect(after).toHaveBeenCalledTimes(1);
  });

  it("keeps waiting for them on a mapped result", async () => {
    const after = vi.fn(async () => undefined);
    const result = setAfterGlobalWait(new WriteResult(1, 1 as never, client()), after);
    await expect(result.mapValue((value) => value + 1).wait({ tier: "global" })).resolves.toBe(2);
    expect(after).toHaveBeenCalledTimes(1);
  });
});
