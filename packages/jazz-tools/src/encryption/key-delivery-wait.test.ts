import { describe, expect, it, vi } from "vitest";
import {
  setAfterGlobalWait,
  WriteHandle,
  WriteResult,
  WriteWaitTimeoutError,
  type JazzClient,
} from "../runtime/client.js";
import {
  EncryptionError,
  KeyDeliveryPendingError,
  waitForKeyDeliveries,
  type MemberRow,
} from "./index.js";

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
    expect(delivered).toHaveBeenCalledWith(["r1", "r2"], undefined);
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

  it("resolves when a space has nothing to deliver yet", async () => {
    const delivered = async () => ({
      members: [{ id: "r1", status: "nothing-to-deliver-yet" as const }],
    });
    await expect(
      waitForKeyDeliveries(delivered, [row("r1", "bob")], undefined),
    ).resolves.toBeUndefined();
  });

  it("passes what is left of the wait to the runtime and rejects when it timed out", async () => {
    const delivered = vi.fn(async () => ({ timedOut: true as const }));
    const error = await waitForKeyDeliveries(delivered, [row("r1", "bob")], 50).catch(
      (error: unknown) => error,
    );
    expect(delivered).toHaveBeenCalledWith(["r1"], 50);
    expect(error).toBeInstanceOf(WriteWaitTimeoutError);
    expect((error as WriteWaitTimeoutError).tier).toBe("global");
  });

  it("resolves a wait for written rows alone if the encryption handle closed", async () => {
    const closed = new EncryptionError("closed", "The encryption handle is closed");
    const delivered = vi.fn(async () => {
      throw closed;
    });
    await expect(waitForKeyDeliveries(delivered, [], undefined, ["w1"])).resolves.toBeUndefined();
    expect(delivered).toHaveBeenCalledWith(["w1"], undefined);
    await expect(
      waitForKeyDeliveries(delivered, [row("r1", "bob")], undefined, ["w1"]),
    ).rejects.toBe(closed);
    const other = new EncryptionError("error", "something else");
    await expect(
      waitForKeyDeliveries(
        async () => {
          throw other;
        },
        [],
        undefined,
        ["w1"],
      ),
    ).rejects.toBe(other);
  });

  it("treats nothing left of the wait as timed out without asking the runtime", async () => {
    const delivered = vi.fn(async () => ({ members: [] }));
    for (const left of [0, -5]) {
      const error = await waitForKeyDeliveries(delivered, [row("r1", "bob")], left).catch(
        (error: unknown) => error,
      );
      expect(error).toBeInstanceOf(WriteWaitTimeoutError);
    }
    expect(delivered).not.toHaveBeenCalled();
  });
});

describe("waitForKeyDeliveries for written rows", () => {
  it("resolves when the write created no key: the runtime has nothing for it", async () => {
    const delivered = vi.fn(async (rows: string[]) => ({
      members: rows.map((id) => ({ id, status: "none" as const })),
    }));
    await waitForKeyDeliveries(delivered, [], undefined, ["w1"]);
    expect(delivered).toHaveBeenCalledWith(["w1"], undefined);
  });

  it("rejects with each member the key's first write left to later", async () => {
    const member = row("m1", "carol");
    const delivered = async () => ({
      members: [
        {
          id: "w1",
          status: "pending" as const,
          reason: "no-sealing-key: x",
          pending: [{ row: member, reason: "no-sealing-key: x" }],
        },
      ],
    });
    const error = await waitForKeyDeliveries(delivered, [], undefined, ["w1"]).catch(
      (error: unknown) => error,
    );
    expect(error).toBeInstanceOf(KeyDeliveryPendingError);
    expect((error as KeyDeliveryPendingError).members).toEqual([
      { row: member, reason: "no-sealing-key: x" },
    ]);
  });

  it("names the written rows' transaction to the runtime", async () => {
    const delivered = vi.fn(async (rows: string[]) => ({
      members: rows.map((id) => ({ id, status: "none" as const })),
    }));
    await waitForKeyDeliveries(delivered, [row("r1", "bob")], undefined, ["w1"], "tx-1");
    expect(delivered).toHaveBeenCalledWith(["r1", "w1"], undefined, "tx-1");
  });

  it("asks the runtime with no time left instead of timing out a written row", async () => {
    const delivered = vi.fn(async () => ({ members: [{ id: "w1", status: "none" as const }] }));
    await waitForKeyDeliveries(delivered, [], 0, ["w1"]);
    expect(delivered).toHaveBeenCalledWith(["w1"], 0);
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

  it("rejects with the pending members and the wait's value", async () => {
    const pending = new KeyDeliveryPendingError([{ row: row("r1", "bob"), reason: "offline" }]);
    const result = setAfterGlobalWait(
      new WriteResult({ created: "space-1" }, 1 as never, client()),
      async () => {
        throw pending;
      },
    );
    const error = await result
      .mapValue((value) => value.created)
      .wait({ tier: "global" })
      .catch((error: unknown) => error);
    expect(error).toBeInstanceOf(KeyDeliveryPendingError);
    expect((error as KeyDeliveryPendingError).value).toBe("space-1");
    expect((error as KeyDeliveryPendingError).members).toEqual(pending.members);
  });

  it("keeps the stack of the delivery wait that rejected", async () => {
    function rejectDelivery(): never {
      throw new KeyDeliveryPendingError([{ row: row("r1", "bob"), reason: "offline" }]);
    }
    const result = setAfterGlobalWait(new WriteResult(1, 1 as never, client()), async () =>
      rejectDelivery(),
    );
    const error = (await result
      .wait({ tier: "global" })
      .catch((error: unknown) => error)) as KeyDeliveryPendingError;
    expect(error).toBeInstanceOf(KeyDeliveryPendingError);
    expect(error.value).toBe(1);
    expect(error.stack).toContain("rejectDelivery");
    expect(error.stack).not.toContain("withValue");
  });
});
