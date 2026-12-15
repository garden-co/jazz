import { describe, expect, it, vi } from "vitest";
import { ThinRuntime } from "./thin-runtime.js";

function queuedWrite() {
  // Without a connection, the write is queued until the runtime is closed.
  // Closing then gives the write a known not-sent outcome, independent of a
  // caller's wait; no native engine, socket or timers are needed.
  const runtime = new ThinRuntime({
    todos: { columns: [{ name: "title", column_type: { type: "Text" }, nullable: false }] },
  });
  const result = runtime.insert("todos", { title: { type: "Text", value: "one" } });
  if (result.kind !== "committed") throw new Error("expected a standalone write");
  const txId = result.txId;
  const report = vi.fn();
  runtime.onMutationError(report);
  return { runtime, txId, report };
}

describe("thin write outcome observation", () => {
  it("reports a later failure after all waits have been cancelled", async () => {
    const { runtime, txId, report } = queuedWrite();
    const control = new AbortController();
    const first = runtime.waitForTransaction(txId, "global", { signal: control.signal });
    const second = runtime.waitForTransaction(txId, "global", { signal: control.signal });
    await Promise.resolve();
    const cancelled = new Error("wait timed out");
    control.abort(cancelled);
    await Promise.all([
      expect(first).rejects.toBe(cancelled),
      expect(second).rejects.toBe(cancelled),
    ]);
    expect(report).not.toHaveBeenCalled();

    runtime.close();
    await runtime.waitForPendingWrites();
    expect(report).toHaveBeenCalledOnce();
    expect(report).toHaveBeenCalledWith(expect.objectContaining({ code: "not_sent" }));
  });

  it("does not count a wait that had already been cancelled", async () => {
    const { runtime, txId, report } = queuedWrite();
    const cancelled = new Error("wait timed out");
    await expect(
      runtime.waitForTransaction(txId, "global", { signal: AbortSignal.abort(cancelled) }),
    ).rejects.toBe(cancelled);

    runtime.close();
    await runtime.waitForPendingWrites();
    expect(report).toHaveBeenCalledOnce();
  });

  it("reports a failure whose only wait is cancelled in the same tick it arrives", async () => {
    const { runtime, txId, report } = queuedWrite();
    const control = new AbortController();
    const wait = runtime.waitForTransaction(txId, "global", { signal: control.signal });
    await Promise.resolve();
    const cancelled = new Error("wait timed out");
    // The write fails, and before its outcome reaches the wait, the wait ends.
    runtime.close();
    control.abort(cancelled);
    await expect(wait).rejects.toBe(cancelled);
    await runtime.waitForPendingWrites();
    expect(report).toHaveBeenCalledOnce();
    expect(report).toHaveBeenCalledWith(expect.objectContaining({ code: "not_sent" }));
  });

  it("counts the concurrent wait that received the actual write failure", async () => {
    const { runtime, txId, report } = queuedWrite();
    const cancelled = new AbortController();
    const remaining = new AbortController();
    const first = runtime.waitForTransaction(txId, "global", { signal: cancelled.signal });
    const second = runtime.waitForTransaction(txId, "global", { signal: remaining.signal });
    await Promise.resolve();
    cancelled.abort(new Error("wait timed out"));
    await expect(first).rejects.toBe(cancelled.signal.reason);

    runtime.close();
    await expect(second).rejects.toMatchObject({ name: "ThinRequestNotSentError" });
    // A caller aborts its wait control in finally, including following a
    // rejection it received. This cannot undo observation of that outcome.
    remaining.abort();
    await runtime.waitForPendingWrites();
    expect(report).not.toHaveBeenCalled();
  });

  it("an observe-only wait is not responsible for reporting failures", async () => {
    const { runtime, txId, report } = queuedWrite();
    const wait = runtime.waitForTransaction(txId, "global", {
      signal: new AbortController().signal,
      observeOnly: true,
    });
    await Promise.resolve();

    runtime.close();
    await expect(wait).rejects.toMatchObject({ name: "ThinRequestNotSentError" });
    await runtime.waitForPendingWrites();
    expect(report).toHaveBeenCalledOnce();
  });

  it("counts a wait without a cancellation signal as an observation", async () => {
    const { runtime, txId, report } = queuedWrite();
    const wait = runtime.waitForTransaction(txId, "global");
    await Promise.resolve();

    runtime.close();
    await expect(wait).rejects.toMatchObject({ name: "ThinRequestNotSentError" });
    await runtime.waitForPendingWrites();
    expect(report).not.toHaveBeenCalled();
  });
});

describe("thin rejection reports", () => {
  it("reports a failure a wait took only to a callback that asked for handled ones", async () => {
    const runtime = new ThinRuntime({
      todos: { columns: [{ name: "title", column_type: { type: "Text" }, nullable: false }] },
    });
    const result = runtime.insert("todos", { title: { type: "Text", value: "one" } });
    if (result.kind !== "committed") throw new Error("expected a standalone write");
    const tracing = vi.fn();
    runtime.onMutationError(tracing, { includeHandled: true });
    const wait = runtime.waitForTransaction(result.txId, "global");

    runtime.close();
    await expect(wait).rejects.toMatchObject({ name: "ThinRequestNotSentError" });
    await runtime.waitForPendingWrites();

    expect(tracing).toHaveBeenCalledOnce();
    expect(tracing).toHaveBeenCalledWith(
      expect.objectContaining({
        code: "not_sent",
        handled: true,
        rows: [{ table: "todos", id: result.id }],
      }),
    );
  });

  it("names the rows of a failure no wait took, as not handled", async () => {
    const { runtime, txId, report } = queuedWrite();
    runtime.close();
    await runtime.waitForPendingWrites();
    expect(report).toHaveBeenCalledOnce();
    const [event] = report.mock.calls[0]!;
    expect(event).toMatchObject({ transaction: { transactionId: txId }, handled: false });
    expect(event.rows).toEqual([{ table: "todos", id: expect.any(String) }]);
    expect(event.detail).toBeUndefined();
  });
});
