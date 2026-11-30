import { describe, expect, it, vi } from "vitest";
import { MEMORY_WARNING_HEADER, takeMemoryWarning } from "./vercel-store.js";

// A vercel() core sets MEMORY_WARNING_HEADER on its responses while its
// memory runs low; the backend in front of it logs that, and never passes
// the header on to browsers.
describe("vercel() core memory warning", () => {
  const warning =
    "app 0000 (core jazz-prj-1-production) is running low on memory: the store holds 900 MiB in memory and live subscriptions hold 40000 rows (about 600 MiB)";

  it("logs the core's memory warning at most once per 10 minutes per process, and never passes the header on", () => {
    const warn = vi.fn();
    const headers = [
      ["content-type", "application/json"],
      [MEMORY_WARNING_HEADER, warning],
    ];
    const start = 1_000_000_000;
    // Without the header: nothing to say, and the headers are left alone.
    const plain = [["content-type", "application/json"]];
    expect(takeMemoryWarning(plain, start, warn)).toBe(plain);
    expect(warn).not.toHaveBeenCalled();

    expect(takeMemoryWarning(headers, start, warn)).toEqual([["content-type", "application/json"]]);
    expect(warn).toHaveBeenCalledTimes(1);
    expect(warn).toHaveBeenCalledWith(`jazz: ${warning}`);

    // Still running low: the header keeps coming, the log doesn't.
    expect(takeMemoryWarning(headers, start + 60_000, warn)).toEqual([
      ["content-type", "application/json"],
    ]);
    takeMemoryWarning(headers, start + 9 * 60_000, warn);
    expect(warn).toHaveBeenCalledTimes(1);

    takeMemoryWarning(headers, start + 10 * 60_000, warn);
    expect(warn).toHaveBeenCalledTimes(2);
  });
});
