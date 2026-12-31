/**
 * Measurements of whole example apps that CodSpeed does not run: how much data
 * an app held in a memory test, and the memory it needed. Load times are on
 * CodSpeed (dev/benchmarks/example-load-times) and come from the perf timeline
 * like every other benchmark. Each set records the build and method it came
 * from; re-run the named harness and replace the numbers.
 */

export type MemoryTest = {
  /** The data shape that grows. */
  scenario: string;
  /** The largest amount that was fully measured, in the app's own unit. */
  held: number;
  unit: string;
  /** The server's highest memory use at any size up to `held`, in MiB, rounded up. */
  serverPeakMiB: number;
};

export type MemoryTestSet = {
  measured: string;
  build: string;
  limits: string;
  method: string;
  /** Repository-relative harness directory, once it is on main. */
  harness: string | null;
  byExample: Record<string, MemoryTest[]>;
};

// https://github.com/garden-co/jazz/actions/runs/52378011656: no limit was
// reached. "Many labels" stopped when an import step at 9,185 labels timed out.
export const memoryTests: MemoryTestSet = {
  measured: "2026-12-28",
  build: "2.0.0-beta.10",
  limits: "1 GiB for the server and 512 MiB of growth for a client",
  method:
    "The data is imported in growing steps. At each size, app users edit it through the app's permission policies, and the server restarts while users reconnect.",
  harness: "dev/benchmarks/memory-ceiling",
  byExample: {
    "big-label": [
      {
        scenario: "Many labels on one server",
        held: 7065,
        unit: "labels",
        serverPeakMiB: 47,
      },
      {
        scenario: "One label growing",
        held: 985518,
        unit: "releases",
        serverPeakMiB: 119,
      },
    ],
  },
};
