/** Documentation of ONE timed harness iteration, not inferred from table size. */
export type BenchmarkMetadata = {
  name: string;
  /** Native suites use Divan; browser user flows use Vitest and Playwright. */
  harness?: "divan" | "vitest";
  title: string;
  description: string;
  fixture: string;
  storage: string;
  includes: string[];
  excludes: string[];
  work: { count: number; unit: string; explanation: string };
  source: string;
};

export function throughput(seconds: number, work: BenchmarkMetadata["work"]): number | null {
  if (!Number.isFinite(seconds) || seconds <= 0 || !Number.isFinite(work.count) || work.count <= 0)
    return null;
  return work.count / seconds;
}
