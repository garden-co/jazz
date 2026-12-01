import { readFileSync } from "node:fs";

import { describe, expect, it } from "vitest";

import { hasJazzNapiBuild, loadNapiModule } from "../testing/napi-runtime-test-utils.js";
import { hasJazzWasmBuild, loadWasmModuleForTest } from "../testing/wasm-runtime-test-utils.js";

type Vector = {
  name: string;
  format: string;
  base: string;
  held: string;
  sent: string;
  budget?: number;
  result: string | null;
};
type TextMergeCorpus = {
  format: string;
  merge_fn: number;
  default_budget: number;
  vectors: Vector[];
};

type TextMergeArtifact = {
  __testTextMergeVector(
    mergeFn: number,
    format: string,
    base: string,
    held: string,
    sent: string,
    budget: string,
  ): string | null | undefined;
};

// `crates/jazz-text/fixtures/text_merge_vectors_v1.json` freezes merge-function
// version 1's results (crates/jazz-text/conformance). Every artifact that
// merges text must reproduce each vector byte for byte (E2EE §5.7,
// "Determinism"): here the freshly built NAPI and WASM artifacts run them
// through their own jazz-text, not a JavaScript mirror.
describe("text merge artifact corpus", () => {
  // Locally it needs both builds; in CI it never skips, so a shard without
  // them fails instead of passing with no coverage.
  it.skipIf(!process.env.CI && (!hasJazzNapiBuild() || !hasJazzWasmBuild()))(
    "reproduces every pinned text merge through NAPI and WASM",
    async () => {
      const corpus = textMergeCorpus();
      expect(corpus.format).toBe("jazz-text-merge-vectors-v1");
      expect(corpus.merge_fn).toBe(1);
      expect(corpus.vectors.length).toBeGreaterThan(1000);
      const [napi, wasm] = await Promise.all([
        // Test-only exports (`skip_typescript` in napi-rs).
        loadNapiModule() as Promise<unknown> as Promise<TextMergeArtifact>,
        loadWasmModuleForTest() as Promise<unknown> as Promise<TextMergeArtifact>,
      ]);
      for (const [name, artifact] of [
        ["napi", napi],
        ["wasm", wasm],
      ] as const) {
        const mismatches = corpus.vectors.filter((vector) => {
          const got =
            artifact.__testTextMergeVector(
              corpus.merge_fn,
              vector.format,
              vector.base,
              vector.held,
              vector.sent,
              String(vector.budget ?? corpus.default_budget),
            ) ?? null;
          return got !== vector.result;
        });
        expect(
          mismatches.map((vector) => vector.name),
          `${name}: vectors merged differently`,
        ).toEqual([]);
        // A version the artifact doesn't implement is refused, not merged.
        expect(
          () => artifact.__testTextMergeVector(2, "plain", "a", "b", "c", "100"),
          name,
        ).toThrow(/not supported/);
      }
    },
  );
});

function textMergeCorpus(): TextMergeCorpus {
  return JSON.parse(
    readFileSync(
      new URL(
        "../../../../../crates/jazz-text/fixtures/text_merge_vectors_v1.json",
        import.meta.url,
      ),
      "utf8",
    ),
  ) as TextMergeCorpus;
}
