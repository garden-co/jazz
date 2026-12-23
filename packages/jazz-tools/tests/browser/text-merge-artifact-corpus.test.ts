import { describe, expect, it } from "vitest";
import corpusText from "../../../../crates/jazz-text/fixtures/text_merge_vectors_v1.json?raw";
import { loadWasmModule } from "../../src/runtime/wasm-loader.js";

type TextMergeCorpus = {
  format: string;
  merge_fn: number;
  default_budget: number;
  vectors: Array<{
    name: string;
    format: string;
    base: string;
    held: string;
    sent: string;
    budget?: number;
    result: string | null;
  }>;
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

// The text merge must give the same bytes on every platform (E2EE §5.7,
// "Determinism"): the browser's WASM artifact reproduces merge-function
// version 1's frozen corpus (crates/jazz-text/conformance), vector for vector.
// src/runtime/native-runtime/text-merge-artifact-corpus.test.ts runs it
// through NAPI and WASM in Node.
describe("text merge artifact corpus in the browser", () => {
  it("reproduces every pinned text merge through the browser WASM artifact", async () => {
    const corpus = JSON.parse(corpusText) as TextMergeCorpus;
    expect(corpus.format).toBe("jazz-text-merge-vectors-v1");
    expect(corpus.vectors.length).toBeGreaterThan(1000);
    const wasm = (await loadWasmModule()) as unknown as TextMergeArtifact;
    const mismatches = corpus.vectors.filter(
      (vector) =>
        (wasm.__testTextMergeVector(
          corpus.merge_fn,
          vector.format,
          vector.base,
          vector.held,
          vector.sent,
          String(vector.budget ?? corpus.default_budget),
        ) ?? null) !== vector.result,
    );
    expect(mismatches.map((vector) => vector.name)).toEqual([]);
  });
});
