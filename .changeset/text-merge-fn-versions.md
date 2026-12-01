---
"jazz-tools": patch
---

`jazz-text` versions its merge: `MERGE_FN` (1) and `merge(version, format, base, held, sent, budget)`, which refuses a version it doesn't implement with a typed `Unsupported` error. Version 1 is today's merge, byte for byte, and a frozen conformance corpus (`crates/jazz-text/fixtures/text_merge_vectors_v1.json`) pins it. Long, heavily edited values no longer recurse once per diff split, so they no longer overflow small stacks (WASM, iOS secondary threads).
