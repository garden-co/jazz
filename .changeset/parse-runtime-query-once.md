---
"jazz-tools": patch
---

Parse `queryJson` once per query and subscription across `NativeRuntimeAdapter` and `ThinRuntime`, avoid JSON round-trips in `limitQueryToOne` and relation-IR translation, and skip redundant auth JSON parsing on connected remote queries.
