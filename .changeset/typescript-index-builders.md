---
"jazz-tools": patch
---

Declare vector and point columns and their indexes in `schema.ts`. `s.vector(384)` and `s.point()` are the column builders. On a table, `.textIndex("search", { title: 4, body: { weight: 1, length: 256 } }, { analyzer: "jazz-text/1:en" })`, `.vectorIndex("similar", "embedding", { metric: "cosine" })` and `.geoIndex("near", "location")` add the indexes. `analyzer` and `metric` are required, because both are part of the schema's id.
