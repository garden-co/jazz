---
"jazz-tools": patch
"jazz-napi": patch
"jazz-wasm": patch
"jazz-rn": patch
---

Add a `vector` column type and indexes for word, nearest-neighbour and geographic search.

- A vector column is declared as `{ "vector": 384 }` in `jazz.app.json`, with 1 to 4096 dimensions. Its value is a `Float32Array` in TypeScript, where writes and filters also take a `number[]`, and a `Vec<f32>` in Rust. A write with the wrong length or a non-finite element is refused. Filters compare whole vectors bit for bit (`eq`, `ne`, `in`, `notIn`).
- A table's `indexes` in `jazz.app.json` can now hold a text index over string columns, a vector index or a geo index over a `point` column. Existing rows are indexed when a store first opens the new schema.

There is no TypeScript method for running a search yet. A store that has opened a schema with a vector column, a point column or one of these indexes cannot go back to an earlier version. Schemas without them keep their ids.
