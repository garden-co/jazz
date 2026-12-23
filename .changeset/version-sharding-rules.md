---
"jazz-tools": patch
---

Include partition roots and routing columns in schema versions, migration snapshots and deployments. Changing only a routing declaration now produces a migration. Unsharded schemas keep their existing hashes.

In Rust, use `TableSchemaBuilder::root()` and `.fk_column("team", "teams").routed_by("team")` to declare a partition root and route rows to it. Use `SchemaBuilder::try_build()` to handle invalid sharding declarations as errors. The existing `build()` method panics on invalid sharding declarations.
