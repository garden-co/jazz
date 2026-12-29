---
"jazz-tools": patch
---

Schemas can declare partition roots and routing columns, together called sharding rules. They are part of the schema hash, migration snapshots and deployments, so changing only a routing declaration still produces a migration. They are not part of a schema version's id: devices on 2.0.0-beta.11 keep reading and syncing schemas that declare them. Unsharded schemas keep their existing hashes and ids.

Once a schema with a sharding rule is deployed, that server can't go back to 2.0.0-beta.11, even if you remove the rule again. Devices can go back, and keep their values and unsent changes. Servers of apps without sharding rules can go back too.

A store that already holds a sharded schema from a preview build does not open with this release. Set it up again: recreate the server's store, and clear the device's local data. Clearing it also deletes changes the device has not synced yet.

In Rust, use `TableSchemaBuilder::root()` and `.fk_column("team", "teams").routed_by("team")` to declare a partition root and route rows to it. Use `SchemaBuilder::try_build()` to handle invalid sharding declarations as errors. The existing `build()` method panics on invalid sharding declarations.
