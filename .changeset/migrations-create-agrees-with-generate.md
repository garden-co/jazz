---
"jazz-tools": patch
---

`jazz-tools migrations create` and `jazz-tools generate` now decide by the same rule whether a schema change needs a new version. Adding a composite index, `.history("latest")` or a `.merge(...)`, reordering columns or changing a default could leave an app stuck: `generate` asked for a migration, and `migrations create` said none was needed. `migrations create` now writes the empty migration `generate` asks for. In an app already stuck this way, run `migrations create` again to get it. Single-column indexes still need no migration.
