---
"jazz-tools": patch
---

`jazz-tools migrations create` no longer gets stuck after an index. If you added an index that `jazz-tools generate` accepted without a migration, and then changed the schema again, `generate` refused the migration that `migrations create` wrote. `migrations create` now also records the version with the index, so that `generate` accepts the result and the deploy keeps every row, including after merging a branch with its own migration. In an app already stuck this way, run `migrations create` again, then `generate`.

Removing a composite index again in an app with migrations is now refused with the steps to take. Before, `generate` and `migrations create` pointed at each other, or the deploy failed.
