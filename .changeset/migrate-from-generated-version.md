---
"jazz-tools": patch
---

`jazz-tools migrations create` no longer gets stuck after an index. If you added an index that `jazz-tools generate` accepted without a migration, and then changed the schema again, `generate` refused the migration that `migrations create` wrote. `migrations create` now also records a composite index that `generate` accepted, so that `generate` accepts the result and the deploy keeps every row. In an app already stuck this way, run `migrations create` again, then `generate`.

Merging a branch that added an index works too, when you keep both branches' `migrations/` files and run `migrations create`, then `generate`.

`migrations create` now refuses to remove a composite index in an app with migrations, or to go back to an earlier version, and prints the steps to take. Before, `generate` and `migrations create` pointed at each other, or the deploy failed. `generate` also refuses a history with two first versions, which the server wouldn't start with.
