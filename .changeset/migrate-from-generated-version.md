---
"jazz-tools": patch
---

`jazz-tools migrations create` no longer gets stuck after an index. If you added an index that `jazz-tools generate` accepted without a migration, and then changed the schema again, `generate` refused the migration that `migrations create` wrote. `migrations create` now also records a composite index that `generate` accepted, so that `generate` accepts the result and the deploy keeps every row. In an app already stuck this way, run `migrations create` again, then `generate`.

Merging a branch that added an index works too, unless both branches also added the same column: keep both branches' `migrations/` files, then run `migrations create` and `generate`.

When `migrations create` can't remove a composite index yet, it now says so and prints the steps to take, instead of pointing back at `generate` or leaving the deploy to fail. Swapping a composite index for a single-column one works. `generate` also refuses a history with two first versions, which the server wouldn't start with.
