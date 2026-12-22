---
"jazz-tools": patch
---

`jazz-tools migrations create` now always starts from the version `jazz-tools generate` last accepted. If you added or removed an index, ran `generate`, and then changed the schema again, `migrations create` started from the version before the index, and `generate` refused the result. This happened with single-column indexes, and with composite indexes in an app that already had migrations. In an app already stuck this way, run `migrations create` again: it writes the missing snapshot and migration.
