---
"jazz-tools": patch
---

**Rust (`jazz-app-support`): read who created and last updated a row, and when.** `query.with_metadata()` reads each row as a `WithMetadata<Row>`: the row (its columns read through, `todo.title`) and its `metadata`, with `created_at`, `created_by`, `updated_at` and `updated_by`. Authors are a `RowAuthor` (`account`, and `identity` with `issuer` and `subject`), as TypeScript's. It works with `select`, `include`, `hop_to` and subscriptions, and inside an include's query. `created_by()` and `updated_by()` filter rows by account (`.eq(account)`, `.ne`, `.is_in`) or by exact login (`.identity_eq(&identity)`); like TypeScript, they can't be ordered by.
