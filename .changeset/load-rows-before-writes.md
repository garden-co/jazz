---
"jazz-tools": patch
---

**Writes load the row they need.** A write to a row that the client hadn't loaded, for example after a restart, used to fail in a transaction with `not_observed` or `serialization_conflict`. `restore`, `updateStreaming` and an `upsert` with only some columns failed outside transactions too. The client now reads the row from the server first, then makes the write, in TypeScript, Rust, Swift, Kotlin, Go and React Native. A backend's `forUser` handles still need the row read first.

- **A missing row is reported later:** when the server sends no such row, the transaction's next read or its commit fails, instead of the write call itself. Writes made meanwhile keep their order.
- **Offline,** such a write still fails at once inside a transaction. While the connection is up or on its way, it gives up after 10 seconds.
- **Rows load one at a time.** Before changing many rows in one transaction, read them in one query.
- **`restore`** loads the deleted row under the table's `read` rule, like any other read.
