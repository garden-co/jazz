---
"jazz-tools": patch
---

**Native clients (`jazz-ffi`): a call inside a transaction now obeys its own time limit and cancel.** Through the C ABI, a call made with both `"tx"` and `"call"` obeyed only the control `txBegin` was called with, if any. Offline, a read at tier `remote` waited on after its own `timeoutMs` and after a `cancel`, and a write waiting for an encryption key waited out its full 10 seconds. Both now end with `interrupted` at the limit or the cancel, as they do outside a transaction.

After a call in a transaction was cut short, roll the transaction back. A read leaves nothing behind, but a write may be staged already: the error then says `"queued": true`, and a commit would apply the write. An `upsert` or `restore` in a serializable transaction can be cut short like that, because it reads the row back after staging it, and that read can wait for the server.
