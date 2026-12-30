---
"jazz-tools": patch
---

A serializable transaction that conflicts while it reads now rejects with a `PersistedWriteRejectedError` with code `transaction_conflict`, as one that conflicts when it commits does. On a thin client, a conflict at commit is one too. Before, both were other errors with the same code, so retry code that checks for the class missed them. In Effect, both fail with `JazzWriteRejected`; reads inside a `serializableTransaction` now have it in their error type. Effect code that names the error type of a serializable transaction, or passes its `tx` to a helper typed for `JazzDb`, may need `JazzWriteRejected` added there. So may a helper that takes a `JazzTransaction` and names only `JazzError`; one used only in an ordinary `transaction` can take `JazzTransaction<JazzError>` instead. Removing a member of an encrypted space and the Better Auth adapter now retry these conflicts as well. The adapter gives up after 20 attempts, with a short random pause between them.
