---
"jazz-tools": patch
---

**`jazz-ffi` (Swift, Kotlin, Go): an edit refused as `no {table} row {id}` now says why.** When an edit is refused because this device can't see or use the row yet, the message keeps its `no {table} row {id}` start and now ends with the original reason in parentheses. For example, `no tasks row … (NotObserved: key-pending: space … has no held key)` is a space whose key this device can't use yet, not a missing row. Code that matches the start of the message, or checks that it contains `no {table} row`, works as before.
