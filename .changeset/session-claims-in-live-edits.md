---
"jazz-tools": patch
"jazz-napi": patch
---

A live query that asks for a text or bytes column's edits now receives them when another session of the same account is open with different claims. Before, such an update could arrive without its edits, and the reader took the whole value instead.
