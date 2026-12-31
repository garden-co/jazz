---
"jazz-tools": patch
---

Read in a serializable transaction, or at a snapshot, on a client with hundreds of unsent writes. Such a read failed with "Expression tree is too large", because its SQL grew with each unsent write.
