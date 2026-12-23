---
"jazz-tools": minor
---

Behaviour change: a wait at the global tier for the encrypted write that creates a space's first key (an insert, update, upsert, streaming write or transaction) now also waits for the key deliveries to the space's members, and rejects with `KeyDeliveryPendingError` when one can't be made now. Before, members added before that write got the key only in a later pass, or in the writer's next session if it closed first. Waits for writes that create no key are unchanged.
