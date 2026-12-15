---
"jazz-tools": minor
---

Behaviour change: a wait at the global tier for a write that added members to an encrypted space now also waits for their key deliveries, and can reject where it used to resolve. This covers `db.encryption.members.add(...).wait({ tier: "global" })` and `.wait({ tier: "global" })` on a transaction that added members with `tx.encryption.members.add` (such as the one creating a space with its members). Before, the wait settled once the member row reached the server, and the delivery followed in a later pass (or the next session of a device holding the key, if the client closed first).

The adding device now delivers to exactly the accounts the write added, in batches of up to 100 deliveries (one per member and key version the member lacks), before its usual pass over the space; `timeoutMs` covers the delivery too. A space with no key yet has nothing to deliver, and the wait resolves.

When a delivery can't be made now (offline, an account without a sealing key yet, an account history this client can't read, or a device that doesn't hold the space's key) the wait rejects with the new `KeyDeliveryPendingError`, which lists each pending member row with its reason and carries the wait's `value` (the member row, or the transaction's result, which the rejection would otherwise hide). The member was added all the same and its delivery stays queued: don't retry the add. Waiting again waits for the delivery again. A wait at the local tier is unchanged.
