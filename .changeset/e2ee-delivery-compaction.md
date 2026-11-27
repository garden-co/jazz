---
"jazz-tools": patch
---

Encrypted spaces now delete key deliveries that no member needs any more, so their number grows with members rather than with members × rotations. After a rotation, the account that rotated removes the replaced version's deliveries once the new key has been delivered. `db.encryption.keys.compact(space)` clears older ones, for example in existing spaces, and returns `{ deleted, complete }`; a failed automatic run is reported as `compaction-failed`. The server only lets a delivery be deleted once its recipient has a later key version reached through ordinary rotations, or has left the space. Clients also keep the deliveries of versions a recovery rotation skipped. The server removes deleted deliveries and their history after 30 days (`JAZZ_PURGE_HORIZON_MS`). The permissions Jazz derives for encrypted apps change, so the app's next deploy publishes a new permissions bundle.
