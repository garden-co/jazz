---
"jazz-tools": patch
---

Fix: on Node, `db.encryption.members.add(...)` and `tx.encryption.members.add(...)` no longer fail with a transport error, losing the add, when called while offline. The check for an existing membership now reads this client's local data, as documented, instead of using the client's default read tier, which on Node is a remote read that fails offline. An offline add is recorded locally, as in the browser. The member row and the key delivery reach the server once the link is back.
