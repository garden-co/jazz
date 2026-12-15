---
"jazz-tools": patch
---

Fix: on Node, `db.encryption.members.add(...)` and `tx.encryption.members.add(...)` no longer fail with a transport error, losing the add, when called while offline, and `db.encryption.members.list(...)` no longer fails offline. These reads used to take the client's default read tier, which on Node is a remote read that fails offline. They now read local-first in every environment: online, each read waits up to 5 seconds for the server's answer, so a device with a fresh store still sees memberships made elsewhere; offline, each reads this client's local data at once. An offline add is recorded locally, as in the browser, and the member row and the key delivery reach the server once the link is back.
