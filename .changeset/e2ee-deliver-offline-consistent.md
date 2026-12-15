---
"jazz-tools": patch
---

`db.encryption.keys.deliver()` called while offline now always answers each held space with "this client is offline". Before, if the connection dropped just before the call, a space with nothing left to deliver could instead come back as an empty result (`delivered: 0, failed: 0`), depending on whether the database or the encryption runtime noticed the dropped connection first. The delivery pass now reads the members and deliveries it serves from the server only, and stops with the offline failure when the client goes offline, as it already did when the client knew it was offline. Hosts that never report the connection state keep the previous behaviour.
