---
"jazz-tools": patch
---

A server that admits a new schema version now ends its sync sessions with a retryable "reconnect later", instead of restating every live subscription in place. Clients reconnect and resume, so they are sent only what changed rather than every subscription's result again. A schema change on a server with large subscriptions no longer makes its memory spike by about the size of every result times every client.
