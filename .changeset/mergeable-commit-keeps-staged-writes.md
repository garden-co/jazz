---
"jazz-tools": patch
---

Committing a mergeable transaction no longer writes its rows a second time: the commit keeps what staging already wrote, and checks it as before.

**Times:** such a transaction's rows now take their time from when its first write was staged, not from when it committed. In a server's own database that is `$createdAt`, `$updatedAt` and `$acceptedAt`. In a client with a file store it is `$createdAt` and `$updatedAt` until the server accepts the commit and stamps its own time, as before; a client's in-memory store already did this. If anything else used the store in between, the commit still applies the writes again, at the commit time.
