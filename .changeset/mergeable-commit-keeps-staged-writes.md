---
"jazz-tools": patch
---

Committing a mergeable transaction no longer writes its rows a second time: the commit keeps what staging already wrote, and checks it as before. On an authority, such a transaction's rows now take `$createdAt` and `$updatedAt` from when its first write was staged, not from when it committed. If anything else used the store in between, the commit still applies the writes again, at the commit time.
