---
"jazz-tools": patch
---

Encrypted apps: a read that waits for the server now also waits, within the same time limit, for the keys of the rows it couldn't open. This covers a `Remote` read, a read with `firstLoadRemoteWaitMs`, and a subscription whose first result waits for the server. Before, such a read answered as soon as the server did. A row whose space key the device didn't hold yet was left out and reported `key-pending`, and a one-shot read never got it. Now the device fetches the delivered key first, so the row is in the answer, or in the subscription's first result. A key that doesn't arrive in time still leaves the row out, reported as before, and the read answers at its deadline. The keys stay stored on the device, so the same read answers the same offline and after a restart. `LocalOnly` reads, `LocalFirst` reads without a wait, and plain live subscriptions are unchanged: they answer at once and add the row once its key arrives.
