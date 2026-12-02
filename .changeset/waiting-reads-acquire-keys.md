---
"jazz-tools": patch
---

**Behaviour change for encrypted apps: reads that wait for the server now also wait for missing keys.** This covers a `Remote` read, a read with `firstLoadRemoteWaitMs`, and a subscription whose first result waits for the server.

- **Before:** such a read answered as soon as the server did. A row whose space key the device didn't hold yet was left out and reported `key-pending`, and a one-shot read never got it.
- **Now:** the device first fetches the key delivered to it, so the row is in the answer, or in the subscription's first result.
- **Bounds:** a read with `firstLoadRemoteWaitMs` waits no longer than that. A `Remote` read waits for keys at most 15 s (`REMOTE_WAIT_LIMIT`).
- **Several spaces:** if a read is missing keys in several spaces, they are fetched one after another, about one server round trip each, within the same bound. A first load across many spaces may come closer to its timeout.
- **When a key doesn't arrive in time:** the row is still left out and reported as before, and the read answers at its bound.
- **Offline and after a restart:** fetched keys stay stored on the device, so the same read answers the same.
- **Unchanged:** `LocalOnly` reads, `LocalFirst` reads without a wait, and plain live subscriptions answer at once and add the row once its key arrives.
