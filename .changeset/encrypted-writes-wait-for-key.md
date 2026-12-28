---
"jazz-tools": minor
---

Encrypted writes to a space now wait on the device until the server has accepted the space's key and another member has been sent it, or no other member can receive it yet. If the server refuses the key or another member's key came first, Jazz encrypts the writes again under the space's own key and then sends them.

A write after a refused key is no longer refused at once. The device accepts it, and if the user isn't a member of the space, it is refused with `permission_denied` once the server has shown that. Its rows then go back to what they were.

`onReport` tells the app `writes-wait-for-space-key` when only another member can create the key, and `unchecked-space-key` when it can't check a member's key. `db.encryption.waitingWrites` lists the writes that wait and can discard one. Swift, Kotlin and Go have the same calls, and Rust apps can use `encryption().call("waitingWrites", ...)`.

A wait at the global tier for such a write lasts until the server has accepted the row. A one-shot server read waits for this device's first writes to a new space, so it still shows them.

On React Native, a one-shot server read now also fetches the keys its rows need before it answers.
