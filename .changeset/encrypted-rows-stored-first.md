---
"jazz-tools": minor
---

A new encrypted row is now stored on the device and shown at once, without waiting for the server, if the device already has the space's key. In a space created moments earlier, it can still take a second or two online. Before, the first insert into a space after the app opened, came back online or a member was removed waited until the device had checked the space's key.

The check now follows, and the row is sent only after it. If the key was replaced meanwhile and the device has the new one by then, Jazz encrypts the row again under it. If the user was removed from the space, the row is refused with `permission_denied` after the insert returned, and is gone from the device: `.wait({ tier: "global" })` on the insert rejects then.

Updates, restores and streamed values still wait for the key first.

`pendingUploads` and the warnings about writes lost on sign-out or close no longer count the first key Jazz makes for an encrypted space or texts it merged by itself. Every transaction with a write of the app in it still counts.

A write that waits for its space's key before it is stored now counts in `pendingUploads` from the moment it is made: the first rows of a new space, and updates and restores while the key is being made or checked. A streamed value counts once it is stored. `waitForSync()` waits for it, and signing out waits up to 5 seconds.

For stored writes whose key hasn't come, signing out waits up to 5 seconds while online, then goes on with a warning. They stay on the device and upload once the account signs in there again and has the key. With `clearOnSignOut`, or a client that keeps its data only in memory, they are lost.
