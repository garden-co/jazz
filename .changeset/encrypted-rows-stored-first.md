---
"jazz-tools": minor
---

A new encrypted row is now stored on the device and shown at once, without waiting for the server, if the device already has the space's key. In a space created moments earlier, it can still take a second or two online. Before, the first insert into a space after the app opened, came back online or a member was removed waited until the device had checked the space's key.

The check now follows, and the row is sent only after it. If the key was replaced meanwhile and the device has the new one by then, Jazz encrypts the row again under it. If the user was removed from the space, the row is refused with `permission_denied` after the insert returned, and is gone from the device: `.wait({ tier: "global" })` on the insert rejects then.

Updates, restores and streamed values still wait for the key first.

`pendingUploads` and the warnings about writes lost on sign-out or close no longer count the first key Jazz makes for an encrypted space or texts it merged by itself. Every transaction with a write of the app in it still counts.
