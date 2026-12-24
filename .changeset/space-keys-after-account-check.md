---
"jazz-tools": patch
---

A device goes on receiving space keys after its account is checked again. If the server sends account data older than what the device has verified, the device still refuses it and reports `delivery-failed` with `stale-state`. It now checks again by itself, with pauses of up to about half a minute, and then fetches the keys it's missing, without a restart or a new connection.

In native apps, a `ready-failed` report is no longer always final: when the server's account data is refused, the app gets the report once, the device goes on checking, and it can still become ready afterwards.
