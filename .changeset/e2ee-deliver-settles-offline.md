---
"jazz-tools": patch
---

`db.encryption.keys.deliver()` now settles as soon as the link to the server drops, answering each space it could not serve with "this client is offline", instead of waiting for the next connection. This happened when the call came just before the client noticed the closed socket (on Node, typically its first outage). The encryption runtime's diagnostic stage now names the step it is on (syncing the watched spaces, the delivery pass the app asked for) instead of showing "watching the account" for all of them.
