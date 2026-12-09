---
"jazz-tools": patch
---

`db.encryption.keys.deliver()` now settles as soon as the link to the server drops, answering each space it could not serve with "this client is offline", instead of waiting for the next connection. This happened when the call came just before the client noticed the closed socket (on Node, typically its first outage). A space whose delivery was already committed when the link dropped is answered with "committed, but the authority's acceptance needs the link: this client is offline"; that delivery reaches the server with the next connection and is never made twice. Key acquisition, rotations, repairs and the check before an encrypted write likewise stop waiting when the link drops. The encryption runtime's diagnostic stage now names the step it is on (syncing the watched spaces, the delivery pass the app asked for) instead of showing "watching the account" for all of them.
