---
"jazz-tools": patch
---

E2EE: encrypted apps reopen, start and read faster in the browser. The private store bridge passes stored documents as bytes instead of base64, a JWT start opens the shared worker's store and server link while the page loads, and a first read of a space waits for fewer round trips.

`StoreTarget` gains two optional methods, `takeStoreRequestsWithBytes` and `replyStoreWithBytes`; a target without them is served as before.
