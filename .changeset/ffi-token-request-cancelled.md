---
"jazz-tools": patch
---

C hosts can call `jazz_token_request_cancelled()` on a token callback's thread to learn that Jazz has stopped waiting for its answer. This lets a host stop an in-flight credential fetch after a cancelled or timed-out request.
