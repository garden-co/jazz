---
"jazz-tools": patch
"jazz-napi": patch
---

A subscription now resumes from where the client last settled only when the session's identity is also the same as then, besides its bundle and claims; under another identity it opens fresh.

After upgrading the server, each client re-downloads its data once on its next sync, as a fresh client would. Later syncs resume as before.
