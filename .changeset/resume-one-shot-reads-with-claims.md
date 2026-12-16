---
"jazz-tools": patch
"jazz-napi": patch
---

One-shot reads from a session with claims now resume from where the client last settled, as subscriptions already do, instead of the server sending every row again. Every server session carries claims (an empty set when `authenticate` returns none), so before this change no one-shot read resumed, and an app's reopen re-downloaded rows it already held, such as each encrypted space's root row read by the background key pass. A read still resumes only when the session's bundle and claims are the same as when the client last settled; under other claims it opens fresh.

After upgrading the server, each client re-downloads its data once on its next sync, as a fresh client would. Later syncs resume as before.
