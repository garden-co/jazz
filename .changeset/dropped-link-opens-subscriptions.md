---
"jazz-tools": patch
---

A local-first subscription with `firstLoadRemoteWaitMs` now shows local data as soon as the connection it waits on drops. When nothing else was happening in the app, its first callback could come much later, up to the end of the wait. Subscriptions wait as long as before while the connection is up.
