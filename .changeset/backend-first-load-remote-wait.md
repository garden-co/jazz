---
"jazz-tools": patch
---

A backend's local-first read with `firstLoadRemoteWaitMs` now waits for the server while the backend is still connecting. On a backend that had just started, it returned whatever was stored locally (often nothing) at once, however long it was told to wait. It still returns local data as soon as the connection attempt fails, and reads that don't set the option are unchanged.
