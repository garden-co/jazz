---
"jazz-tools": patch
---

A bare Node script that opens an encrypted app with `createJazzClient` (or signs in with `refresh()`) no longer exits with code 13 ("unsettled top-level await") while the encryption runtime loads or makes its device. The runtime's store wake now holds Node's event loop while the runtime waits for the private store to answer, and releases it once idle, so a script still exits on its own.
