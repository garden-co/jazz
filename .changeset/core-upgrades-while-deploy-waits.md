---
"jazz-tools": patch
---

A core whose store is busy (a slow query waiting on storage) now answers WebSocket upgrades and `/health` at once, also while a deployment waits for the store. Before, a deployment arriving then held one of the core's request threads until the store was free, and a core with one request thread (a one-vCPU Vercel Sandbox) answered nothing else meanwhile, so connections to it ended without reaching it.
