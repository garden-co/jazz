---
"jazz-tools": patch
---

A core now reads its store into the page cache right after it opens, with parallel reads and while it already serves, up to 70% of its memory. On a network disk (a Vercel Drive) this ends the minutes of slow, timing-out queries after a cold start in seconds. `/health` reports `warming` progress meanwhile. The warm-up runs on Linux; on macOS it needs a memory limit to be set, and it does not run on Windows. Turn it off with `jazz-tools server --warm-store false` (`JAZZ_WARM_STORE=0`) or `vercel({ warm: false })`.
