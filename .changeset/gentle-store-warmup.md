---
"jazz-tools": patch
---

Reading the store into memory after a cold start no longer holds up queries on a disk with a limited bandwidth or number of reads per second, such as most cloud volumes. The core now starts with one reader and adds more only while that reads the store faster, so a Vercel Drive still gets many readers and a limited disk one or two. Queries can still be somewhat slower until the store is read; `--warm-store false` or `vercel({ warm: false })` still turns it off.
