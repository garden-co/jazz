---
"jazz-tools": patch
---

A `vercel()` core's start-up line about its memory warning no longer reads like the warning itself. It now says `Memory warning armed: warns past 70% of 16384 MiB (11469 MiB)`, where it used to say `Memory warning: past 70% of 16384 MiB`. The warning proper still says the core "is running low on memory".
