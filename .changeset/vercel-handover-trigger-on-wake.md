---
"jazz-tools": patch
---

`vercel()`: a function instance's first request now starts a due handover right away. A cold instance reaches the running core through a wake, which didn't trigger the handover, so it waited for a later check or the 30-second keepalive.
