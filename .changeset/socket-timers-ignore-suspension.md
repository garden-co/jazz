---
"jazz-tools": patch
---

A backend on serverless functions (Vercel, Lambda) no longer gives up a connection to its core because the function was frozen between requests. The 10 s handshake timeout and the heartbeat silence check now ignore time the process spent suspended: a timer that fires late waits for one more second awake, so the server's hello or heartbeat that arrived meanwhile is read first. A link that died while the function was frozen (a proxy or NAT dropped it without a close) is now replaced within about a second of the next request, instead of after 120 s of silence, during which queries failed with "Timed out waiting for query coverage" after 15 s. A timed-out connection now says which step it was stuck in (whether the socket ever opened) and for how long the process was suspended.
