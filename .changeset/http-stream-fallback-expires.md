---
"jazz-tools": patch
---

The HTTP stream fallback no longer holds a client for good after WebSocket upgrades failed or hung at a backend that upgrades them (say, while its core restarted): the client tries a socket again in the background after 5 minutes (backing off to an hour while upgrades still fail), and reconnects over WebSockets once one opens. A backend that says it can't upgrade still gets the stream as before. On Vercel, `next()` now ends an HTTP stream session with a close record shortly before the function's deadline, as it does sockets, so the client reopens it instead of being cut off at `maxDuration`.
