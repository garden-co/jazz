---
"jazz-tools": patch
---

A core now tells a client it has accepted its connection before it does any work that waits on its store (an `Accepted` frame, then `Progress` frames while it opens the session), so a client can tell a core that is busy from one it can't reach. A connection that heard from the core is never counted toward `vercel()` recycling its session, and a core that stays busy past the client's wait ends the connection as `core_busy` instead of "the server did not answer". Clients offer the feature (`FEATURE_EARLY_ACCEPT`, `wire-early-accept-v1`) in their hello; an older core ignores it and sends nothing early, and an older client gets no early frame, so both behave as before.
