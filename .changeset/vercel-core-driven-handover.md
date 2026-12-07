---
"jazz-tools": patch
---

`vercel()`: the warm handover before Vercel's 24-hour session limit now runs inside the core's own Sandbox instead of in a web function, which Vercel can freeze between requests (the first real handover failed that way). A request that finds the session due only starts it, handing over its Vercel OIDC token; the Sandbox then runs one handover per session, retries a failed attempt with backoff until shortly before the limit, and falls back to the cold restart (logged) if none succeeds. The new Sandbox's session now lasts as long as the handover needs, errors say what Vercel's API or the new Sandbox answered (HTTP status and body), and functions of 2.0.0-beta.7 and beta.8 that are still running can't start a second handover alongside it. Each step is logged to `/data/handover.log` in the Sandbox. `rotateAfterMs` works as before.
