---
"jazz-tools": patch
---

`vercel()`: a busy core now hands over to a fresh, warm Sandbox before Vercel's 24-hour session limit, instead of restarting cold. The new Sandbox copies the store while the core keeps serving; writes pause for about a second at the switch, and nothing acknowledged is lost. It's off by default: set `rotateAfterMs` (for example `20 * 60 * 60_000`, 20 hours) once no deployment of an earlier version serves the core, including one you might roll back to. Deployments of earlier versions can't reach a core once it has handed over: their writes hang until they time out.
