---
"jazz-tools": patch
---

`vercel()`: a busy core now hands over to a fresh, warm Sandbox before Vercel's 24-hour session limit, instead of restarting cold. The new Sandbox copies the store while the core keeps serving; writes pause for about a second at the switch, and nothing acknowledged is lost. Set `rotateAfterMs` to change when (20 hours by default), or `0` to turn it off. Deployments of earlier versions can't reach a core once it has handed over, so don't roll back across this version.
