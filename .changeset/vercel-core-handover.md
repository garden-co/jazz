---
"jazz-tools": patch
---

`vercel()`: a busy core now hands over to a fresh, warm Sandbox before Vercel's 24-hour session limit, instead of restarting cold. The new Sandbox copies the store while the core keeps serving; writes pause for a few seconds at the switch (2.5–4 s in our tests, up to about 6 s for an older deployment following it), and nothing acknowledged is lost. Set `rotateAfterMs` to change when (20 hours by default), or `0` to turn it off. Deployments of earlier versions (one you roll back to, say) keep working: the core's first Sandbox forwards them to the Sandbox that serves it now.
