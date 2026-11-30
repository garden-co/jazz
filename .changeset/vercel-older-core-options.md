---
"jazz-tools": patch
---

`vercel()` starts a core older than the backend again, for example one pinned with `coreTarballUrl` to beta.6. Such a core refuses the `memoryWarning` option it predates, so it never started. The launcher now drops options a core refuses that are safe to leave out, starts it without them, and logs "this core predates the memoryWarning option; starting it without". A refused option it isn't safe to start without, such as `trustedWorkload`, still fails the start.
