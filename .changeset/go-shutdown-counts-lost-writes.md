---
"jazz-tools": patch
---

**Go: `Shutdown` reports lost writes even when its time has run out.** With data in memory and less than a millisecond left, or a `ctx` that had already ended, it closed without an error although writes were lost. It now returns `jazz.ErrUnsynced`, and `Error.Pending` counts them.
