---
"jazz-tools": patch
---

`vercel()`: a backend with no work no longer wakes its core. The backend's link to the core used to reconnect, and so resume the core, whenever the core stopped, for as long as the function instance ran. That included the instances of a removed deployment, which kept a core running for minutes. Once Sandbox and Drive had been deleted, it also recreated both with an empty Drive. Now it wakes the core only while something needs it: a client of the Jazz opening, or app work on one (`createJazzClient({ jazz })`) needing the core: a remote read, a live subscription, an open transaction, or a write not yet delivered. A reconnect nobody asked for never creates a core.
