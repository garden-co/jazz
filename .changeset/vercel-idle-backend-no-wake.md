---
"jazz-tools": patch
---

`vercel()`: a backend with no work no longer wakes its core. The backend's own link to the core used to reconnect, and so resume the core, whenever the core stopped, for as long as the function instance ran. That included the instances of a removed deployment, which kept a core running for minutes. Once Sandbox and Drive had been deleted, it also recreated both with an empty Drive. Now that link reconnects only while app work on `jazz.db` needs the core: a remote read, a live subscription, an open transaction, or a write not yet delivered. A reconnect nobody asked for never creates a core.
