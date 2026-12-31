---
"jazz-tools": patch
---

Core: a server, and a backend client, now prepares an older schema version for reading and writing only once something asks for it, instead of preparing every version each time it opens or deploys. An app with many schema versions uses less memory and starts faster. Nothing changes in what each version reads or may do.
