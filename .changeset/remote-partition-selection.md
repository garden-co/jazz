---
"jazz-tools": patch
---

Allow hosted backend clients to select a remote partition with `jazz.createClient({ experimental_partition: id })`. This selects a socket destination only. Privileged callers must still filter their queries.
