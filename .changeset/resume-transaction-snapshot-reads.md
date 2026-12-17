---
"jazz-tools": patch
"jazz-napi": patch
---

Reads in a serializable transaction after its first one now resume from where the client last settled, instead of the server sending every row again. Before this change only a transaction's first read resumed: the reads after it run at the transaction's snapshot, and those always opened fresh, so a reopen re-downloaded rows the client already held, such as the account rows each encrypted space's background key pass reads. A read at a snapshot resumes only from where an earlier read at a snapshot settled, at or before its own snapshot, under the same identity, bundle and claims, and only while nothing its access depends on has changed since; otherwise it opens fresh.
