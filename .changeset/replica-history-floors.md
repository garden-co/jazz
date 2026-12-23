---
"jazz-tools": patch
---

Replicas prune cached row history when a compatible upstream syncs a truncation or erasure. Replicas that receive an erasure tombstone also reject later writes to that row while offline.
