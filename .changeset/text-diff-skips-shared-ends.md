---
"jazz-tools": patch
---

Text merges on large notes no longer index every word of both versions before diffing them: only the part between their shared start and end is. Merge results are unchanged, byte for byte.
