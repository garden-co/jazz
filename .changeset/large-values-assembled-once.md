---
"jazz-tools": patch
---

Reads of a large text, JSON or bytes value reuse the last few whole values the store assembled, instead of assembling them from their chunks again. A merge, the splice that writes it, the next merge and every subscription refresh of a large note now share one assembly.
