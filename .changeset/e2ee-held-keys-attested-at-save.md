---
"jazz-tools": patch
---

A device now stores its held-key documents with their verification authenticator in the session that creates or acquires the keys. The first reopen after that no longer checks and rewrites every held-key document, so it costs the same as any later reopen. Documents stored by earlier versions are still authenticated once on their next load, as before.
