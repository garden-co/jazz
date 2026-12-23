---
"jazz-tools": patch
---

Read a history in a Durable Object beside more than about 100 of the reader's own versions that the server accepted but hasn't settled for that read yet. The read failed because it used one SQL variable per version, and a Durable Object allows 100.
