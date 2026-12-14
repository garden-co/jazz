---
"jazz-tools": patch
---

A client looking up the server's version beneath its own pending writes re-encoded only that version, instead of every version in the row's history. Typing into a large text value that others edit no longer costs the client time in proportion to how often the value has changed.
