---
"jazz-tools": patch
---

A held key whose stored record only a newer client can open is no longer replaced by a key derived from a newer one when the store is opened. That record may mark the key as refused, so the key isn't used for writes, as before derived held keys. Keys below it are still recovered from the space's history.
