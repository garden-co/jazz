---
"jazz-tools": patch
---

Encrypted apps: after a member is removed from a space, updates of its existing encrypted values no longer fail with `permission_denied`. Still call `db.encryption.keys.rotate(space)` right after a removal: until the key changes, writes use the old one, which the removed member holds.
