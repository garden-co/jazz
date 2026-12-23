---
"jazz-tools": patch
---

A `ReadTier.Remote` read made right after your own write no longer misses it for a moment. In React Native and in browsers with persistent storage, `db.all(..., { tier: ReadTier.Remote })` could leave out a row you had just inserted, or still return one you had just deleted, when the server's messages arrived in separate pieces. Reads with the default tier in those apps were not affected.
