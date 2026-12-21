---
"jazz-tools": patch
---

Check each session's writes against that session's own claims. When two sessions of one account were open at once with different claims (say, two organisations), thin-session writes, transaction stages and their commits were checked against the claims of whichever session opened last. Rust: `WriteIdentity` gains `SessionWithClaims` and is no longer `Copy`, and the write option structs are no longer `Eq`.
