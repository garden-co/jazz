---
"jazz-tools": patch
---

Check each session's writes against that session's own claims. When two sessions of one account were open at once with different claims (say, two organisations), thin-session writes, transaction stages and their commits were checked against the claims of whichever session opened last. A session write now always carries its claims. Rust: `WriteIdentity::Session` takes the claims as a second field (`WriteIdentity::session(author, claims)`, or `Db::session_as_bound(author)` for the claims bound now), `WriteIdentity` is no longer `Copy`, and the write option structs are no longer `Eq`.
