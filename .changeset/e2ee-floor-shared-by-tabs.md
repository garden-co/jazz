---
"jazz-tools": patch
---

Encryption: when two tabs verify the same account at the same time, the second now checks what it was shown against the state the first one saved. A different account root fails with `root-not-mine` and the saved state stays; the later tab used to replace it.

The Rust `E2eeClient::advance_floor` is now a test-only method (feature `testing`).
