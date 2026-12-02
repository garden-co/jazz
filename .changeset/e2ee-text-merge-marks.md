---
"jazz-tools": patch
---

Behind the `e2ee-text-merge` gate, the authority decides merges on encrypted text columns exactly as on plaintext ones, from metadata alone, and records each "merge" as a mark row of `__e2ee_merge_resolutions`; the write is stored as sent.
