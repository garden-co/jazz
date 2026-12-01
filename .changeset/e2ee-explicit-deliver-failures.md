---
"jazz-tools": patch
---

End-to-end encryption: `db.encryption.keys.deliver()` now says why a space's delivery pass failed. Its result gains `failures`, one `{ space: { scopeId, id }, reason }` per failed space, next to the `delivered` and `failed` counts, and each failure is also reported as `delivery-failed`, as failures of the passes Jazz runs itself are, unless that space's failure was already reported in this round of passes. Both give the reason as `"<code>: <message>"`; `delivery-failed` reasons from Jazz's own passes now carry the code too. The Kotlin, Go and Swift `KeyDeliveryResult` gain the same `failures`. Before, the call returned only the count and the reason was lost.
