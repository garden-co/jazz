---
"jazz-tools": minor
---

Add `readHistory`, a per-table permission for reading past versions (`$history`). It takes `true`, `false`, `{ now, past }`, or a rule with `hasCurrentAccess()` / `hasHistoricalAccess()` and `allOf` / `anyOf`. Every way a rule can pass must check current access. A past version's chunked large values follow the same rule. Tables without `readHistory` behave as before.
