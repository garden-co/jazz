---
"jazz-tools": minor
---

Add `readHistory`, a per-table permission for reading past versions (`$history`). It takes `true`, `false`, `{ now, past }`, or a rule with `hasCurrentAccess()` / `hasHistoricalAccess()` and `allOf` / `anyOf`. Every way a rule can pass must check current access. A past version's chunked large values follow the same rule. Tables without `readHistory` behave as before.

Rolling a server back to a version from before `readHistory` drops the rule: that server ignores it and shows history to anyone who can read the current row, which is wider than `readHistory: false` or a stricter rule. Don't roll a server back past this version while a deployed permissions bundle sets `readHistory`.
