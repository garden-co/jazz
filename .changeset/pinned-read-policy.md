---
"jazz-tools": patch
---

Faster policy-checked reads: when a query filters a column by equality (for example `where({ organizationId })`), its read policy uses the filter's value for that column, so a check like "the viewer is a member of this organization" runs once per query instead of once per row. Results are unchanged. Ordering by a key that already ends with `id` no longer adds a second `id` tie-break.
