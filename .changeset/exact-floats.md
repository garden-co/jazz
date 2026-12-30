---
"jazz-tools": patch
---

**Floats keep their exact value wherever Jazz reads them from JSON.** Before, some changed in the last digit: mostly floats with 16 or 17 significant digits, and very small or very large ones such as `1e-23`. Numbers of up to 15 digits between 0.00000001 and 900 trillion, such as prices, were always read correctly.

- Swift, Kotlin, Go and C: filtering by a float you had read could miss its row, and paging by one could return the same page for ever.
- Float arrays, in every language: a long float in one could change, or the write could be refused with "holds NaN or an infinite number".
- `jazz-tools generate` refused float32 bounds in a JSON column's schema (zod's `float32()`). It accepts them now; the core server needs this version too.

Floats already stored keep the value they were stored with.

**Check before you upgrade** if your permissions or schema name a float that could be misread, such as `0.43295284981322557`:

- **Permissions: a rule that compares with one can allow different rows, without an error.** It now uses the exact number in your published permissions. No row is deleted, but reads can lose or gain rows, and writes can be allowed or refused differently.
  - Upgrade the core server and the backend together. Until both run this version, they can judge the same row differently.
  - Swift, Kotlin, Go and C apps stored the changed number, so a rule with `=` hides their old rows. To keep the old rule, write the number as those rows show it (here `0.4329528498132256`) and publish again. TypeScript apps stored it exactly.
- **JSON columns: `generate` can ask for a migration** if a bound in the column's schema, or its default, is such a number. Write it in `schema.ts` as `jazz.app.json` shows it instead, and nothing changes. Files you have already generated keep working.
