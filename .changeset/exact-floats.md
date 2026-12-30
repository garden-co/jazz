---
"jazz-tools": patch
---

**Floats keep their exact value wherever Jazz reads them from JSON.** Before, some changed in the last digit: mostly floats with 16 or 17 significant digits, and very small or very large ones such as `1e-23`. Numbers of up to 15 digits between 0.00000001 and 900 trillion, such as prices, were always read correctly.

- Swift, Kotlin, Go and C: filtering by a float you had read could miss its row, and paging by one could return the same page for ever.
- Float arrays, in every language: a long float in one could change, or the write could be refused with "holds NaN or an infinite number".
- `jazz-tools generate` refused float32 bounds in a JSON column's schema (zod's `float32()`). It accepts them now; the core server needs this version too.

Floats already stored keep the value they were stored with.

**JSON columns:** `generate` can ask for a migration if a bound in the column's schema, or its default, is a float that was misread before, such as `0.43295284981322557`. Write it in `schema.ts` as `jazz.app.json` shows it instead, and nothing changes. Files you have already generated keep working.

**Permission rules, migrations and encrypted columns:** check them if you wrote such a float in a rule, or as a default in a migration or on an encrypted column. The rule now compares with the exact number, so it can match different rows. With such a default, publishing or reading can fail after the upgrade: write the number as the server stored it (`0.4329528498132256` for the one above), then generate and publish again.
