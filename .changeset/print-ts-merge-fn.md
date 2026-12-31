---
"jazz-tools": patch
---

`jazz-tools print-ts` now checks a text column's `mergeFn` (and the app's `defaultMergeFn`) instead of silently dropping it. The default version, 1, prints as nothing, because generate never writes it back. Any other version, or a pin on a column without a text merge strategy, is reported as something the TS DSL can't express.
