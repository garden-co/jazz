---
"jazz-tools": patch
---

Policies can negate an `exists`: `not(exists.<table>(…))` allows a row only while no matching row exists, e.g. a status readable unless its owner has an opt-out row. Schemas with it used to fail to load; access now follows the other table live, so a matching row appearing revokes the row on every replica and its deletion restores it.
