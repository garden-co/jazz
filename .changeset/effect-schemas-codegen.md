---
"jazz-tools": minor
---

`npx jazz-tools generate --effect-schema` writes `jazz.effect.generated.ts`: Effect v4 Schemas for each table's row and insert, with the names and types of `jazz.generated.ts` (their fields `readonly`). Insert Schemas accept an explicit `undefined` for a field the insert may leave out, and `int` columns decode only signed 32-bit integers. Once the file is committed, `generate` keeps it current and `generate --check` checks it.
