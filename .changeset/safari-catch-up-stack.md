---
"jazz-tools": patch
---

Fix a likely cause of the Jazz worker failing with "Maximum call stack size exceeded" on Safari while it catches up on many changed rows. Reading more than 64 row versions at once ran an SQL expression nested 512 levels deep. It now stays about 40 levels deep, finds the same rows and uses the same index.
