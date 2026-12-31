---
"jazz-tools": patch
---

Use less memory per open store in apps with many tables: the triggers that count large text, JSON and bytes values are now much smaller. This applies to new stores and newly added tables and columns.
