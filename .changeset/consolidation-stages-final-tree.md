---
"jazz-tools": patch
---

Consolidating a large value's edit history stores only the chunks of the final value, not one copy of a rewritten chunk per edit: a 448-edit consolidation of a 100 KB note wrote 46 MB of chunks it never read.
