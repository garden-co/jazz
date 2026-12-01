---
"jazz-tools": patch
---

Encrypted text columns, schema side, behind the `e2ee-text-merge` cargo feature (off by default, so existing apps behave as before). With it on, an encrypted `string` column may take the `text`, `markdown` or `html` merge strategy: the strategy and merge-function version (`mergeFn`) sit on its stored `bytes` column, and the column's sealed type gains a `merge` key. `counter` and `g-set` stay refused, and so does an equality index on such a column. The first version that declares one gains Jazz's `__e2ee_merge_resolutions` system table, and every later version keeps it. The table is insert-only and closed to sessions until encrypted text merges ship. Columns may also pin a merge-function version, `mergeFn`; a schema whose columns pin none keeps its hash.
