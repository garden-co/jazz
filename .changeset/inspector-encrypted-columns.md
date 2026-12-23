---
"jazz-tools": patch
---

The Inspector, `jazz-tools inspect` and its MCP server now show tables that have encrypted columns. Before, every read of such a table failed. Your backend holds no keys, so an encrypted column reads as `"[encrypted]"` and the rest of the row as usual; plain columns can be filtered, sorted and edited. Filtering or sorting by an encrypted column, reading its value on its own, and the history of such a table answer with a clear "not supported" error.
