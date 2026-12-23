---
"jazz-tools": patch
---

Undoing a schema edit after its migration was written now gets a clear error. `jazz-tools generate` and `jazz-tools migrations create` say which migrations lead away from the restored schema, and which files to delete and restore if the edit was never deployed. Before, `generate` failed with "no version … in `history`", and `migrations create` wrote a migration that couldn't work. `generate` also refuses a history that the server would refuse as a cycle, such as an edit undone together with a column reorder.
