---
"jazz-tools": patch
---

`jazz.truncateHistory` and `jazz.eraseRows` now refuse an old table name, passed as a string, that has meant more than one table across your schema versions. Before, such a call could reach a different table than the one you meant, and removed rows there if their ids matched. The error lists the tables it could mean. Pass the table's current name instead, or make the call from a backend on a schema version that has the table. An old name that has only ever meant one table keeps working.
