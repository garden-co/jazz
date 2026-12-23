---
"jazz-tools": patch
---

A row that becomes readable through a change to what its read rule checks (a grant row added, say) now reaches a client with the rows under it, without waiting for its next write. For a query that finds its rows through related rows (orgs through team -> membership), a team granted to the reader after it joined an org she already had did not reach her until it was next written, or reached her without its memberships, so her client could drop the org while the server still had it.
