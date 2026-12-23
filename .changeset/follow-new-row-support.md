---
"jazz-tools": patch
---

A row added under a related row a client already has now brings the rows under it. For a query that finds its rows through related rows (orgs through team -> membership), a new team under an org the client already had reached the client without its memberships, so when another team of that org was deleted the client dropped the org even though the server still had it.
