---
"jazz-tools": patch
---

The server stops sending rows a query reaches only through a row deleted while the query is open, as it already did for rows deleted before the query opened. A query that finds its rows through related rows (orgs through team -> membership) used to keep sending new memberships of a team deleted after the client subscribed; results were already right, the rows were just extra data. Restoring the team follows its related rows again.
