---
"jazz-tools": patch
---

Live queries keep their order when one update changes several rows. Before, an update that removed, added or moved more than one row at once (one transaction, several quick writes, or catching up after being offline) could leave the right rows in the wrong order until the query was opened again. This affected `db.subscribe`, `useAll` and the other framework bindings, with and without `limit`, and live history queries.
