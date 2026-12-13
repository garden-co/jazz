---
"jazz-tools": minor
---

Add reads of the past: `db.allAsOf(query, time)` and `db.oneAsOf(query, time)` read a query's rows as they were at a past time, once, from the server, and return the time they were read as of. A row shows if the table's `read` rule passed then and its `readHistory` rule passes now. In Rust, `ReadOpts::as_of` and `Jazz::all_as_of` do the same.
