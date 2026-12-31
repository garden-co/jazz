---
"jazz-tools": minor
---

Add reads of the past: `db.allAsOf(query, time)` and `db.oneAsOf(query, time)` read a query's rows as they were at a past time, once, from the server, and return the time they were read as of. The time is a `Date` or Unix milliseconds, resolved to the end of that millisecond. A row shows if the table's `read` rule passed then and you can read it now: its present version if it is unchanged since, its `readHistory` rule if a later write replaced it. A client returns only the rows the server's answer lists, and refuses, with an error naming jazz#6702, reads that include or nest related rows, filter through another table, aggregate or flat-join, or are made for another user (`client.forUser()`); it also refuses one when its server is too old to read the past. In Rust, `ReadOpts::as_of` and `Jazz::all_as_of` do the same; Swift, Kotlin and Go take Unix milliseconds.
