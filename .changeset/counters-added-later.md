---
"jazz-tools": patch
---

Counters (`merge("counter")`) and g-sets (`merge("g-set")`) now work in tables and columns added after the app's first deployed schema ([jazz#6810](https://github.com/garden-co/jazz/issues/6810)). Before, a server refused their first writes until it restarted. After a restart it refused updates of `int` counters, stored a `bigint` counter's change as its value (setting 100 to 101 stored 1), and kept only one of two concurrent g-set updates. Upgrading the server is enough; clients don't need to.

A counter that schema versions declare differently, as a counter in one and a plain number in another, is now read by the version each client writes with. Before, setting 100 to 101 could store 201 or 1, also in the app's first schema.

**Values that are already wrong are not repaired.** A damaged counter counts on from its wrong value. A report of affected rows and an explicit repair step are planned for a following release. It needs the history of those rows, so until then don't turn on `.history("latest")` or truncate history for tables with such counters.

**Before changing a column between a counter and a plain number,** update Jazz in all clients first, and change the column in a later deploy. A client on 2.0.0-beta.12 or older can still store a wrong value if it made updates offline before the change, or if a relay or shared worker on an older Jazz serves several versions of the app. Updated clients refuse such an update instead: it comes back as a rejected write that names the column. While versions disagree on such a column, these are refused too:

- an update that was still pending when you upgraded Jazz, even if your app's schema version stays the same
- an offline upsert that was pending when the app changed version, also if it created the row (inserts are sent)
- an update through a relay or shared worker whose own schema version doesn't have the column

**Such a rejected write may already have been applied,** if the server took it before the change and its answer was lost. So its code is `outcome_unknown`, not `write_rejected`. Read the row before making the update again: repeating a "+1" without looking can count it twice.

**Going back to an older server** brings the old behavior back for these counters. The store stays readable, and the older server doesn't change the values already stored.
