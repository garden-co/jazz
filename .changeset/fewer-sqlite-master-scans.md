---
"jazz-tools": patch
---

Stores read `sqlite_master` a fixed number of times, whatever the schema's size. A core no longer scans it once per thin write to learn again that `_jazz_origin_entries` (or `_jazz_watermarks`) doesn't exist, and opening a store reads its schema objects once and answers every check from that read until its schema changes. SQLite has no index on `sqlite_master`, so on a Cloudflare Durable Object every one of those reads billed a row per table, index and trigger: with 18 tables, reopening a store drops from 46 scans to 1 and a fresh open from 86 to 4.

The Durable Object host now logs every core tick that throws, and still arms an alarm when the core can't say when its next work is due, so a failing core can no longer go to sleep with nothing to wake it.
