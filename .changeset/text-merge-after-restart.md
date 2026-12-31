---
"jazz-tools": patch
---

Text columns that merge (`merge("text")`, `"markdown"`, `"html"`) keep merging after the server restarts. Before, a column or table added after the app's first deployed schema lost that setting when the server restarted: of two overlapping edits, both accepted, the later one replaced the earlier one, with no error. Upgrading the server is enough; edits already lost that way stay in the row's history.

If the schema versions a server holds disagree on such a column's setting, merging now wins, whatever order they were deployed in. So adding a text merge to a column that came after the first schema takes effect, and removing one doesn't stop the column merging. The exception is a table that any version declares `.history("latest")`: text never merges there, and it keeps accepting texts up to 64 KB from clients whose version has no merge on the column. A column in the app's first schema keeps the setting it has there, as before.

Counters and g-sets in tables or columns added after the first schema are unchanged.
