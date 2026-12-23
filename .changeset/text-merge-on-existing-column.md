---
"jazz-tools": patch
---

Adding a text merge (`merge("text")`, `"markdown"` or `"html"`) to a column that was already in the app's first deployed schema now takes effect. Before, it was accepted and did nothing: of two overlapping edits, the later one still replaced the earlier one, with no error.

If your app has such a column, you'll notice after upgrading the server:

- Overlapping edits to it combine, also when they come from clients that haven't upgraded or are on a schema version without the merge.
- New texts over 4 KB in it are stored in chunks, as in every text merge column.
- Edits already lost don't come back.

Removing a text merge in a later schema version doesn't stop the column merging.

Tables that any schema version declares `.history("latest")` are the exception: there, a text merge from another version doesn't apply.
