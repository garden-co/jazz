---
"jazz-tools": patch
---

Mergeable transactions now keep concurrent edits to text, Markdown and HTML when the edits reach the device before the transaction commits. Previously, the commit could succeed and silently overwrite another writer’s changes. This also works when the transaction changes a plain column, such as a title, before editing the text on the same row.

An edit to a draft that copies a row from a live branch also keeps changes that reached the device before the transaction committed.
