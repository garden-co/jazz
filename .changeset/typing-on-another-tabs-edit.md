---
"jazz-tools": patch
---

Text columns that merge no longer lose another user's words when two tabs of one browser edit the same text. It happened when one tab typed on top of an edit the other tab had just made, while the server was merging that edit with someone else's change: the second tab's edit then removed that change, with no error. Plain columns, counters and sets were not affected, and neither was the thin client.

This fixes one case. Words can still be lost if the first tab changes the text again before the second tab's edit arrives.

The fix is in the client, and works with servers that aren't updated. One case needs the server update too, and it concerns edits of any column: if a guest signs up while an edit made on top of another tab's is waiting to upload, an older server refuses that edit.

Words already lost are not restored. They are still in the row's history if the table keeps it, but the history of encrypted text can't be read back yet.

**An edit is now refused, instead of accepted, when the server no longer knows the other tab's edit it was made on.** The error's `code` is `write_rejected`, and its `reason` says why in words:

- If the row's history was truncated in between, a text edit is refused, even if nobody else changed the text.
- If the server was restored from an older backup in between, any edit made on top of the lost one is refused.

The app hears of it from `wait({ tier: "global" })` or `onMutationError`, and the tab goes back to the server's version. An app that wants to keep what the user typed can offer it to them again, to apply to the current text.
