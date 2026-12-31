---
"jazz-tools": patch
---

Fix words lost in a draft (a branch view over main) without an error, in text columns that merge. It happened when someone saved the same text twice before syncing, as their first edits of that page in the draft, and someone else had edited the page in the draft or on main meanwhile: the second save dropped the other person's words. Both people's words are now kept. The lost words are still in the page's history on the server.

One case remains: if the first save changed only other columns, a later save of the text before syncing can still drop the other person's words.
