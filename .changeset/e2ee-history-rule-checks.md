---
"jazz-tools": patch
---

The deploy now checks `readHistory` rules of an app with end-to-end encryption as it checks its other permissions. A `readHistory` rule that reads an encrypted column, inside `past(…)` too, is refused: the server only has the ciphertext, so the rule could not mean what it says. A raw deploy request whose `readHistory` rule reaches one of Jazz's system tables other than the members table is refused as well. If a deploy is refused for this, write the rule over plaintext columns. The docs now say that signing out outside the browser keeps the saved encryption keys, and how an app deletes them.
