---
"jazz-tools": patch
---

Fix large text, JSON and bytes values that could become unreadable after being moved between columns in one transaction, and edits to merged texts over 4 KB that could be refused after the same text had been saved repeatedly while others were editing it. We recommend updating.
