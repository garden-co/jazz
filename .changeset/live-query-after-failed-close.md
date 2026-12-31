---
"jazz-tools": patch
---

Fix a live query that never delivered when it became ready while its client was closing and the close then failed, as when a sign-in or sign-out waits for a server it can't reach. The client stays open in that case, and its query now delivers too.
