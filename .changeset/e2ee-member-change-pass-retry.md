---
"jazz-tools": patch
---

End-to-end encryption: a member added by this client now gets the space's key even when the delivery pass that follows the change finds nothing to deliver yet or fails. Before, a member added in the transaction that creates the space (before the server accepted the space's root), or a pass that failed, left that member without the key for the rest of the session unless the app called `db.encryption.keys.deliver()` again, reconnected or restarted. The space now stays due until a pass over it succeeds with its root accepted, tried again after 2 s, doubling to 32 s; the sixth failed attempt in a row leaves it to those other moments. A failed attempt is still reported as `delivery-failed`.
