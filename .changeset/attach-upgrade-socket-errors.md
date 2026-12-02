---
"jazz-tools": patch
---

Keep a Node host alive when a client resets a sync socket that `jazz.attach()` is still holding or refusing (the 503 while the store opens or after `jazz.close()`): Node stops handling an upgrade socket's errors once it hands it over, so the reset raised an uncaught `read ECONNRESET` and crashed the process.
