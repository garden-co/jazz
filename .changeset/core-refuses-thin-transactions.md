---
"jazz-tools": patch
---

The core no longer runs thin-client transactions: your app's backend serves them, as it has since alpha.67. A thin client whose transaction reaches the core directly, or through a backend from before alpha.67, gets the error `transactions_not_on_core`, and nothing of that transaction is written. Its other requests are served as before. Update the backend's `jazz-tools` to serve its transactions again.
