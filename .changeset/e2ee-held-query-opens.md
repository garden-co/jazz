---
"jazz-tools": patch
---

After an app restarts, a live query shows the encrypted rows it can read without a wait of several seconds. When the query also covered rows this device has no key for, it could stay empty for 2 to 15 seconds, because the last answer from the private key store didn't wake it.
