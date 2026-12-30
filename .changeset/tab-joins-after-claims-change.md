---
"jazz-tools": patch
---

Fix the local-first client when the signed-in user's claims changed while another tab of the app was open: a new tab can read and save again. A tab that signs in again with changed claims no longer stays offline.
