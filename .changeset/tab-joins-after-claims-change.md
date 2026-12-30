---
"jazz-tools": patch
---

Fix the local-first client in a tab opened after the signed-in user's claims changed while another tab of the app was open. The new tab now joins the store the tabs share: its writes are saved, and its reads and subscriptions answer.
