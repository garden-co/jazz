---
"jazz-tools": patch
---

Encrypted rows no longer stay unreadable for several seconds after their key arrived. A key, or another encryption change, that reached a client while it was checking a space was only noticed at the next unrelated activity, up to about 15 seconds later. The client now looks again right after the check.
