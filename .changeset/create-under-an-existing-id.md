---
"jazz-tools": patch
---

Keep showing the server's row after an app creates a row with an ID that already exists and restarts before it hears that its own was refused. Before, the row could stay missing on that device until someone changed it.
