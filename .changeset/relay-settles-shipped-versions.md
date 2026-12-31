---
"jazz-tools": patch
---

Several tabs: a tab now always learns whether a write from another tab was accepted or refused. Before, it missed this if it closed the subscription that showed the write before the server had answered. Rarely, it also missed it with the subscription open, if the other tab had changed a row that someone else had just deleted. A refused write then stayed visible in that tab, and a deleted row came back in its `Remote` and serializable reads.
