---
"jazz-tools": patch
---

A browser tab no longer gets stuck when its worker loses the tab's first request, as WebKit can cause when a tab of an earlier deployment closes at that moment. The tab now asks again after 3 seconds. Before, it waited 10 seconds and failed to start (or stayed on the thin client), and `retry()` failed until the page was reloaded.
