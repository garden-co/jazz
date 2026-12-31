---
"jazz-tools": patch
---

Safari: a tab no longer stops saving for up to a minute after another tab of the app is closed. Safari can replace the shared worker that both tabs use without telling the open tab. The open tab now notices right away and connects to the new worker, usually within a few seconds. Saves on their way wait for it and succeed, instead of failing with `BrowserWorkerUnresponsiveError`. In every browser, tabs now also reconnect right away when their shared worker ends unexpectedly.
