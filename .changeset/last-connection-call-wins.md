---
"jazz-tools": patch
---

In the browser, the tabs of an app that share a store now follow the last successful call to `db.disconnect()` or `db.reconnect()` in any of them, as long as their shared worker keeps running. Before, `reconnect()` could succeed and the tabs could still end up offline: later writes stayed on the device and didn't reach the server until the app called `reconnect()` again. This happened after `disconnect()` in these cases:

- The app called `reconnect()` while the page was coming back from the back/forward cache.
- Another tab came back from that cache after the app had reconnected. It took every tab offline again.
- The shared worker had died while the tabs were offline. The first `reconnect()` then failed, and the second one left the tab offline. Another tab that noticed the dead worker later could also take every tab offline again.

If the worker has died, `reconnect()` and `disconnect()` now start a new one and carry on, where before they failed. This can take about 20 seconds, the time a tab needs to notice that its worker no longer answers.
