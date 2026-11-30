---
"jazz-tools": patch
---

`vercel()` warns when a core is running low on memory. Each core now counts the rows its live subscriptions hold, and estimates their size, at little cost. When the store's memory plus those rows pass 70% of the core's memory, the core logs a warning naming the app, the core and both numbers. Its memory is the cgroup limit, or 2 GB per vCPU when there is none. The function's log repeats the warning, within 5 minutes while the app is in use (the backend asks the core every 5 minutes, so it arrives even when all traffic is over sockets) and at most every 10 minutes, with what to do: more `vcpus` (`vercel sandbox config vcpus`, then a stop), fewer or narrower subscriptions, or self-hosting. Nothing is resized.
