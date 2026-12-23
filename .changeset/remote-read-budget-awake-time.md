---
"jazz-tools": patch
---

A Remote read's 15 s coverage budget now counts only time the process was running. A read left waiting when a serverless function is frozen between requests, or a Node process is stopped, no longer fails with `NotObserved: Timed out waiting for query coverage` the moment it thaws: it gets the rest of its budget, and at least 1 s more to read what arrived meanwhile. Browsers keep the wall-clock budget.
