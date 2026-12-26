---
"jazz-tools": patch
---

A local-first read (`db.all`, `db.one`) that starts just after the browser's shared worker died now waits for the replacement worker instead of failing. Before, such reads failed for about a quarter of a second while Jazz replaced the worker. If the replacement fails too, the read fails with its error.
