---
"jazz-tools": patch
---

Stores keep their namespace, node codes and lazily created tables' existence in memory instead of reading them with a SQL statement on every query and write, which mostly helps Durable Objects, where each statement crosses into the host.
