---
"jazz-tools": patch
---

Reduce SQLite system table reads when a store opens and on thin client writes, which lowers row-read costs on Cloudflare Durable Objects.

The Durable Object host now logs core tick errors and keeps an alarm armed, so a failing core can't go to sleep with nothing to wake it.
