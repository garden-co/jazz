---
"jazz-tools": patch
---

Tighten `NativeRuntimeAdapter` pending-read wakeups: exclude `db.all()` start ticks and already-absorbed tick requests from external work wakes, wake pending reads only after `pumpServerTransport` processes inbound frames, start the fallback idle timer at 10ms, and poll immediately on a work wake before yielding `hostTurn()`.
