---
"jazz-tools": patch
---

**Native clients (`jazz-app-support`, `jazz-ffi`): a connection the server closes no longer stops sync for good.** When the server ended a client's WebSocket and the client sent on it before noticing, the client reported `the client's sync driver stopped: Storage: Failed("websocket pump is closed")`, and every later read and write failed with it, local ones included. It now treats that as a lost connection, as it does when it notices first: local reads and writes go on, and it reconnects and sends what it had queued over the new connection.
