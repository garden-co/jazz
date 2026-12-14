---
"jazz-tools": patch
---

**Native clients (`jazz-app-support`, `jazz-ffi`): an encrypted write made while disconnected no longer fails with `key-pending`.** A device that holds a space's key but had not yet checked the space for a rotation (it never wrote there since opening, or a member's account changed just before it disconnected) refused every write to that space until it reconnected, because the encryption runtime was never told that the connection was down. The client now tells it when the link goes down (`disconnect`, or a dropped connection) and when it comes back, and a device that starts without reaching the server is told it is offline once its first attempt fails, as the JavaScript hosts already do: offline, a write seals under the key the device holds, and the first write after reconnecting checks the space again. Through `jazz-ffi`, such a refusal still reads as `no {table} row {id}`, and its original reason is now logged at `debug` level.
