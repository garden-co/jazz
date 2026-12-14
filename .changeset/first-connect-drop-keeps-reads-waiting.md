---
"jazz-tools": patch
---

Keep remote reads waiting while the link retries a first connection whose socket dropped before the server admitted it, instead of failing them all with that socket's error (`websocket closed (code=1006 …)`). A backend whose function froze while connecting to its core no longer fails every call that was waiting on that connection when it thaws. Reads still fail once the outage is published, and on a refused credential or a stopped link.
