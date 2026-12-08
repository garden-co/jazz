---
"jazz-tools": patch
---

React Native and Expo: end-to-end encryption no longer takes the client for offline just after it connected. The native host owns its socket, so encryption heard of the link only when it attached (before the socket connected, so offline) and then from a 250 ms poll that ran only while the app watched the sync status. A call in between, such as `db.encryption.keys.deliver()` right after a write reached the server, failed with `acquiring a key needs the authority: this client is offline`. Each encryption call now first tells the runtime the link as it is, and the link is watched for as long as encryption runs, whatever the app listens to.
