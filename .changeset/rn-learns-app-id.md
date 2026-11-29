---
"jazz-tools": patch
"jazz-rn": patch
"jazz-rn-ios": patch
"jazz-rn-android": patch
---

React Native and Expo device accounts work on apps that encrypt, and share encrypted spaces with the app's Node and browser clients. Like a browser, an RN or Expo app with no `scope` now learns its app's id from its backend (`createJazz`, when its core supports it), keeps it in its account store, and founds new device accounts under it. Native admission checks the account against that id, the native sync connection states it beside the account's token for the backend to vouch for, and it is the account's end-to-end encryption domain. The founding route takes no credential, so it answers in bearer and cookie modes alike. Device accounts founded before keep their endpoint namespace and their account ids, and on-device storage stays on the endpoint scope. On its first run offline, an app that encrypts waits to reach its backend once before it founds its device account. When the server refuses the account's credential (any refusal but an expired or missing one), `db.encryption.ready()` on React Native and Expo now fails at once with the server's reason, as in a browser, instead of after its timeout: the native relay wakes the app when its upstream refuses the credential. A user the app's backend signs in on React Native or Expo encrypts under the app id its backend named, as in a browser. A device key restored on an RN or Expo device (`restoreDeviceAccount(key)`) opens the account it was founded as, as in a browser: its backend says where, and offline it keeps the default.

The native relay ABI is now 8. A `jazz-tools` bundle running over a native build of another Jazz version now fails at startup with a typed `NativeRelayVersionMismatchError` (exported from `jazz-tools/react-native` and `jazz-tools/expo`) that names both ABIs, rather than a generic refusal. Rebuild the native app with matching `jazz-tools` and `jazz-rn` versions.
