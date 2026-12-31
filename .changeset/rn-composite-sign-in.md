---
"jazz-tools": patch
"jazz-rn": patch
---

Fix device accounts on React Native and Expo ending signed out once their post-quantum key was published: every start that reached the backend failed with `Jazz native foreground runtime failed during beginAccountSession` (`lifecycle_failure`). The native relay ABI is now 9, so rebuild the native app with matching `jazz-tools` and `jazz-rn` versions; an over-the-air update onto an older native build fails with `NativeRelayVersionMismatchError`.
