# jazz-rn-android

## 2.0.0-beta.13

## 2.0.0-beta.12

## 2.0.0-beta.11

## 2.0.0-beta.10

## 2.0.0-beta.9

## 2.0.0-beta.8

## 2.0.0-beta.7

## 2.0.0-beta.6

### Patch Changes

- 6dc3b1e: React Native and Expo device accounts work on apps that encrypt, and share encrypted spaces with the app's Node and browser clients. Like a browser, an RN or Expo app with no `scope` now learns its app's id from its backend (`createJazz`, when its core supports it), keeps it in its account store, and founds new device accounts under it. Native admission checks the account against that id, the native sync connection states it beside the account's token for the backend to vouch for, and it is the account's end-to-end encryption domain. The founding route takes no credential, so it answers in bearer and cookie modes alike. Device accounts founded before keep their endpoint namespace and their account ids, and on-device storage stays on the endpoint scope. On its first run offline, an app that encrypts waits to reach its backend once before it founds its device account. When the server refuses the account's credential (any refusal but an expired or missing one), `db.encryption.ready()` on React Native and Expo now fails at once with the server's reason, as in a browser, instead of after its timeout: the native relay wakes the app when its upstream refuses the credential. A user the app's backend signs in on React Native or Expo encrypts under the app id its backend named, as in a browser. A device key restored on an RN or Expo device (`restoreDeviceAccount(key)`) opens the account it was founded as, as in a browser: its backend says where, and offline it rejects with `device_account_restore_needs_backend`, as in a browser.

  The native relay ABI is now 8 (`2.0.0-beta.5` shipped ABI 6). A `jazz-tools` bundle running over a native build of another Jazz version, such as a beta.5 binary under an over-the-air update, now fails at startup with a typed `NativeRelayVersionMismatchError` (exported from `jazz-tools/react-native` and `jazz-tools/expo`) that names both ABIs, rather than a generic refusal. Rebuild the native app with matching `jazz-tools` and `jazz-rn` versions.

## 2.0.0-beta.5

## 2.0.0-beta.4

## 2.0.0-beta.3

## 2.0.0-beta.2

## 2.0.0-beta.1

## 2.0.0-beta.0

## 2.0.0-alpha.70

### Patch Changes

- 82ac3a8: Strip debug info from the bundled Android relay static libraries, cutting the package from 100.8 MB to about 82 MB unpacked.

## 2.0.0-alpha.69

## 2.0.0-alpha.68

## 2.0.0-alpha.67

## 2.0.0-alpha.66

## 2.0.0-alpha.65

## 2.0.0-alpha.64

## 2.0.0-alpha.63

## 2.0.0-alpha.62

## 2.0.0-alpha.61

## 2.0.0-alpha.60

### Patch Changes

- 0aec19c: Fix live combined aggregate subscriptions missing changes when the first aggregate value stays unchanged. Complete summaries now identify replacements without changing group occurrences or limiting large multi-output summaries.
- ff0d69b: Fix grouped aggregate results using opaque identities for default ordering and explicit-order ties. Reads and live subscriptions now use logical group keys before pagination, while preserving group occurrence identities and explicit sort directions.
- 6f292f9: Explain local foreground processing failures in the native tick exception using the existing lifecycle status, without changing the native artifact ABI.
- e432352: Fix nullable group keys having different public representations in aggregate reads and subscriptions. One-shot reads now preserve NULL group keys and use the same logical result types as snapshots and live updates.

  Fix live aggregates losing nullable groups when their source rows change. Updates now find the indexed group using the same nullable key encoding, preserving counts, sums and group identity.

## 2.0.0-alpha.59

## 2.0.0-alpha.58

### Patch Changes

- 94e3090: Keep native client relay ticks recoverable after temporary socket closure and HTTP connection failures (408, 425, 429, 500, 502, 503, 504), as well as hostname-resolution failures or TLS EOF without `close_notify`. Authentication, malformed protocol, certificate, and unclassified I/O failures remain terminal.

## 2.0.0-alpha.57

## 2.0.0-alpha.56

## 2.0.0-alpha.55

### Patch Changes

- 060083d: Split React Native binaries into exact-version iOS and Android payload dependencies, retaining all supported architectures while keeping each npm upload below the package budget.
