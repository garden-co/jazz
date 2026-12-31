---
"jazz-tools": patch
---

Encryption: when a space's key history no longer shows the first key this device checked, but shows a later one, the key fetch is now refused as `chain-fork` like any other conflicting history. Before, it failed with another error and the device had to verify its account again.
