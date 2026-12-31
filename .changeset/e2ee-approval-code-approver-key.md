---
"jazz-tools": patch
---

End-to-end encryption: the six-digit code compared when approving a device now also covers the signing key of the device that approves it. **Both devices must be on a release with this change:** an updated device and an older one show different codes, and the approval is refused with nothing written. Update both, then approve again. Devices that are already approved, recovery and stored data are not affected.

In Rust, `approval_code` takes the approver's keys before the requester's.
