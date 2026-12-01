---
"jazz-tools": patch
---

Upgrading from the thin client to the local-first one no longer loses edits made during the switch. The thin client's last writes could still be on their way to the server when the session handed over, so the local-first store held an older value. The next `applyDiffs` splice, positioned against the text the user sees, then failed with `value range is out of bounds`, and so did every keystroke after it. Writes made on the local-first client now wait until the thin client's last writes are answered and read into it, usually one round trip. They don't wait while the thin client's link is down, and never longer than 10 seconds.
