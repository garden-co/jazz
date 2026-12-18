---
"jazz-tools": patch
---

Upgrading from the thin client to the local-first one no longer loses edits made during the switch. The thin client's last writes could still be on their way to the server when the session handed over, so the local-first store held an older value. The next `applyDiffs` splice, positioned against the text the user sees, then failed with `value range is out of bounds`, and so did every keystroke after it.

Writes made on the local-first client, whichever way they're made, now wait until the thin client's last writes are answered and read into it. That covers plain writes, `db.transaction()`, `beginTransaction()` and streams. On the thin side it covers standalone writes, transaction commits still being sent, and streams still sending their value. The wait is usually one round trip. It is skipped while the thin client's link isn't connected and never lasts longer than 10 seconds. Giving up with writes still pending is reported in the console. If the app closes during the wait, the held writes fail with `DbClosedError`.
