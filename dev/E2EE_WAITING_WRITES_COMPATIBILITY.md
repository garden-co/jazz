# Writes that wait for a space key: stored state and compatibility

Status: new with writes that wait for their space's key (E2EE protocol §5.4).

## 1. What is stored or sent

| Encoding                                | Where it lives                                                   | Change                 |
| --------------------------------------- | ---------------------------------------------------------------- | ---------------------- |
| `_jazz_sent_uploads (tx)`               | The device's store (`crates/jazz/SPEC/8_sync_protocol.md`)       | New table              |
| `_jazz_meta`, `uploads_unnoted_through` | The device's store                                               | New entry              |
| `FEATURE_HOLDS_UPLOADS`                 | The link between a replica and its relay, message tags 28 and 29 | New, negotiated        |
| Mark of a held key                      | The device's private store                                       | Unchanged, same values |

A waiting write is an ordinary pending commit. That it waits is not stored:
each run works it out again. The same goes for a key a tab gives up for now:
it stays `unpublished`.

Fixture: `crates/jazz/fixtures/sent_uploads_store_v1.json`.

## 2. Going back to an older version

A version without this feature opens the store, and the way back to this one
works too. It does not know that a write waits, though, and sends every pending
commit at once, as it is. If the key a write is sealed under then turns out not
to be the space's, only the writer can open that row. That is for good: a later
update does not repair it.

New rows are stored before their space's key is checked, also in spaces that
have had a key for long. An older version sends such a row without the check.
If a member was removed meanwhile, the row goes up under a key that member may
still hold. The server refuses rows of someone who was removed themselves.

**Go back only once no write waits on the device.** On each device, an app can
check that:

- the client is connected (`db.getSyncStatus().link.state` is `connected`):
  writes made offline are listed only after that;
- `await db.encryption.waitingWrites.list()` is empty. In a browser it covers
  the writes of all tabs that have reached the shared worker, so close the other
  tabs first;
- `db.getSyncStatus().pendingUploads` is `0`. In a browser this counts only the
  tab's own writes, so it does not replace the list.

A write that cannot go on can be taken back with
`db.encryption.waitingWrites.discard(id)`.
