# New apps start at `unpublished-only`

A new app's stage for classical keys is now locked at `"unpublished-only"`
by its first user, not `"refuse"`. This applies to both settings:

| Setting                        | Locked by                                | Constant                                 | 2.0.0-beta.11 | Now                |
| ------------------------------ | ---------------------------------------- | ---------------------------------------- | ------------- | ------------------ |
| `deviceAccounts.classicalKeys` | the first device-account founding        | `device_account_keys::NEW_APP_STAGE`     | `refuse`      | `unpublished-only` |
| `encryption.classicalKeys`     | the tick that accepts the first E2EE row | `encryption_settings::NEW_APP_STAGE`     | `refuse`      | `unpublished-only` |

## Durable format

The durable format doesn't change. The rows `classical-keys`,
`encryption.classical-keys`, `encryption.unpublished-from`,
`encryption.refuse-from`, `encryption.earlier` and `encryption.provisional`
keep their encodings, and every value written is one 2.0.0-beta.11 already
writes and reads. `dev/proofs/server-host-tables.md` describes them, and
`fixtures/server-encryption-settings-v1*` and
`fixtures/server-device-account-tables-v1` stay valid unchanged.

Only the provisional marker's value changes, from `"refuse"` to
`"unpublished-only"`. No build reads that value: the marker counts by its
presence.

So this is a policy change: a new store is given a different value. Stored
values are never rewritten.

## Why

In 2.0.0-beta.11, a new app whose first user was on a release from before
post-quantum keys (beta.10) locked `"refuse"` with that user's own founding
or first encrypted row.

- **Device accounts.** The founding's transaction stored `refuse`. The
  founder's next Ed25519 sign-in was refused (`post_quantum_required`).
  Once updated, its composite-key publish was refused too, because under
  `refuse` an Ed25519-attested first key for an identity that already has an
  account doesn't count. The client reported
  `DeviceAccountUpdateRequiredError` and had no way out.
- **E2EE.** The first encrypted row locked `refuse`, with both cuts after
  it. The founder's device had enrolled with classical keys before the cut
  and never published, so it was frozen (E2EE §2.13). Once updated it still
  got no new keys and couldn't sign. A single-device account has no other
  device to write the upgrade rotation, so it stayed frozen: it couldn't
  create or rotate spaces or approve a device.

Under `unpublished-only`, neither happens.

## What changes

**New apps** are those with no stage stored and no backend setting sent
when the first user arrives.

- Every updated client publishes before its first sign-in, or with its
  request. Once it has, its identity signs in only with its composite key,
  and its device must sign post-quantum. Keys are delivered to its X-Wing
  key, and the account moves to a post-quantum key once every active device
  has published (`rotate-keys`, on system policies 2).
- Clients from before post-quantum support are refused sync once the E2EE
  stage is locked, as under `refuse`. They may still sign in as device
  accounts that never published.
- A classical first user, or any user still on an older release, is no
  longer locked out. Once updated, it publishes and carries on.

**Weaker than `refuse`:**

1. Whoever can forge Ed25519 can still sign in as a device-account identity
   that never published, or publish its first key. Under `refuse` such
   identities are locked out instead. Every current client publishes before
   its first sign-in, so this only covers identities that older releases
   created, or whose publish failed. The docs already record the first
   publish as an accepted risk under `accept` and `unpublished-only`.
2. A device that never published keeps getting classical (X25519)
   deliveries, and its Ed25519 signatures still count.
3. Under `refuse`, an account founded under it starts with an X-Wing-only
   sealing key on any system policies version
   (`jazz-e2ee/src/protocol/account/build.rs`, the root's classical record
   is left out only under a refusal cut). Under `unpublished-only`, the
   founding epoch keeps a classical sealing record until `rotate-keys`, which
   needs system policies 2 and every active device published. Current
   writers select the X-Wing record, so new space keys are still sealed
   post-quantum. On system policies 1 the classical record stays.

An app that sets `"refuse"` explicitly loses nothing: a backend's setting
sent while the stage is provisional is stored and wins, and a later one only
raises it.

**Existing apps:** nothing changes.

- A store that already holds a stage keeps it.
- A core that opens on a store holding device accounts or E2EE rows, with no
  stage, still stores `accept`.
- A store with E2EE rows and the provisional marker but no stage now locks
  `unpublished-only`. That store can only be a new app whose lock was cut
  short by a stop.
- An app upgraded from beta.10 with only external logins stores no stage
  when it opens, so its first device-account founding now stores
  `unpublished-only`, and an older client can sign in again
  (`an_existing_app_without_device_accounts_stores_no_stage_at_open`).

**Apps already caught on 2.0.0-beta.11**, where `refuse` was locked by a
classical first user, aren't changed automatically, because stored values
are never rewritten. To recover:

1. Lower both settings on purpose:
   `jazz.deviceAccounts.setClassicalKeys("unpublished-only")` and
   `jazz.encryption.setClassicalKeys("unpublished-only")`.
2. Let the locked-out user open the updated app. Its client publishes and
   signs in with its composite key. Its device is no longer frozen for
   records after the lowering: it publishes, writes the upgrade rotation (on
   system policies 2) and approves devices again.
3. Raise back to `refuse` if wanted. The recovered account keeps working.

On system policies 1, move the app to 2 before raising back to `refuse`, so
that the account's key can move.

**Older builds reading a new store:** a 2.0.0-beta.11 core reads
`unpublished-only`, a value it knows. beta.10 has no stage rows.

## How an app gets `"refuse"`

- Set it before the first user: `createJazz({ deviceAccounts: {
  classicalKeys: "refuse" }, encryption: { classicalKeys: "refuse" } })`.
  Alternatively, pass `encryptionClassicalKeys` to `JazzServer.start`, or
  the option to `sqlite()` or `memory()`.
- Or raise it later. The option only ever raises
  (`unpublished-only` → `refuse`), so setting `"refuse"` on any later start
  takes effect. Devices and identities that haven't published by then are
  frozen or refused, as documented for `refuse`.

## Tests

- `crates/jazz-server/src/portable/device_account_keys.rs`:
  - `a_new_apps_classical_first_user_signs_in_again`
  - `a_classical_founder_updated_publishes_and_signs_in`
  - `a_new_apps_post_quantum_first_user_stores_unpublished_only`
  - `a_locked_out_founder_recovers_once_the_stage_is_lowered`
  - `an_existing_app_without_device_accounts_stores_no_stage_at_open`

  Each runs on native SQLite and on the Durable Object emulation.
- `crates/jazz-e2ee-client/tests/post_quantum.rs`:
  - `a_classical_first_user_updated_is_not_frozen_under_the_new_app_default`
  - `a_classical_first_user_under_an_earlier_builds_refuse_is_frozen`
  - `a_frozen_classical_first_user_after_lowering_to_unpublished_only`
