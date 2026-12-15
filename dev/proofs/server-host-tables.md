# Server host tables in the store file (#4278)

> **Storage format 1, not yet shipped.** This adds tables to the format-1
> file; `STORAGE_FORMAT` stays 1. Earlier main builds kept the same state in
> side files (`catalogue.sqlite`, `accounts.sqlite`, `jazz.catalogue.sqlite`);
> no release wrote them, so a server neither reads nor refuses them (data
> dirs from unreleased builds are not supported). alpha.59 data dirs
> (`*.rocksdb`) are still refused until migrated.

A Jazz server keeps each app's state in one SQLite file, `jazz.sqlite` in its
data directory: the rows (unchanged, see the format-1 storage corpus) and the
server's own state as **host tables**. Citations are `path` plus symbol.

## Layout

A host table is `_jazz_host_<name>`. A key-value host table has this schema.

```sql
CREATE TABLE _jazz_host_<name> (k BLOB PRIMARY KEY, v BLOB NOT NULL) WITHOUT ROWID
```

A host can also define tables with its own columns. For account writes, the
server queues a named operation. The store thread runs it through
`StoreFile::host_write` before the runtime opens and `Db::host_write`
afterwards. Committed reads use `HostReader::sql`.

- `<name>` is lowercase ASCII letters, digits and `_`
  (`crates/jazz/layers/db/src/host.rs` `HostTable::new`).
- A host table is created by its first write, inside that write's savepoint;
  a file no host wrote has none, and a read of a missing table finds nothing
  (`host.rs` `exists`, `create`).
- Every `_jazz*` table is Jazz's: application-table discovery skips them
  (`crates/jazz/layers/db/src/db.rs` `Db::open_on`), so host tables never
  reach an application schema, a sync peer or a client file.
- Each write commits on release of its top-level savepoint
  on the store's connection, which the server opens with
  `synchronous = FULL` and WAL (`crates/jazz-server/src/runtime/mod.rs`
  `Source::open`): a returned write is durable.

The account registry keeps its current state in two typed tables
(`crates/jazz-server/src/server/account_store.rs` `CREATE`), created when
the server opens the registry. There is no command journal: opening reads
nothing, a login is one primary-key read, and each command reads, decides
and writes in one savepoint that is durable before it answers.

```sql
CREATE TABLE _jazz_host_account_identities (
    issuer TEXT NOT NULL,             -- exact verified issuer
    subject TEXT NOT NULL,            -- exact verified subject
    account BLOB NOT NULL,            -- 16 uuid bytes
    active INTEGER NOT NULL,          -- 0 once revoked; never 1 again
    manage_identities INTEGER NOT NULL,
    generation INTEGER NOT NULL,      -- admission generation, +1 per revocation
    PRIMARY KEY (issuer, subject)
) WITHOUT ROWID;
CREATE INDEX _jazz_host_account_identities_by_account
    ON _jazz_host_account_identities (account);
CREATE TABLE _jazz_host_account_links (
    nonce BLOB PRIMARY KEY,           -- 16 uuid bytes, authority-generated
    account BLOB NOT NULL,
    approver_issuer TEXT NOT NULL,
    approver_subject TEXT NOT NULL,
    approver_generation INTEGER NOT NULL,
    candidate_issuer TEXT NOT NULL,
    candidate_subject TEXT NOT NULL,
    expires_at INTEGER NOT NULL,      -- Unix seconds, exclusive
    completed INTEGER NOT NULL        -- accepted; kept so a repeat answers
) WITHOUT ROWID;
CREATE INDEX _jazz_host_account_links_open_by_expiry
    ON _jazz_host_account_links (expires_at) WHERE completed = 0;
```

A row per principal is permanent: revocation clears `active` and never
frees the assignment. A link request deletes approvals that expired
unaccepted.

Device accounts' post-quantum keys and the app's `classicalKeys` setting
live in two more typed tables, created with the registry
(`crates/jazz-server/src/portable/device_account_keys.rs` `CREATE`). A Durable
Object core creates the same tables in its own SQLite storage.

```sql
CREATE TABLE _jazz_host_device_account_keys (
    subject TEXT NOT NULL,            -- the device account's subject (a UUID string)
    mechanism TEXT NOT NULL,          -- "jazz.sign.mldsa65-ed25519"
    version INTEGER NOT NULL,         -- 1
    public_key BLOB NOT NULL,         -- 1,984 bytes: ML-DSA-65 key, then Ed25519 key
    PRIMARY KEY (subject, mechanism)
) WITHOUT ROWID;
CREATE TABLE _jazz_host_device_account_settings (
    name TEXT PRIMARY KEY,            -- "classical-keys"
    value TEXT NOT NULL               -- "accept" | "unpublished-only" | "refuse"
) WITHOUT ROWID;
```

A key row is written once, by the core after it verified the publish, and
never changed or deleted: publishing the same key again changes nothing, and
another key for the same subject and mechanism is refused. The key's bytes
and the mechanism's name and version are those of
`crates/jazz/layers/types/tests/fixtures/local-first-composite-v1.json`. A
core opened for an app writes the settings row when it opens without one:
the stage its backend configured for a core it opened in its own process,
else `"accept"` once `_jazz_host_account_identities` holds a device-account
identity, through the same upsert as a backend's write; else the first
device-account founding writes `"unpublished-only"` in its own transaction
(2.0.0-beta.11 wrote `"refuse"` there; a stored value is never rewritten).
Until then no settings row means `"accept"`; a value the core does not know makes every
staged sign-in fail unavailable rather than fall back to a weaker setting.
A `device-account-settings` write only raises the stored value (`accept` <
`unpublished-only` < `refuse`, an unknown value counting as strictest), in
one upsert, unless the request says `allowLowering`.

The app's encryption setting `encryption.classicalKeys` (encoding
`encryption-settings-v1`, `crates/jazz-server/src/portable/encryption_settings.rs`)
is kept as up to four more rows of `_jazz_host_device_account_settings`,
apart from the device-account setting's row:

| name                          | value                                            |
| ----------------------------- | ------------------------------------------------ |
| `encryption.classical-keys`   | `"accept"` \| `"unpublished-only"` \| `"refuse"` |
| `encryption.unpublished-from` | the unpublished-only cut, a decimal `u64`        |
| `encryption.refuse-from`      | the refusal cut, a decimal `u64`                 |
| `encryption.earlier`          | the stages lowered from (below)                  |

The two settings are separate and independent. The device-account row
(`classical-keys`, `deviceAccounts.classicalKeys`, route
`device-account-settings`) says which sign-in proofs a device account may
use. The `encryption.` rows (`encryption.classicalKeys`, route
`encryption-settings`) say how far E2EE device keys may still be classical.
Both requests and answers name their stage `classicalKeys`, with the same
three values and the same raise-only rule, but neither one reads or moves
the other.

A cut is the core's accepted position when the backend moved to that stage.
`unpublished-from` is present while the stage is `"unpublished-only"` or
`"refuse"`, `refuse-from` while it is `"refuse"`; moving from `"refuse"` to
`"unpublished-only"` deletes `refuse-from`. Moving to `"accept"` keeps every
cut row: under `"accept"` a cut only says that a stricter stage was stored,
and while one is present the core keeps refusing sync from clients that
cannot read the stage (E2EE §2.13 "Older clients"). Moving from `"accept"`
to a stricter stage records new cuts. Moving to a looser stage also closes
the stage in force: it is appended to `encryption.earlier` with its cuts
and the core's accepted position then (its `through`), so the rows accepted
while it was in force keep its rules (E2EE §2.13). The row's value lists
the closed stages oldest first, joined by `;`, each
`<stage>@<through>` where `<stage>` is `unpublished-only:<from>` or
`refuse:<unpublished_from>:<from>` (or `accept`), every position a decimal
`u64`; for example `refuse:4:9@12;unpublished-only:4@20`. A stage lowered
at the same position as the one before it held for no row and is not
appended. The row is absent until the first lowering, and never shrinks.
A value this build cannot read makes the whole setting read as `"refuse"`
with no cuts, as an unknown stage does. No stage row means `"accept"`. An
`encryption-settings` write only raises the stored stage (`accept` <
`unpublished-only` < `refuse`, an unknown value counting as strictest)
unless the request says `allowLowering`; a write it ignores changes no row.
A core writes the rows itself, once, on a store with no stage row (E2EE
§2.13 "Default stage"). When it opens: the stage its backend configured
for a core it opened in its own process, or else, for an app whose E2EE
system tables already hold a row, `"accept"` with no cuts. Otherwise an
app with those tables is provisional (no row written, `Accept` told, no
older client refused) until the tick that accepts its first E2EE row, as
the device-account stage locks at the first founding: the core then
writes `"unpublished-only"` with its cut at its accepted position after
that tick (2.0.0-beta.11 wrote `"refuse"` with both cuts there), so every row accepted while provisional keeps the `accept` rules.
A backend's setting before then wins and nothing is locked. While
provisional, the core first writes `encryption.provisional` (value
the new app's stage, `"unpublished-only"`, or `"refuse"` from 2.0.0-beta.11;
never read) before any tick that could accept an E2EE row, so a lock lost
to a stop or a failed write is made when the core reopens: a store holding
E2EE rows, no stage and that row locks `"unpublished-only"` at its
accepted position then, where one without it (an app from before this default)
stores `"accept"`. The row is never removed; a stored stage wins over it,
and `read` ignores it. Those are the rows and
values a set stage writes, so the encoding and its corpora are unchanged;
an older core reads them as it reads a set stage. A stage
value the core does not know reads as `"refuse"` (fail closed), and a
missing or unreadable cut as `u64::MAX` (no recorded history judged). The
core tells clients the stage, its cuts and the closed stages
(`jazz::protocol::EncryptionStages`, encoding `encryption-stage-v1`); it
judges no rows by them itself. The
rows are new names in an existing table, so an older core opens a store
holding them and ignores them (its clients are then told no stage, which
they read as `"accept"`). The kept cuts under `"accept"` are part of
`encryption-settings-v1` as first released: no build that drops them on
loosening has shipped.

The deploy catalogue is not a host table. Schemas, lenses and every
permissions revision are the store's own catalogue tables (`_jazz_schemas`,
`_jazz_lenses`, `_jazz_permissions`, beside `_jazz_versions` and
`_jazz_names`; `crates/jazz/layers/db/src/catalogue.rs`, SPEC ch. 10
§10.2), so the runtime and the server read one source. The server writes
them through the store's thread (`crates/jazz-server/src/server/catalogue_storage.rs`
`CatalogueStorage::put`, `HostTables::catalogue_put`) and a deploy admits
and activates in the same transaction (`Db::apply_catalogue`); it reads them
on the read-only connection (`HostReader::catalogue`) and rebuilds its HTTP
index from the rows (`catalogue.rs` `CatalogueIndex::from_rows`). There is
no catalogue log and no runtime snapshot: earlier builds of format 1 kept
them as `_jazz_host_catalogue` (`JCAT` entries) and
`_jazz_host_runtime_catalogue` (a postcard `CatalogueSnapshot`); no release
wrote them and nothing reads them now. A definition the server cannot parse
fails startup. An account row that does not
decode (an id that is not 16 bytes, a negative counter) makes that lookup
or command fail unavailable.

## Pinned evidence

- `crates/jazz-server/fixtures/server-data-dir-v1/` (README there): a
  catalogue-driven server's `jazz.sqlite` after two deployments (one with a
  migration), two rows and one registered account.
  `server::data_dir_corpus::pinned_server_data_dir_reopens_and_accepts_current_writes`
  reopens it and checks the deployments, migration graph, permissions,
  Alice's pinned account and both rows, then writes a deployment, an account
  and a row, and reopens again. `dev/gates/storage-compat.sh` runs it by
  exact name.
- `crates/jazz-server/fixtures/server-device-account-tables-v1/` (README
  there): a server's `jazz.sqlite` after one device account published its
  key and the setting was `"unpublished-only"`.
  `server::device_account_corpus::pinned_device_account_tables_read_back_and_accept_current_writes`
  reads back the key, the counts and the setting, publishes the same key
  again (same account), sets `"refuse"`, and reopens. `dev/gates/storage-compat.sh`
  runs it by exact name.
- `crates/jazz-server/fixtures/server-encryption-settings-v1/` (README
  there): a server's `jazz.sqlite` after the backend moved
  `encryption.classicalKeys` to `"unpublished-only"` and then `"refuse"`,
  with rows accepted between.
  `server::encryption_settings_corpus::pinned_encryption_settings_read_back_and_accept_current_writes`
  reads back the stage and both cuts, checks the reopened core tells them,
  moves back to `"unpublished-only"` (keeping that cut), and reopens.
  `dev/gates/storage-compat.sh` runs it by exact name.
- `crates/jazz-server/fixtures/server-encryption-settings-v1-accept-after-refuse/`
  (README there): the same steps, then `"accept"`, which keeps both cuts
  and closes the refusal in `encryption.earlier`.
  `server::encryption_settings_corpus::pinned_loosened_encryption_settings_keep_refusing_older_clients`
  reads back `"accept"` with both cuts and the closed refusal, checks the
  reopened core tells `"accept"` with it yet refuses a link without the
  stage and admits a current one, and that `"unpublished-only"` then
  records a new cut.
  `dev/gates/storage-compat.sh` runs it by exact name.
- `crates/jazz/tests/catalogue_rows.rs`: a deploy reads back as published,
  a reopened store admits from its own rows, a failed change leaves nothing,
  and every permissions revision is kept.

## Changing it

Until alpha.60 ships, re-run the producer and re-pin. Afterwards a rename of
a host table, column or key, a new value encoding, or a change to how tables are
created needs a new key version (or a `STORAGE_FORMAT` bump) read beside the
old one, and a new corpus beside this one: a server must never open a pinned
file and find an empty table where state was.

## Concurrency (not durable, for reviewers)

One thread owns the store's connection and runs both host writes and the
runtime (the Durable Object model: one writer per file, no `SQLITE_BUSY`).
Host writes run ahead of queued runtime work, in tick-slice-sized rounds, so
they wait for at most one runtime job or tick slice. Host reads (a login,
catalogue reads) use a second, read-only connection and never
wait for the runtime; they see every write that returned before they began.
If the runtime panics, the thread closes its sessions, reopens the file and
restarts the runtime; a second panic within a minute leaves it stopped and
`/health` unhealthy, with the host tables still served.
