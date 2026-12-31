# jazz-blood

> **Experimental:** client only, backends are TypeScript. Tested on Linux x86_64; macOS is
> untested, and WebAssembly is not supported.

The Blood runtime for Jazz: package `jazz`, which opens an app as one of its users through
the [`jazz-ffi`](../../crates/jazz-ffi) C ABI. It is written in Blood alone, with no C code
of its own, and needs Blood 0.0.26.

It has typed queries (filters, sorting, limit and offset), inserts, updates and deletes,
transactions, live queries, and sign-in with a device account or the app's own token.
Transactions are mergeable: they commit on `Ok` and roll back on `Err`.

Apps use it through typed bindings: `npx jazz-tools generate` writes `jazz_app.blood` from the
app's `schema.ts`. [`example/`](example) is a small to-do app built that way, and
[the setup page](../../docs/content/docs/setup/blood.mdx) explains it step by step.

For a nullable patch field, `.Unchanged` keeps the stored value, `.Clear` writes null and
`.Set(value)` writes a value. A nullable insert field whose default isn't null uses the
same choices, with `.Unchanged` selecting the default. Other nullable insert fields take `.None` or
`.Some(value)`.

## What a user must know

- **One `Db` belongs to one task.** It can't be handed to a forked task, and it must be
  ended with `Db.close`. A live query must be ended with `Live.close`.
- **Answer each token request within a minute.** With `.Bearer` sign-in, call
  `db.token_request` regularly and reply with `db.answer_token` or `db.sign_out`. A request
  left unanswered lapses: the user stays signed in, and Jazz asks again. `token_request`
  returns `.None` when none comes in time. A cancelled task still gets a request that is
  already there; only when it would wait does the call fail with `Interrupted`.
- **`live.next` takes a timeout** and returns `.None` when nothing arrives in time. Changes
  wait in memory until you take them. An error ends the live query, except `Interrupted`:
  that says the task was cancelled, and the live query goes on. Cancelling a task leaves
  remote reads and `db.wait_for_sync` running until they finish or reach `timeout_ms`.
- **A write succeeding does not mean the server accepted it.** Call `db.wait_for_sync` to
  learn that the server refused one: `close` doesn't report it. If the wait runs out of time,
  the write is still sent later; a timeout of `0` always runs out.
- **An `insert` that fails with `Decode` has stored its row.** Trying again would store it
  twice.
- **A NaN or infinite float is stored as null** in a nullable column, by `insert` and
  `update`. The generated functions refuse one. A filter that compares with one is refused.
- **Closing** waits up to the timeout you give for writes to reach the server. With a
  `data_dir`, unsent writes are kept and sent after the next open, and `close` succeeds.
  Without one they are lost, and `close` fails with `Unsynced`. A timeout of `0` neither
  waits nor reports them.

## Reading from the server

For `all` and `one`, `.LocalFirst` (the default) and `.Local` return the same rows. Both read
this device, including unsent writes, without asking the server. On a fresh device the result
can be empty. To get rows this device lacks, use `.Remote` or a live query.

- `db.all(q, tier: .Remote)` and `db.one(q, tier: .Remote)` wait for the server's answer.
- `db.subscribe(q)` starts with this device's rows and follows the server. Choose `tier: .Local`
  to follow only this device or `tier: .Remote` to get the server's answer as the first change.

Inside a transaction, `tx.all` and `tx.one` see what this device has plus the transaction's own
writes. To act on the server's rows, read them with `db.all(q, tier: .Remote)` first, then
check them again in the transaction.

`db.one(q, tier: .Remote, timeout_ms: 500)` waits up to half a second. Remote `all` and `one`
default to 10 seconds. Offline, even with a matching unsent write, they fail with
`Interrupted` at the limit. The write stays on the device. With no server configured,
`.Remote` fails with `Refused`. A remote subscription waits for its first result at
`live.next(timeout_ms)`, which returns `.None` if the wait expires.

With a bearer token, answer waiting requests before a remote read and keep `timeout_ms` well
under a minute. A read can succeed during renewal, but if it needs a token to connect, the
same task can answer only after the read times out. Take the request with `db.token_request`,
answer it and retry.

## Linking the library

The release's `libjazz_ffi-<os>-<arch>.tar.gz` holds a static and a shared library. Take
only the static one: with both present, the linker picks the shared one and the app does
not start.

```sh
mkdir -p vendor/lib && tar -xzf libjazz_ffi-linux-x86_64.tar.gz -C vendor/lib ./libjazz_ffi.a
```

The app's manifest adds `ffi: Ffi { common: Link { lib_dirs: ["vendor/lib"] } }`, and its
dependency on `jazz` needs `allow_ffi: true`. A Git dependency also needs
`allow_callbacks: ["jazz_blood_on_event", "jazz_blood_on_request"]`.

## Not yet

- The filters `in`, `notIn`, `startsWith` and `endsWith`, and joining filters with OR.
- Read tiers inside transactions, write durability tiers, serializable transactions, upsert
  and restore.
- Related rows, and choosing which columns to read.
- Session state: sync status, refreshing or linking an account, disconnecting, watching for
  changes, and storing the device key for you.
- Sharing an app between tasks, and cancelling calls.
- History, deleted rows, creation and update columns, permission checks and members.
- Collaborative text and JSON editing, and file uploads.
- Sessions that follow whoever is signed in, and backend clients.
- End-to-end encryption: an app that declares it is refused.

## Tests

The gate runs everything on Linux: it builds `jazz-ffi` and the test server, checks that an
app installed from a library archive starts, runs `blood check`, `blood lint` and the
programs in `refused/` that must not compile, then runs the tests plain and under
AddressSanitizer. It needs Cargo, Node and Clang 16 or later. If the right version of Blood
is not on `PATH`, it downloads it and keeps it under `~/.cache/jazz-gates`. It copies the
library it built into `lib/`, where the tests link it.

```sh
node dev/gates/local-ci-equivalent.mjs --ci-partition blood
```

To run only the tests that need no server, from this folder:

```sh
cargo build -p jazz-ffi
mkdir -p lib && cp ../../target/debug/libjazz_ffi.a lib/
blood test --skip-tag relay,offline
```
