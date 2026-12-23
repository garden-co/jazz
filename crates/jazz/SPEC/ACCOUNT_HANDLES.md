# Account admission and identity linking

## Overview

Implementation contract for #2611. Accounts are stable application-scoped
ownership identities. Principals remain exact `(iss, sub)` pairs and retain
provenance. Authenticating a principal does not register it. Public application
contexts require an opaque AccountHandle created by the account helpers.

The Rust core owns registry transitions and verifies admission. Shared
TypeScript owns credential refresh, account selection, and observable state.
Environment adapters own credential persistence. Framework adapters subscribe
to the shared state; they do not implement independent authentication flows.

## Registry invariants

- Within one application registry a principal can be assigned to at most one
  account, permanently. Revocation never deletes or reassigns that association.
- Active admission and permission to manage identities are distinct from the
  permanent assignment. Founders initially have both permissions.
- External registration is explicit and ordered. Login only resolves an
  existing active assignment. The explicit login-or-register operation resolves
  an active assignment or creates the first assignment in one serialized owner
  request. It never reactivates or reassigns a revoked principal. Concurrent
  requests and retries converge on the same assignment; after a storage
  failure the next lookup reads committed state rather than assuming success.
- Local-first founding is deterministic from the application namespace and
  verified founding key identity. It is usable offline; arbitrary external
  assignment cannot be accepted offline.
- A linking request records the destination account, approving principal,
  approving admission generation, exact candidate principal, random nonce,
  and expiration. Acceptance authenticates the candidate independently.
- Acceptance atomically checks the approver is still admitted with management
  authority in the recorded generation, reserves the candidate's assignment,
  and records consumption. Competing claims cannot both succeed.
- A completed nonce is idempotent, but replay cannot reactivate a revoked
  identity. Revocation/reinstatement cannot revive old pending approvals.
- A successful response follows durable commit. Storage errors cannot publish
  speculative admission in memory. Authority restart preserves assignments,
  revocations, and replay outcomes.
- Relays (browser workers, native relays, trusted backends) cannot
  independently accept registry mutations. Routing must preserve the
  application's single authoritative decision order in Core.
- Provider JWT claims never supply an authoritative account ID. Existing JWT
  verification supplies a principal; the registry supplies its account.

## Public API

An application-scoped account manager provides:

- `createLocalFirst(): AccountHandle`: synchronous offline founding and selection.
- `getLoggedIn(): AccountHandle | undefined`: local selected state, not a fresh
  remote admission guarantee.
- `loginWithBackend(): Promise<AccountHandle>`: the app's backend names the
  signed-in user (its `authenticate`), and the core resolves or creates that
  identity's account and selects it. The client receives no credential.
- `linkWithBackend(guest): Promise<AccountHandle>`: link the selected
  local-first guest to the user the backend names, and select a handle acting
  as that user.
- `logout()`: clear selection and stop credential use without remote revocation
  or silently deleting recoverable local-first credentials.

Async failures reject with typed errors and preserve the previous selection.
Concurrent operations cannot restore a login after logout or overwrite a newer
selection. Successful remote side effects remain discoverable through login
when the initiating UI operation was canceled.

Default provider integrations use login-or-register for signup, signin and
restoration. Linking is an explicit alternative before enrollment: a hybrid
application must not automatically register the incoming identity before calling
`linkWithBackend`. The core primitive does not infer linking or merge accounts. Existing
strict login and registration operations retain their original semantics.

The ordered owner performs login-or-register by looking up current admission and,
only for an unassigned principal, persisting the existing Register command. No
new durable record or wire encoding is introduced. Existing-account resolution
does not emit a registry-change notification.

Handles are opaque, immutable, application-scoped objects. They expose account
ID and acting principal, not secrets. Existing contexts remain bound to their
handle; selection changes require a new context. Runtime checks complement TS
branding. A handle is not a substitute for server-side authorization.

## Framework state

Shared observable state distinguishes restoring, logged out, ready, and pending
operations. A pending login/link preserves the current handle. Operation errors
are observable without destroying a working context. Framework providers own
context lifecycle and dispose the old context when deliberately switching,
without treating successful linking as proof that pending writes synchronized.
SSR state is request-scoped. Native secure storage and browser persistence are
adapters, not separate implementations of the state machine.

## Ownership, storage, and wire

Account ownership and exact principal provenance must both survive writes,
replication, and reopening. Equality must be explicit and consistent across
policies, joins, indexes, and JS; no partially comparing principal tuple.
`$createdBy` and `$updatedBy` are structured author values:
`{ account, identity: { issuer, subject } }`. Normal account contexts supply a
non-null UUID account ID. System writes use the reserved account UUID
`00000000-0000-0000-0000-000000000000`, issuer `urn:jazz:system`, and the
originating node UUID as subject. This account cannot be registered, linked,
or claimed through an external credential. The originating node is preserved
through replication and reopening; relays never replace it with their own ID.
Persisted system authorship is provenance, not the internal permission-bypass
capability. Decoding an author must never create that capability.
Authoritative permission advice on a shared backend carries an immutable
per-request delegated session binding (principal plus admitted claims) through
the native and sync boundaries. Only a backend-admitted or scope-isolated relay
link may carry that binding; ordinary account sessions, administrators, and
authority links cannot self-delegate, and SYSTEM-shaped row provenance is never
a fallback permission subject. The advice intent uses the current postcard wire
shape for this unreleased matched-release alpha; cross-build v1 compatibility
is intentionally not promised. Native query/control rows retain their existing
versioned native encodings.
Derived aggregate results have no originating write and omit author metadata;
they do not manufacture a system author or expose a nullable author record.

Accountless anonymous readers have no admitted account (`session.user`
is null). The policy binding for `user` is absent until an
account is admitted, so ownership checks fail closed; explicit anonymous-access policies remain
available. An accountless ordinary principal cannot author new persisted rows.
Rust interns the entire author structure, including account and both principal
fields. Intern handles are process-local implementation details and never enter
storage or wire encodings. Account ownership policies compare `.account`;
whole-author equality compares every field, so two linked identities acting for
one account remain distinct authors. JavaScript object reference identity is
not a portable equality contract.
The final PR must document exact before/after ownership representation and all
new durable and wire codecs before review. This work precedes storage freeze.

Linking changes authorization; it does not migrate data or merge accounts.
Pending local writes remain recoverable until synchronized. Account handles
must not open storage belonging to another account, and remote revocation must
have defined effects on admission, ongoing subscriptions, and writes.

## Acceptance

Exercise public APIs for offline founding/reopen; explicit registration;
unassigned login rejection; signup/link/reload on a second device; exact-issuer
separation; competing claims; expiration; cancellation; approver revocation;
nonce replay after revocation; durable restart; storage failure; and unrelated
account denial. Prove test sensitivity with meaningful planted negatives.

Cover browser, Node, and RN bindings plus React, Svelte, Vue, and Solid state
adapters. Update examples, all starter variants, and auth documentation to use
handles. Retain low-level principal APIs only where explicitly appropriate for
server authentication and internal tests, not as an application context bypass.

## Open Questions

Implementation details and remaining work are tracked in #2611. The PR must
resolve ownership representation, durable registry integration, and remote
revocation semantics before it is considered ready.

## Revocation ordering

Revocation is an admission boundary, not an erase or synchronous drain barrier.
Registry login and revocation are serialized by the core authority. A bounded
operation admitted before revocation may finish, including an already-admitted
write or subscription delivery. Every later inbound operation and outbound
subscription tick must recheck admission; idle sessions observe registry changes
and close. Trusted backend/admin service connections use their separate
authority and are not public account sessions.

The server edge that used to authenticate the original JWT and resolve
admission against the core was removed (#3235); sessions are admitted by Core
itself, as described above. A service-authenticated registry lookup is
read-only: it cannot register, found, link, or revoke an identity, and public
account mutations are never forwarded under a relay or backend service
credential.

## Context lifecycle and linking

An account's enrollment authority is independent of its context's active
transport. Omitted context `serverUrl` means local-only; it must not be filled
implicitly from the handle. A supplied URL must match the handle's registry.
The handle-derived registry authority participates in the durable account
namespace even without transport: registry, application, environment, and
account identify the root. Exact acting identity additionally partitions live
sessions. Two registries assigning identical account UUIDs must never alias
local storage. Applications cannot supply or override this internal authority
field separately from the opaque handle.

Enrollment has no dependency on an open database or a framework. `linkWithBackend`
operates on the selected handle's credential and the core registry only; it
never enumerates contexts, drains uploads, or rewrites transaction authors.

The application or local-first auth helper uses the general lifecycle sequence:

1. Stop admitting application work and call `oldContext.shutdown({ waitForSync: true })`.
2. If synchronization fails, retain the existing selection and usable context;
   do not proceed to linking.
3. Call `accounts.linkWithBackend(guest)` outside any Jazz context.
4. Open a new context with the returned handle. If linking fails, a new context
   may be opened with the manager's unchanged previous handle.

Ordinary shutdown without `waitForSync` retains its local-durability behavior,
including offline teardown. The explicit graceful-sync option waits for pending
writes to reach the core and then closes. It is a general context facility, not
an account-protocol primitive. A shared client must release other holders before
its final holder requests graceful-sync teardown.

Transactions retain their complete original author. An external identity must
never upload pending local-first transactions as if it were that author. This
release uses sync-before-switch; it does not add cross-author replay authority.

## Native account roots and advisory admission

The RN platform supplies its absolute application storage directory; JavaScript
supplies no filename or path. The native account filename is lowercase SHA-256
hex plus `.sqlite`, over these exact bytes in order:

- ASCII `jazz-native-account-root-v1` followed by one NUL byte;
- each of canonical registry URL, canonical application UUID, and environment:
  big-endian unsigned 32-bit UTF-8 byte count followed by those UTF-8 bytes;
- the account UUID's 16 raw bytes in standard UUID order.

Application names resolve through the shared application-ID derivation before
this encoding. Registry URLs use the same canonical HTTP(S) account endpoint
as the shared handle; optional ws/wss transport URLs normalize to HTTP(S) only
for comparison. The exact acting principal and active transport are excluded
from the filename. Linked principals share the durable account root only after
the prior live identity closes. Same-principal contexts share the relay while
owning independent foreground node leases and shutdown lifetimes.

The shared TypeScript JWT decoder supplies local advisory provider claims to
native admission and same-identity refresh. Rust uses the common JavaScript
numeric/value projection and reconstructs reserved author bindings from the
admitted identity. These claims cannot grant remote admission: the server
verifies the original bearer and constructs its own policy binding. Refresh
changes neither account nor acting principal. Local claims and subscriber
bindings update together; upstream renewal reconnects with the new bearer.

## Durable policy-binding directory

The directory retains the existing typed provider-claim node encoding. It
stores the exact author identity plus a native record with `derived_v2: U8` presence mask and
`claims_v1: Array<Record>` typed provider-claim nodes, omitting the canonical
identity-derived entries (`user` and its structured paths, `authMode`, and the
namespaced `iss`/`sub`). Writing omits an entry only when it equals the value derived from the
stored identity; other portable scalar bindings remain stored verbatim. Mask bits follow the canonical UTF-8 order of the
derived entries present for the identity: `\0claims:iss`, `\0claims:sub`,
`authMode`, `identity`, `identity.issuer`, `identity.subject`, and (only for an
accounted identity) `user`, as bits 0–6. `derived_v2` replaced `derived_v1`
when `session.user` became the account; a `derived_v1` record fails the
descriptor check rather than decoding under the old names. Reading rejects entries stored both explicitly and in the mask and reconstructs only the mask-selected entries from that
identity before producing the policy-binding key. Partial internal bindings
therefore remain exact; missing claims are never implicitly added. Provider
claims named `user` remain separately namespaced and are retained.

In-memory policy equality and its digest still include the complete canonical
binding. Structured author records contribute their native descriptor and
payload to that comparison encoding; process-local intern IDs never enter it.
This introduces no generic record-valued durable key or migration-lens default.

## Backend account selection and request scopes

`createJazz` (`jazz-tools/backend`) opens its own session as the backend: an
internal session owner selects the backend account once, at start, with the
core's backend secret. No public session can select or switch to a backend
account; the public Node `createJazzClient` refuses a backend secret and
serves only backend clients (`credential`). Application/schema, driver and
server URL are configured once. Admission sends
`POST /apps/{app}/backend/admit` with `X-Jazz-Backend-Secret`; the configured server's existing
backend-secret validation must succeed before the host issues an opaque handle.
A reachable server is required, including for memory-driver initialization.
Core validates that service credential on the backend transport; identity
registration and linking resolve through the core registry.
Browser and React Native hosts reject backend selection through their absent
backend admission adapter.

Backend handles use the nil SYSTEM account UUID and exact identity
`{ issuer: "urn:jazz:system", subject: backendNodeUUID }`, and SYSTEM
provenance on rows the backend writes names that same UUID. A persistent
backend's runtime also writes transactions as that node. A memory backend's
counter starts over on every open, so the handle pools one random version-4
node of its own: its transaction ids name that node while its provenance keeps
the backend's. Backend credential material lives in a
private WeakMap; it never enters snapshots or persisted account preferences.
Graceful backend shutdown fences all request scopes and waits for every
transaction originating on its node, regardless of the credited user. Trusted
backend reopen recovers those same pending uploads. Ordinary user barriers
remain author-scoped. Reopening an in-memory backend handle after a failed
transition reuses its pooled node and seeds that node's retained clock
high-water before accepting new writes; an incomplete clock handoff prevents
reuse. This receipt is process-local and adds no durable encoding.

Copied handles and SYSTEM identity objects confer no authority. Ordinary JWT
registration, login, linking, and token extraction cannot mint or use backend
handles. Logout fences late admissions and invalidates all issued handles.

A backend client of the app's Jazz (`jazz.createClient()`) carries
backend authority in its `db`. `jazz.sessionFor(request)` asks the app's
`authenticate` who the request's user is and resolves that user's account
through the core registry; `client.forUser(session)` creates an immutable
policy scope for it; the backend does not verify external JWTs itself (an app can use
`fromJWT` as its `authenticate`). External JWT claims cannot choose an account.
The scope reads and writes through a store and a connection of its own, which
states the session under the backend's credential and which the core admits as
that user; handles for one user, login and claims share it, and it closes when
unused. It does not change the backend's selected account. These operations do not switch the shared owner to serve concurrent
requests. `await client.withAttribution(session)` retains backend permissions with
that user's authorship. A trusted remote client can use the same original
request session in the process that verified it. The app ID returned on
backend admission must match the session's app. A separate process can
resolve an external user ID for attribution through the
same trusted lookup as `forUser`. Raw session objects and
arbitrary issuer/subject arguments are not public impersonation capabilities.

Backend selection follows the same detach, sync, shutdown, retry and logout
lifecycle as other accounts. Transitioning to a user opens an ordinary native
runtime without backend policy bypass, rather than relabeling a privileged
runtime. Selection is ephemeral; persistence clears the selected local-root
index while retaining all local signing roots. No row, storage, or query-wire
encoding changes are introduced by this account selection capability. Native
SYSTEM authorship and backend admission remain Rust-owned.

## Expo account selection

The Expo helper prepares accounts outside contexts, using shared JavaScript
selection semantics and native Rust entropy/signing. Retained roots use the
existing `jazz-account-selection-v1` JSON preference record in OS SecureStore;
this is neither row storage nor a server wire format. The key is
`jazz.account-selection-v1.` followed by lowercase SHA-256 hex over UTF-8
`JSON.stringify(["jazz-account-selection-v1", canonicalRegistry, env, profile])`.
Defaults are `dev` and `default`; the registry already includes the canonical
application UUID, so app-name/UUID aliases share the same selection.

Each read/transform/write runs synchronously under a native serializable `flock`
on `account-selection-v1.lock` in the platform-owned application storage root.
JavaScript cannot supply this path. The lock spans separate runtimes/processes,
rejects same-thread recursion, and releases on normal return, exception, or
process death. No relay lifecycle mutex spans lock acquisition or the callback.
The callback must return undefined synchronously; SecureStore operations use no
biometric-prompt options. Older native builds without the lock fail preparation.
Persistence errors remain observable and prevent a new handle from supplying
credentials until retention succeeds; roots are never truncated to fit storage.

## Account registry state

A server keeps each application's registry as its current state, in two host
tables of the application's store file: `_jazz_host_account_identities` (one
row per assigned principal: exact issuer and subject, account, admission flag,
management flag, admission generation) and `_jazz_host_account_links` (one
row per pending or accepted link approval, keyed by its nonce). The columns
and encodings are in `dev/proofs/server-host-tables.md`. There is no command
journal and no replay: opening the registry reads nothing.

The decisions are `account_registry::apply` over an `AccountState`. A server
runs each command's reads, decision and writes in one savepoint on the store's
only writer connection, durable (`synchronous = FULL`) before the result is
acknowledged; a refused command writes nothing. A login reads committed state
by primary key and caches nothing, so a stale owner cannot admit from old
state: after a revocation commits, every later lookup refuses. A write whose
durable flush reports a failure has an unknown outcome until the next read;
the owner announces it so live sockets re-check. Assignments, nonce
consumption and revocation keep the state-machine semantics above: an
assignment is permanent, revocation is never undone, and a link request
deletes approvals that expired unaccepted (accepting one afterwards finds no
intent).

## Shared client session lifecycle

The high-level TypeScript `createJazzClient` composes the account manager and
one immutable-handle-bound client. Host adapters prepare credentials/storage and
open clients; framework adapters observe the shared snapshot and acknowledge
consumer detachment. Rust remains the registry/authorization authority. The
session API introduces no wire format; its one stored record is the account
selection below.

The client-side account selection store (`jazz-account-selection-v1`, local
helper preferences rather than a database codec) keeps every local-first root
and at most one selection: a root index (`selected`) or, for a user the app's
backend signed in, `backendUser` (`jazz-backend-user-v1`: account UUID,
identity and the claims `authenticate` returned at sign-in, never a credential
or bearer). A reload reopens that selection before any network request, so a
device with a remembered account never founds a fresh guest and opens offline;
the backend still states the identity on every connection. The following
session's first answer confirms it: another user switches, a confirmed
signed-out answer signs out (and clears the record), and different claims sign
the same user in again. Readers without `backendUser` ignore it and drop it on
their next write; stores without one keep their exact earlier bytes.

Following the backend never publishes a contradicting transient: a switch from
one backend user to another is one transition (`transitioning` from the first
user to `ready` as the next, the first torn down as on logout, `clearOnSignOut`
included; a failed sign-in ends signed out, never back on the first). A
sign-out confirmation signs out only the account its check started with. A
404 from the backend-user route is retried with backoff and stops the watch
only after three in a row over three backoff intervals; a stopped watch
rejects every later `reauthenticate`.

A transition publishes no usable client, waits for registered framework consumers
to detach, and gracefully shuts down the old client with `waitForSync: true`.
Only then may enrollment/selection change. A sync failure prevents enrollment and
restores the old usable client. A later teardown failure cannot publish a dead
client. Enrollment failure may reopen the previous selection; successful
enrollment followed by failed local selection persistence or client startup
retains the actual new selection and exposes an error. Retry reattempts local
persistence/startup without repeating the registry operation or fabricating a
rollback. A root-retention retry must prove the exact signing root is durable
before credentials are usable.

Ordinary overlapping account commands reject rather than silently target a
later account. Logout/close supersede pending work and fence late publication.
Logout awaits durable selection clearing; it does not delete retained roots,
revoke identities, or sign out of the external provider. Ordinary close preserves
local durability without requiring online sync. The returned session object is
immutable; snapshots are immutable and contain no raw credentials.

React's configured provider and `useJazzSessionOwner` share one owning lifecycle;
StrictMode replay and Suspense layout replay must not duplicate ownership or leak
consumer leases. An externally supplied session remains caller-owned when a
provider unmounts. Startup and signed-out fallback UIs can read session state and
invoke retry/auth commands; active query subtrees detach during transitions.
