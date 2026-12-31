# BandBook benchmarks

BandBook is a Notion clone with issues, for running a band. These benchmarks
own the **policy-scoped page reads** area: how fast one member sees the
workspace pages and their own pages when every read goes through an owner /
inherited-organization policy, one-shot and live.

## CodSpeed cases

| Case                                             | Former case                                        | What it measures                                  |
| ------------------------------------------------ | -------------------------------------------------- | ------------------------------------------------- |
| `band_book_workspace_pages_unrestricted[100000]` | `policy_free_org_page50[100000]`                   | Workspace page, allow-all control                 |
| `band_book_workspace_pages[100000]`              | `owner_or_org_policy_org_page50[100000]`           | Workspace page under owner OR organization policy |
| `band_book_my_pages[100000]`                     | `owner_policy_page50[100000]`                      | My pages under owner-only policy                  |
| `band_book_workspace_pages_live[100000]`         | `subscribe_owner_or_org_policy_org_page50[100000]` | First published page of a live workspace view     |

All other former cases, and the four above at 10,000 rows, keep their former
names in the `nightly` bench target, which the nightly CodSpeed run measures
on main (not merges or PRs). The workload is unchanged, so their CodSpeed
history continues under the same names; the renamed per-merge cases start a
new history.

## Workload

The fixture is a small native workload: 100 document owners, grouped into 25
organizations of four owners. Every document has an owner, organization,
completion flag, unique update timestamp, and title. The third owner in each
organization is its admitted member. The other owners can still read their own
documents under the direct-owner branch of the policy.

This example and its benchmark are adapted from Tobias Lins's
[#2996](https://github.com/garden-co/jazz/pull/2996). They use invented public
fixture data, not an adopter schema. See
[#2985](https://github.com/garden-co/jazz/issues/2985) and the performance log
[#2913](https://github.com/garden-co/jazz/issues/2913).

## Measurement contract (fixture revision 3)

Each sample reads the first page of 50 documents ordered by descending
`updated_at`, with a literal equality on `owner_id` or `org_id`. All reads use
the same admitted non-SYSTEM identity (owner 2) and exclude deleted rows.
One-shot reads use `ReadTier::Remote` through the trusted identity API;
subscriptions use `ReadTier::LocalOnly`. The database is history-complete. The original one-shot cases measure no transport or
subscription delivery.

Compare identical data, indexes and queries across an explicit unrestricted SELECT policy,
owner-only policy, and owner OR inherited organization membership. The owner
query returns 50 rows in all three arms; the org query has a matched unrestricted
and inherited-policy pair. Organization membership is fixed as scale grows.
The unrestricted control uses `PolicyExpr::True`: omitted policies now deny
non-SYSTEM reads under `INV-RLS-15`. Historical `policy_free_*` benchmark IDs
remain stable, but their intended contract is an unrestricted result, never an
empty denied read. Revision 2 adapts the fixture to current authorization semantics;
data, queries, identities, expected rows and timing boundaries are unchanged.
Retain the explicit revision boundary when comparing to revision 1: the control
now compiles an allow-all policy instead of relying on an implicit grant. Do not
compare a missing-policy empty result as an equivalent workload.

Owner 3 owns the newest documents in organization 0, so the measured organization
page requires inherited access; it cannot pass through ownership alone.
Revision 3 adds ordered `(owner_id, updated_at)` and `(org_id, updated_at)`
indexes by default. The receipt's `single` mode keeps only the original
independent single-column indexes as a matched control. Compare `single` and
default results within revision 3; the requested page size alone does not
prove bounded scan work.

CodSpeed runs the 100k table scale on every merge (the `nightly` target, measured nightly, also has 10k), three
samples of one first query each, with mimalloc and a SQLite file (WAL, `synchronous=NORMAL`). Each input reopens the seeded store
and prepares the query outside the timer. Only `all_for_identity` execution and
result construction are measured. Teardown, seed transactions, public query
preparation, and storage-counter extraction are excluded. This is runtime-cold,
not OS-page-cache-cold or end-to-end reopen latency. Divan receives result rows
as its output. No warm-query cache samples are mixed in.

The `subscribe_` cases reuse the fixture, queries, identities, allocator and
fresh-runtime boundaries, but measure `subscribe_for_identity` through its first
published page, including native runtime progress. They use **Local tier with
immediate local updates**, not Global: a standalone Global subscription requires
an authority settlement receipt this no-network fixture does not supply. The
seed has no pending writes, but these remain separately named endpoints, not
interchangeable timing samples. Subscription finalization is outside the timer.

The standalone receipt reports seed, reopen, public preparation, query and
close phases separately, plus **logical** storage read counters (not physical disk I/O). It sweeps limits
1/10/50 and includes the owner-policy org diagnostic. An optional fourth
argument deletes that many trailing document rows before reads. This leaves
the owner 2 and organization 0 pages intact while measuring the cost of a
nonempty deletion register. A fifth `restore` argument restores those rows
before reads, to measure the register cost with no currently deleted rows.
The receipt reports mutation setup separately.
Throughput means complete page queries/s, not scanned rows/s.

The contributor's original benchmark timed reopen + query + close, omitted
exact-result assertions, and assigned organization groups as a function of
table size. These corrections deliberately establish a **new baseline**;
do not compare its old milliseconds directly with revision 1.

## Contention (`benches/contention.rs`, nightly)

Two bands share one durable server. A member of band B opens their newest
pages (`band_book_open_my_pages_*`) or checks one off
(`band_book_check_off_page_*`, timed until the server acknowledges it). Each
runs idle and `during_workspace_open`, while a member of band A reopens its
5,000-page workspace on two devices back to back. Opening a workspace loads
the app's sidebar: every page, oldest first, with no page bound, under the
own-pages OR workspace-member policy. Each open is a query the server has not
seen (its limit, always above the page count, changes per open), as a fresh tab
would be: a repeated one-shot remote read resumes from its checkpoint and skips
the rows it already sent, which made later opens about half as costly. All clients are ordinary JWT users over
WebSockets, each on its own thread. The fixture is in
[src/contention.rs](src/contention.rs); the server and client threads come from
`jazz_testkit::contention`.

The difference between the two arms is how long one large read holds up
another tenant's cheap request. On a 4-core development VM on 2026-10-28, each
workspace open took about 255 ms, and both requests went from about 2 to 3 ms
idle to about 250 ms during the opens. With a 20,000-page workspace on four
devices, they took about 3.2 s.

## Run

```sh
cargo test -p jazz-example-band-book-benchmark --test pages
cargo check -p jazz-example-band-book-benchmark --all-targets
cargo bench --profile perf -p jazz-example-band-book-benchmark --features jazz-benchmark-guard/mimalloc --bench walltime
cargo bench --profile perf -p jazz-example-band-book-benchmark --features jazz-benchmark-guard/mimalloc --bench nightly
cargo test -p jazz-example-band-book-benchmark --test contention
cargo bench --profile perf -p jazz-example-band-book-benchmark --features jazz-benchmark-guard/mimalloc --bench contention
cargo run --profile perf -p jazz-example-band-book-benchmark --features jazz-benchmark-guard/mimalloc --bin band-book-policy-read-receipt -- 10000
cargo run --profile perf -p jazz-example-band-book-benchmark --features jazz-benchmark-guard/mimalloc --bin band-book-policy-read-receipt -- 100000 OwnerOrOrg single
cargo run --profile perf -p jazz-example-band-book-benchmark --features jazz-benchmark-guard/mimalloc --bin band-book-policy-read-receipt -- 100000 OwnerOrOrg composite 1000
cargo run --profile perf -p jazz-example-band-book-benchmark --features jazz-benchmark-guard/mimalloc --bin band-book-policy-read-receipt -- 100000 OwnerOrOrg composite 1000 restore
```

Record checkout SHA, executable hash, features, allocator and host alongside
local receipts. Do not time while builds/tests/profilers compete on the host.
Adding the `benchmark` label to a PR runs the CodSpeed native workload matrix
once. The fixture
uses only invented data. Composite indexes change the physical index layout;
compare against a freshly seeded `single` fixture, not an old-format store.

Correctness CI checks exact ordered IDs against an independent policy oracle,
including direct owner, inherited-only access, non-members, empty pages and
limits larger than the available scope.
