# Jazz on 2.0.0-beta.11 vs 2.0.0-alpha.66 (2026-12-22)

**What this is.** The four Jazz hero apps on published `jazz-tools@2.0.0-beta.11`, against the comparison's alpha.66 copies, measured on the same machine. Every configuration ran twice.

## Result

1. **Regression: StagePlan loads and reloads more slowly, and the Jazz package causes it.** A reload takes about 650–710 ms instead of 350 with local-first, and 260–290 instead of 185–200 on the thin client. In `default` the first load takes about 690 ms instead of 380–420. A control that changes only the Jazz package is as slow as beta.11.
2. **Smaller regression: local-first reloads on Wequencer and BigLabel** are about 20–30% slower (Wequencer `now`: +58% and +19%). BigLabel's first load in `now` is slower too (+22% and +17%). BandChat's reload stays below the threshold used here, though run 2 leans slower (+9% to +17%).
3. **Gain: with local-first, other users see a change much sooner** in all four apps, by 28–54%. BandChat goes from 450–580 ms to about 250–270.
4. **The pipelined thin handshake ([jazz#5508](https://github.com/garden-co/jazz/pull/5508)) works, and shows on reloads over a real round trip.** At 40 ms, thin reloads are 21% faster on Wequencer and 12–13% faster on BigLabel. On StagePlan the slower start (point 1) cancels it: +3–4%. On localhost it hardly shows.
5. **BandChat's thin cross-client time, the watch item on alpha.66, didn't come back.** It was 241 and 179 ms on alpha.66 and 221 and 206 on beta.11, so there is no consistent change. The earlier 303 and 307 ms came from a slower, 2-core machine.

Writes, search and label switching show no other consistent change of 5 ms or more, except that BigLabel's status save in `default` is faster (41 → 30 and 37 → 26 ms). On thin the same save leans slower (37 → 47 and 29 → 33 ms).

## Where StagePlan's time goes

**Corrected on 2026-12-25.** A follow-up on another machine swapped only the Jazz package, version by version, in alpha.66's StagePlan app. It found the cause of most of the reload slowdown, and that opening the store didn't get slower:

- **The slowdown arrives in beta.11.** A `default` reload takes 262–330 ms on every version up to beta.10 and 534 on beta.11.
- **The cause is signing the guest token** ([jazz#6569](https://github.com/garden-co/jazz/pull/6569)). The first key derivation now builds a large lookup table for Ed25519, and the new post-quantum signature adds about 17 ms.
- **Most of the cost is indirect.** In every slow reload traced, a major garbage collection ran just before the WASM loaded, and the browser then compiled that WASM again (150–180 ms) instead of reusing the compiled code of the page before. The same signing calls added to beta.10 give 525 ms, against 313 without them.
- **Returning users see less of it.** This harness uses private contexts and checks every file again. With a normal profile and assets cached as on a CDN, a reload settles at about 300 ms on beta.11, against 231 on beta.10 and 215 on alpha.66.

The observations below are from the first measurement.

StagePlan is the only hero with guest (device) accounts. Three things on beta.11, from milestone traces (`trace/`, five loads each) and one CPU profile per case (five reloads each, unminified build). Both compare alpha.66 with the Jazz-only control:

- **Signing the guest's token, on every load.** The page mints a self-signed token in JavaScript on its main thread (`mintLocalFirstTokenInJs`, a composite elliptic-curve and post-quantum signature): about 62–65 ms. It doesn't show in alpha.66's profile. On a thin reload the socket opens at 149 ms instead of 77, and from there both versions need about 55 ms.
- **More requests on a guest's first load.** Two `GET …/accounts/founding` and one `POST …/accounts/device-account-key` are new, and a new guest's sign-in starts at 287 ms instead of 163. That fits the join being 22–25% slower at 40 ms round trip.
- **Opening the local store** (local-first only). Opening the in-memory WASM store took about 46 ms of main-thread time instead of 10. The follow-up measured 9–15 ms on both beta.10 and beta.11 when compiled code is reused, and 94–98 when it isn't, so the 46 most likely averages the two. The WASM the browser downloads grew from 2,989 to 4,020 KB gzip (8.7 to 12.3 MB raw).

Wequencer and BigLabel have no guest accounts, so the token isn't their cause. In the follow-up, Wequencer's `default` reload got slower gradually, from 530 ms on alpha.66 to 632 on beta.10 and 630 on beta.11. The larger WASM, which it compiles again on most reloads in every version, explains roughly 40 of those 100 ms; the rest isn't explained. BigLabel wasn't part of the follow-up.

## Setup

- **Machine:** 8 vCPU (Intel Xeon 6975P-C), 16 GB, Ubuntu 26.04, Node 24.16.0, headless Chromium 145.0.7632.6 (Playwright 1.58.2). Not the machine of the earlier reports, so don't compare absolute numbers with them.
- **Harness defaults:** 7 runs after a warm-up, 20 samples, 5 s settle. 0 lost samples and 0 self-reloads. One measurement at a time, with the two versions back to back and the order alternating.
- **beta.11 apps:** the upstream heroes at `af9643cce5`, plus BandChat's message index from [jazz#6774](https://github.com/garden-co/jazz/pull/6774) (`b8a4e49a24`, merged since). They were installed outside the workspace, with `workspace:*` pinned to `2.0.0-beta.11`.
- **alpha.66 apps:** the comparison's private copies at `f17ddd0`, with their lockfiles.
- **Control (`control-jazz-only/`):** alpha.66's StagePlan app, Vite and lockfile versions, with Jazz at beta.11 and only the edits its API needs. One run per variant.
- **Seeds:** the Jazz `comparison/seed.ts` files called APIs that beta.11 no longer has. This PR ports them; without that the beta.11 runs can't be reproduced.

**The builds are what they claim to be** (`builds.json`, one probe per app, variant and version):
- `jazz-tools`, `jazz-wasm` and `jazz-napi` resolve to one published version each, inside each app's own `node_modules`. The WASM in every build is byte-identical to the package's, and the server process has that version's native module loaded.
- Local-first is really active: in `default` and `now` a shared worker syncs with the server after the upgrade and on reload. `thin` starts no worker.
- **Transport is the same on both versions.** StagePlan and BandChat sync over WebSocket. Under `next start`, Wequencer and BigLabel can't upgrade to it and fall back to HTTP streaming. The new handshake shows there as 2–3 stream POSTs on a thin load instead of 5.

**Drift.** Convex on StagePlan at the start and end of the first pass: join 362 and 327 ms, reload 124 and 124, cross-client 44 and 41. Load times in the second pass were up to about 25% faster on both versions, so compare within a pass, not across.

**Interruption.** The machine was paused for about six hours early in the second pass. The run it cut into was discarded and redone. Repeating StagePlan `now` on both versions and Convex afterwards (`recheck/`) gave results in line with those from before.

## What else differs between the two sets

- **App code:** bench marks removed, `useSession` → `useJazzSession`, a separate backend client, and permissions rewritten by hand (meant to be equivalent, not verified rule by rule).
- **Toolchain:** Vite 8.0.1 → 8.3.8 and `@vitejs/plugin-react` 6.0.1 → 6.3.0 (not BigLabel). BandChat also has Hono 4.13.18 → 4.13.28, `@hono/node-server` 1.19.19 → 1.19.20, `ws` 8.23.0 → 8.23.4 and `tsx` 4.21.0 → 4.23.16.
- **Same on both:** Next 16.2.11, React 19.2.4, Better Auth 1.7.22, Astryx 0.6.3.

The control rules these out for StagePlan's load times. For the other apps they remain possible causes, the gains included.

## Tables

Each cell is run 1 · run 2. **Bold** marks what I count as a change: both runs moved the same way, one by at least 20% and the other by at least 15%, and by at least 5 ms in run 2. Everything else is noise or too small to call.

### stage-plan

| median ms, alpha.66 → beta.11 (run 1 · run 2) | default | now | thin |
|---|---|---|---|
| sp_join_board | **419 → 685 · 376 → 689** | 870 → 1032 · 871 → 968 | **350 → 536 · 310 → 440** |
| sp_reload_board | **354 → 683 · 356 → 663** | **352 → 713 · 357 → 649** | **200 → 291 · 185 → 262** |
| sp_add_task | 13 → 15 · 14 → 14 | 18 → 15 · 16 → 14 | 17 → 20 · 14 → 15 |
| sp_move_done | 25 → 22 · 16 → 18 | 26 → 21 · 20 → 23 | 21 → 25 · 16 → 20 |
| sp_cross_client | **54 → 34 · 56 → 30** | **58 → 34 · 57 → 35** | 20 → 23 · 15 → 17 |
| JS loaded by the page (KB gzip) | 420 → 466 | 420 → 466 | 354 → 375 |

### band-chat

| median ms, alpha.66 → beta.11 (run 1 · run 2) | default | now | thin |
|---|---|---|---|
| bc_open_room | 1124 → 1119 · 937 → 949 | 1843 → 1779 · 1597 → 1761 | 1179 → 1044 · 906 → 970 |
| bc_resume | 1444 → 1422 · 1141 → 1247 | 1271 → 1269 · 1113 → 1306 | 990 → 1025 · 866 → 995 |
| bc_send | 237 → 220 · 198 → 226 | 222 → 209 · 214 → 214 | 252 → 232 · 204 → 200 |
| bc_switch_room | 142 → 133 · 127 → 123 | 127 → 132 · 129 → 130 | 137 → 138 · 117 → 118 |
| bc_cross_client | **579 → 267 · 454 → 260** | **512 → 260 · 519 → 244** | 241 → 221 · 179 → 206 |
| JS loaded by the page (KB gzip) | 423 → 467 | 423 → 467 | 356 → 376 |

### wequencer

| median ms, alpha.66 → beta.11 (run 1 · run 2) | default | now | thin |
|---|---|---|---|
| wq_open_pattern | 602 → 638 · 552 → 534 | 1288 → 1543 · 1114 → 1300 | 583 → 541 · 445 → 521 |
| wq_reload | **731 → 900 · 619 → 768** | **513 → 808 · 458 → 547** | 365 → 319 · 308 → 282 |
| wq_toggle_pad | 4 → 4 · 4 → 4 | 4 → 4 · 3 → 4 | 10 → 9 · 5 → 7 |
| wq_cross_client | **39 → 26 · 37 → 20** | **39 → 24 · 35 → 19** | 11 → 10 · 8 → 7 |
| wq_concurrent | 139 → 181 · 166 → 146 | 148 → 174 · 139 → 124 | **83 → 59 · 74 → 56** |
| JS loaded by the page (KB gzip) | 523 → 574 | 523 → 574 | 480 → 526 |

### big-label

| median ms, alpha.66 → beta.11 (run 1 · run 2) | default | now | thin |
|---|---|---|---|
| bl_open_releases | 421 → 428 · 361 → 375 | **1064 → 1303 · 943 → 1104** | 435 → 436 · 347 → 355 |
| bl_reload | **337 → 438 · 286 → 377** | **391 → 473 · 314 → 385** | 234 → 225 · 190 → 184 |
| bl_search | 6 → 6 · 5 → 5 | 6 → 6 · 5 → 8 | 6 → 11 · 5 → 5 |
| bl_next_page | **91 → 58 · 74 → 49** | **79 → 65 · 74 → 58** | 17 → 15 · 12 → 11 |
| bl_switch_label | 6 → 6 · 5 → 5 | 6 → 9 · 5 → 5 | 7 → 7 · 5 → 5 |
| bl_update_status | **41 → 30 · 37 → 26** | 40 → 37 · 36 → 27 | 37 → 47 · 29 → 33 |
| bl_cross_client | **74 → 53 · 70 → 43** | **80 → 57 · 70 → 42** | 33 → 36 · 22 → 26 |
| JS loaded by the page (KB gzip) | 545 → 595 | 545 → 595 | 502 → 541 |

The harness's "WASM in build" figure adds up both of beta.11's binaries (10,131 KB). A browser fetches only one of them, so use the 4,020 KB above.

### Jazz-only control, StagePlan

| median ms | alpha.66 (run 1 · run 2) | control: only Jazz changed | beta.11 (run 1 · run 2) |
|---|---|---|---|
| default: join | 419 · 376 | 769 | 685 · 689 |
| default: reload | 354 · 356 | 688 | 683 · 663 |
| now: join | 870 · 871 | 1013 | 1032 · 968 |
| now: reload | 352 · 357 | 705 | 713 · 649 |
| thin: join | 350 · 310 | 494 | 536 · 440 |
| thin: reload | 200 · 185 | 301 | 291 · 262 |
| default: cross-client | 54 · 56 | 34 | 34 · 30 |
| now: cross-client | 58 · 57 | 37 | 34 · 35 |

### Thin client at a simulated 40 ms round trip

| median ms at 40 ms round trip, thin, alpha.66 → beta.11 | run 1 | run 2 |
|---|---|---|
| sp_join_board | 838 → 1047 (+25%) | 880 → 1075 (+22%) |
| sp_reload_board | 500 → 515 (+3%) | 519 → 538 (+4%) |
| sp_add_task | 97 → 98 (+1%) | 102 → 100 (-2%) |
| sp_move_done | 97 → 100 (+2%) | 103 → 104 (+1%) |
| sp_cross_client | 98 → 98 (+1%) | 101 → 101 (+0%) |
| bc_open_room | 1350 → 1354 (+0%) | 1435 → 1384 (-4%) |
| bc_resume | 1158 → 1112 (-4%) | 1237 → 1102 (-11%) |
| bc_send | 274 → 278 (+1%) | 295 → 286 (-3%) |
| bc_switch_room | 110 → 116 (+5%) | 128 → 122 (-5%) |
| bc_cross_client | 269 → 261 (-3%) | 284 → 282 (-1%) |
| wq_open_pattern | 1163 → 1130 (-3%) | 1156 → 1110 (-4%) |
| wq_reload | 677 → 534 (-21%) | 642 → 509 (-21%) |
| wq_toggle_pad | 47 → 47 (+0%) | 47 → 48 (+1%) |
| wq_cross_client | 48 → 48 (+1%) | 48 → 48 (+0%) |
| wq_concurrent | 144 → 133 (-8%) | 148 → 129 (-13%) |
| bl_open_releases | 966 → 973 (+1%) | 970 → 983 (+1%) |
| bl_reload | 450 → 397 (-12%) | 458 → 398 (-13%) |
| bl_search | 5 → 5 (+11%) | 6 → 6 (+7%) |
| bl_next_page | 54 → 54 (+0%) | 56 → 54 (-3%) |
| bl_switch_label | 5 → 6 (+8%) | 5 → 6 (+10%) |
| bl_update_status | 183 → 189 (+4%) | 185 → 186 (+0%) |
| bl_cross_client | 184 → 188 (+2%) | 189 → 186 (-1%) |

**How the delay works.** This kernel has no `netem`, so a TCP proxy between browser and app held every chunk back for 20 ms each way, plus one round trip per new connection. It really delays WebSocket traffic: sockets took 84–89 ms to open, and the first reply came at least 50 ms after the first frame sent. The proxy has no bandwidth limit.

## Not covered

- Local-first at 40 ms, and any other stack than the Convex drift check.
- Why local-first cross-client got faster. For StagePlan the control shows that it comes from Jazz; the change behind it wasn't traced.
- `wq_concurrent` on thin (−29% and −24%) has only 5 samples per run, so treat it as a hint.

## Files

`alpha.66/`, `beta.11/` and `control-jazz-only/` hold the harness JSON per pass: `run-1`, `run-2`, `recheck`, `rtt40-run-1`, `rtt40-run-2`. `trace/` has median milestones and `builds.json` the probes. Raw traces and CPU profiles aren't included.
