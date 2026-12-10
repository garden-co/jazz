# BandChat (Next.js + Better Auth)

BandChat is the small reference app for private rooms, membership boundaries,
inline attachments, and local-first message creation. It is deliberately a
product slice, not another generic Todo tutorial.

## What it demonstrates

- **A chat app, not a demo form.** Rooms in a side nav ordered by recent
  activity, with unread counts; a room view built from the design system's chat
  components; inline image previews, audio players and downloadable file chips;
  emoji reactions; shared sketches; profiles with names and photos. The UI is
  Astryx with the Jazz theme from `@garden-co/design`, using design tokens only.
- **Jazz runs inside the Next app.** `src/lib/jazz.server.ts` calls
  `createJazz`, and `app/jazz/[...path]/route.ts` mounts it under `/jazz`, so
  browsers sync with BandChat's own origin. Better Auth owns the browser
  session; `authenticate` reads it, and the client asks the backend who is
  signed in (on start, after signing out, on focus and across tabs). There are
  no JWTs, JWKS or token routes. Sign-up and sign-in only call Better Auth.
- Better Auth's generated tables are persisted through the backend's own client
  of its Jazz (`createJazzClient({ jazz })`, its `db`) and carry explicit deny-all client policies. Read hooks do not create
  accounts, profiles, rooms, or memberships: a profile is created on an explicit
  first-run step.
- **Creator-managed admission.** A room creator bootstraps their own membership
  and is the only identity that admits or removes others. A room link
  (`?join=<room id>`) does not grant anything: it lets a signed-in person _ask_ to
  join by writing a `joinRequests` row that only they and the room creator can
  read. The creator admits that request; there is no other way in. Every
  membership names the admitted account's own profile, and the policy requires
  either the creator's own account or a join request from the admitted account
  for that room, so knowing someone's account id is not enough to put them in
  a room. A guest cannot add themself. Members may leave on their own. Secure,
  revocable bearer invite capabilities belong to
  [#1954](https://github.com/garden-co/jazz/issues/1954).
- **Profile visibility follows relationships.** A profile is readable by its
  owner, by co-members, by anyone who can read a message it sent, and by a room
  creator reviewing its join request.
- A message must reference a profile owned by `session.user`. Profiles,
  memberships, and row provenance store that enrolled account UUID. The
  external issuer and subject remain account identity metadata, never
  membership values. Revocation rejects subsequent writes at the serving
  authority; it does not erase rows already retained locally.
- **Unread state.** The room list reads each room with its newest message
  (`messagesViaRoom`, newest first, limit 1), which also orders the list.
  Nobody writes to the room when they post, so no member can keep a room on
  top or hide new messages from others. Each reader keeps one `readMarkers` row
  per room holding the `$createdAt` of the newest message they have seen; it
  only moves forward. A room is unread when its newest message was sent by
  someone else after the marker, and only unread rooms pay for a count, capped
  at 100. `$createdAt` is the sender's clock, so a message sent from a clock
  far behind can land before the marker and not count as unread.
- **Read receipts.** The marker is the only read state: one "read up to" row
  per member and room, updated in place, never a history. The room's current
  members can read it: under your own messages, one check mark means sent and
  two mean another member's marker has reached it, and "Read by" lists the
  members whose marker reaches a message, by name, without times. This is a
  privacy change from a marker private to its reader: co-members see how far
  you have read, and the marker's `$updatedAt` shows roughly when you last had
  the room open. The app writes the marker only while the room is open and the
  page visible, at most every 5 seconds (plus once when you switch rooms or
  hide the page), so its cost does not grow with the room's traffic. Leaving a
  room, or being removed by its creator, deletes your marker in the same
  transaction: ex-members leave no read position behind and can read no one
  else's. That a marker only moves forward is the app's rule, not a policy's:
  a policy cannot yet compare a column with the written row's new value.
- **History.** A room opens on its newest 50 messages, each with its reactions.
  Older messages load 50 at a time before a cursor: the oldest shown
  `$createdAt`, skipping only the messages already shown at that same time, so
  the offset never grows with the history. Once older pages are loaded, the
  live window keeps everything from its oldest message on, so new messages
  cannot open a gap.
- **Attachments** stream into the message row with `db.insertStreaming`. The
  room timeline selects message metadata only. An image or audio attachment
  reads its bytes once it scrolls near the viewport, and any other file only
  when it is downloaded. The picker accepts images, audio, text
  and PDF up to 10 MB. That limit is client-side UX validation only, not a Jazz
  authorization, security, or storage limit: a `bytes?` column has no size
  constraint, so an actor otherwise allowed to insert a message can write a
  different-sized value directly.
- **Sketches.** A message can carry a canvas; every finished stroke is one row,
  so strokes from bandmates appear live and offline strokes sync later. Stroke
  inserts carry `roomId` and require current membership, so a removed member can
  no longer draw.
- Room creation, messages, reactions and strokes are ordinary local-first
  writes, so they appear before a reconnect.

## Setup

```sh
pnpm dev
```

`pnpm dev` needs no configuration. It serves http://127.0.0.1:3000, keeps
Jazz data in the git-ignored `.jazz/` directory, and generates a local
`BETTER_AUTH_SECRET` into the git-ignored `.env.development.local`. No secret is
checked in. If Better Auth reports that it cannot decrypt its private key after
the secret changed, delete `.jazz/`.

Configuration fails closed. Local defaults apply only to a non-production
process on a loopback origin; a production build or start must set every value
listed in `.env.example`, or it refuses to start (`src/lib/config.mjs`,
`tests/config.test.ts`).

By default the backend stores data in SQLite next to the app. To sync through
Jazz Cloud (deprecated) or your own sync server instead, set `JAZZ_SERVER_URL`,
and the app's admin secret in `JAZZ_ADMIN_SECRET`; the backend then uses `remote()`.
Browsers still talk only to `/jazz` and never see these values.

## Checks

```sh
pnpm typecheck
pnpm test:permissions
pnpm test:browser
pnpm build
```

The permission receipt covers the normal path (owner creates a room, bootstraps
membership, admits a guest, and the guest posts) and the important failures:
self-admission, selecting someone else's profile as sender, and posting after
removal, including a same-subject/different-issuer owner check. A second case
covers join requests (visible only to requester and creator, own profile only),
profile visibility, member-only admission denial, activity-only room updates,
private read markers, and sketch strokes before and after leaving. `test:browser`
deploys the real permissions to a test authority and drives the React UI through
profile setup, room creation, a guest opening the room link and asking to join,
the owner admitting the request, guest messaging, and removal. It also covers
the local create/send/react path and attachment-picker validation. The browser receipt
enrolls test accounts directly against a test authority; it does not exercise
Better Auth's HTTP session endpoints.

## Non-goals

This app intentionally does not restore the retired Todo app, a separate sync
server, app-local worker/WASM copies, or a compatibility path for pre-canonical
author identifiers. The room link is deliberately an "ask to join" link, not a
bearer capability; secure, revocable invite capabilities belong to
[#1954](https://github.com/garden-co/jazz/issues/1954).

## Known limits

- A creator cannot add someone they already share another room with unless
  that person asks to join. The policy for that would use
  `allowedTo.read(memberProfile)`, which on INSERT currently requires UPDATE
  authority on the profile rather than READ
  ([#1900](https://github.com/garden-co/jazz/issues/1900)).
