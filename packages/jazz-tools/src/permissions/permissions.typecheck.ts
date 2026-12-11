// Type tests for the permissions DSL: each `@ts-expect-error` must fire.
import { schema as s } from "../index.js";

const schema = s.defineSchema({
  chats: s.table(
    { name: s.string().optional(), isPublic: s.boolean(), ownerId: s.uuid(), size: s.int() },
    { members: s.reverse("members", "chat") },
  ),
  members: s.table(
    { chatId: s.uuid(), userId: s.uuid(), role: s.enum("admin", "member") },
    { chat: s.rel("chats", "chatId") },
  ),
});
const { definePermissions, exists, allowedTo, session, anyOf, allOf, not, ne, gt, eq, isIn } =
  schema;
const isMember = (chatId: s.Uuid) => exists.members({ chatId, userId: session.user });

// Fine: every form the design names.
definePermissions({
  chats: {
    read: (chat) => anyOf({ isPublic: true }, isMember(chat.id), { name: null }),
    insert: { ownerId: session.user, size: gt(0) },
    updateIf: (chat) => isMember(chat.id),
    updateTo: (chat, old) =>
      allOf(isMember(chat.id), { isPublic: old.isPublic, size: gt(old.size) }),
    delete: (chat) => not(chat.members.where({ role: "admin" })),
  },
  members: {
    read: (m) => anyOf({ userId: session.user }, allowedTo.read(m.chat, { maxDepth: 2 })),
    insert: (m) =>
      allOf(
        m.chat.where({ ownerId: session.user }),
        { role: ["admin", "member"] },
        eq(session.claims.role, "admin"),
      ),
    update: { userId: session.user, role: ne("admin") },
    delete: (m) =>
      allOf(
        exists.chats({ id: m.chatId }, anyOf({ isPublic: true }, { size: 1 })).hop("members", {
          userId: session.user,
        }),
        { chatId: isIn(session.claims.chats) },
        allowedTo.delete(m.chatId),
        allowedTo.delete(schema.tables.members.chatId),
      ),
  },
});

// Unknown column, in a rule's condition object.
// @ts-expect-error unknown column
definePermissions({ chats: { read: { nmae: "x" } }, members: {} });

// Unknown column, inside anyOf at a rule's top.
definePermissions({
  // @ts-expect-error unknown column
  chats: { read: () => anyOf({ isPublic: true }, { nmae: "x" }) },
  members: {},
});

// Unknown column, in exists.
// @ts-expect-error unknown column
exists.members({ chatID: "x" });

// Wrong value type.
// @ts-expect-error wrong value type
definePermissions({ chats: { read: { isPublic: "yes" } }, members: {} });
// @ts-expect-error wrong value type: an int column compared with a uuid
exists.chats({ size: session.user });
// @ts-expect-error wrong value type: not an enum case
exists.members({ role: "owner" });
// @ts-expect-error null for a column that isn't optional
exists.members({ userId: null });

// `session.authMode` compares only with its values: device accounts were
// "local-first" before the rename, and comparing with that is refused.
eq(session.authMode, "device-account");
ne(session.authMode, "anonymous");
isIn(session.authMode, ["external", "device-account"]);
// @ts-expect-error "local-first" was renamed to "device-account"
eq(session.authMode, "local-first");
// @ts-expect-error "local-first" was renamed to "device-account"
ne(session.authMode, "local-first");
// @ts-expect-error "local-first" was renamed to "device-account"
isIn(session.authMode, ["external", "local-first"]);
// Claims compare with any text.
eq(session.claims.mode, "local-first");

// `update` together with `updateIf`.
definePermissions({
  // @ts-expect-error update with updateIf
  chats: { update: true, updateIf: true, updateTo: true },
  members: {},
});

// `updateIf` without `updateTo`.
// @ts-expect-error updateIf without updateTo
definePermissions({ chats: { updateIf: true }, members: {} });

// A missing table.
// @ts-expect-error missing table members
definePermissions({ chats: {} });

// An unknown table.
// @ts-expect-error unknown table
definePermissions({ chats: {}, members: {}, nope: {} });

// An unknown relation.
// @ts-expect-error unknown relation
definePermissions({ chats: { read: (chat) => chat.memebrs.where({}) }, members: {} });
// @ts-expect-error unknown relation in a hop
exists.members({}).hop("chats");

// An unknown rule key.
// @ts-expect-error unknown rule key
definePermissions({ chats: { select: true }, members: {} });

// `old` outside updateTo's direct comparisons.
definePermissions({
  // @ts-expect-error old values aren't values for exists
  chats: { updateIf: true, updateTo: (c, old) => exists.chats({ size: old.size }) },
  members: {},
});

// `allowedTo` at a rule's top, alone or combined: fine.
definePermissions({
  chats: {},
  members: {
    read: (m) => allowedTo.read(m.chat),
    update: (m) => allOf({ userId: session.user }, allowedTo.update(m.chatId)),
    delete: (m) =>
      anyOf({ userId: session.user }, allOf(allowedTo.delete(m.chat), { role: "admin" })),
  },
});

// `allowedTo` inside an `exists`: not supported yet.
const m0 = schema.tables.members;
// @ts-expect-error allowedTo in exists' conditions
exists.members((m) => allowedTo.read(m.chat));
// @ts-expect-error allowedTo in exists' conditions
exists.members(allowedTo.read(schema.tables.members.chatId));
// @ts-expect-error allowedTo combined, in exists' conditions
exists.members((m) => anyOf({ userId: session.user }, allowedTo.read(m.chat)));
// @ts-expect-error allowedTo combined, in exists' conditions (through a variable)
exists.members(anyOf({ userId: session.user }, allowedTo.read(m0.chatId)));
// @ts-expect-error allowedTo in a hop's conditions
exists.members({}).hop("chat", allowedTo.read(schema.tables.members.chatId));
definePermissions({
  // @ts-expect-error allowedTo in a relation's `.where`
  chats: { read: (chat) => chat.members.where(allowedTo.read(schema.tables.members.chatId)) },
  members: {},
});
// @ts-expect-error allowedTo in a relation predicate
schema.from.members("m").where(allowedTo.read(schema.tables.members.chatId));
const inheritsOrMine = anyOf({ "m.userId": session.user }, allowedTo.read(m0.chatId));
// @ts-expect-error allowedTo combined, in a relation predicate
schema.from.members("m").where(inheritsOrMine);
// Other policies still go inside: fine.
exists.members((m) => anyOf({ userId: session.user }, exists.chats({ id: m.chatId })));
schema.from.members("m").where(anyOf({ "m.userId": session.user }, { "m.role": "admin" }));

// `not allowedTo…`: not supported yet, at any depth.
// @ts-expect-error not of allowedTo
not(allowedTo.read(m0.chatId));
// @ts-expect-error not of allowedTo inside anyOf
not(anyOf({ isPublic: true }, allowedTo.read(m0.chatId)));
// @ts-expect-error not of not of allowedTo
not(not(allowedTo.read(m0.chatId)));
definePermissions({
  chats: {},
  members: {
    // @ts-expect-error not of allowedTo in an update rule, beside other policies
    update: (m) => anyOf({ userId: session.user }, not(allowedTo.update(m.chat))),
  },
});
// `not` of anything else: fine, and its result goes inside an exists.
exists.members((m) => not(anyOf({ userId: session.user }, exists.chats({ id: m.chatId }))));

// An `any`-typed item (an untyped helper's value) doesn't count as allowedTo.
declare const untyped: any;
exists.members(anyOf({ userId: session.user }, untyped));
exists.members(allOf(untyped));
exists.members(not(untyped));
not(untyped);

// ---------------------------------------------------------------------------
// readHistory (SPEC 7.6)
// ---------------------------------------------------------------------------

const { hasCurrentAccess, hasHistoricalAccess } = schema;
const isAdmin = { role: "admin" } as const;

// Fine: every form the design names.
definePermissions({ chats: { readHistory: true }, members: { readHistory: false } });
definePermissions({
  chats: { readHistory: hasCurrentAccess() },
  members: { readHistory: allOf(hasCurrentAccess(), hasHistoricalAccess()) },
});
definePermissions({
  chats: { readHistory: { isPublic: true } },
  members: { readHistory: { now: isAdmin } },
});
definePermissions({
  chats: { readHistory: (chat) => ({ now: isMember(chat.id), past: isMember(chat.id) }) },
  members: { readHistory: anyOf(hasCurrentAccess(), { now: isAdmin, past: isAdmin }) },
});

// The helpers only belong in readHistory.
// @ts-expect-error hasCurrentAccess() in read
definePermissions({ chats: { read: hasCurrentAccess() }, members: {} });
definePermissions({
  chats: {},
  // @ts-expect-error hasHistoricalAccess() inside anyOf in delete
  members: { delete: anyOf({ userId: session.user }, hasHistoricalAccess()) },
});
// @ts-expect-error hasCurrentAccess() returned by a function-form read
definePermissions({ chats: { read: () => hasCurrentAccess() }, members: {} });
definePermissions({
  chats: {},
  // @ts-expect-error hasHistoricalAccess() inside allOf, returned by a function-form update
  members: { update: (m) => allOf({ userId: m.userId }, hasHistoricalAccess()) },
});
// @ts-expect-error a history helper inside exists
exists.members(hasCurrentAccess());

// Not under `not`.
// @ts-expect-error not of hasCurrentAccess()
not(hasCurrentAccess());
// @ts-expect-error not of a helper inside allOf
not(allOf({ isPublic: true }, hasHistoricalAccess()));

// Not inside `past`.
// @ts-expect-error hasCurrentAccess() inside past
definePermissions({ chats: { readHistory: { now: true, past: hasCurrentAccess() } }, members: {} });

// Conditions inside now and past are checked against the table.
// @ts-expect-error unknown column in now
definePermissions({ chats: { readHistory: { now: { nmae: "x" } } }, members: {} });
definePermissions({
  chats: {},
  // @ts-expect-error unknown column in past, inside anyOf
  members: { readHistory: anyOf(hasCurrentAccess(), { now: isAdmin, past: { rol: "admin" } }) },
});

// There is no allowedTo.readHistory.
// @ts-expect-error allowedTo has no readHistory
allowedTo.readHistory(m0.chatId);
