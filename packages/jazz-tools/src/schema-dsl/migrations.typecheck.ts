// Which steps `m.defineMigration` takes for a column whose optionality
// changes. Checked by the type checker alone.
import { migration as m } from "../migration-namespace.js";
import { schema as s } from "../schema-namespace.js";

const optional = { t: s.table({ rank: s.int().optional(), tag: s.enum("a", "b").optional() }, {}) };
const required = { t: s.table({ rank: s.int(), tag: s.enum("a", "b") }, {}) };

m.defineMigration({
  from: optional,
  to: required,
  migrate: { t: { rank: m.require({ default: 3 }), tag: m.require({ default: "a" }) } },
});
m.defineMigration({
  from: required,
  to: optional,
  migrate: {
    t: { rank: m.optional({ backwardsDefault: 3 }), tag: m.optional({ backwardsDefault: "a" }) },
  },
});

// @ts-expect-error both columns need a step
m.defineMigration({
  from: optional,
  to: required,
  migrate: { t: { rank: m.require({ default: 3 }) } },
});

m.defineMigration({
  from: optional,
  to: required,
  // @ts-expect-error a default is a value of the column
  migrate: { t: { rank: m.require({ default: "three" }), tag: m.require({ default: "a" }) } },
});

m.defineMigration({
  from: optional,
  to: required,
  // @ts-expect-error a variant the enum doesn't have
  migrate: { t: { rank: m.require({ default: 3 }), tag: m.require({ default: "c" }) } },
});

m.defineMigration({
  from: optional,
  to: required,
  migrate: {
    t: {
      // @ts-expect-error the wrong direction
      rank: m.optional({ backwardsDefault: 3 }),
      tag: m.require({ default: "a" }),
    },
  },
});

// @ts-expect-error a null can't read as null
m.require({ default: null });

const before = {
  t: s.table({ rank: s.int().optional(), at: s.timestamp(), tags: s.array(s.string()) }, {}),
};
const after = {
  t: s.table(
    { place: s.int(), at: s.timestamp().optional(), tags: s.array(s.string()).optional() },
    {},
  ),
};

m.defineMigration({
  from: before,
  to: after,
  migrate: {
    t: {
      place: m.require({ from: "rank", default: 3 }),
      at: m.optional({ backwardsDefault: new Date(0) }),
      tags: m.optional({ backwardsDefault: ["none"] }),
    },
  },
});

m.defineMigration({
  from: before,
  to: after,
  migrate: {
    t: {
      // @ts-expect-error no such column to rename
      place: m.require({ from: "score", default: 3 }),
      at: m.optional({ backwardsDefault: new Date(0) }),
      tags: m.optional({ backwardsDefault: [] }),
    },
  },
});

const typed = {
  from: { t: s.table({ rank: s.int() }, {}) },
  to: { t: s.table({ rank: s.string().optional() }, {}) },
};
// @ts-expect-error the type changes too
m.defineMigration({ ...typed, migrate: { t: { rank: m.optional({ backwardsDefault: 3 }) } } });
