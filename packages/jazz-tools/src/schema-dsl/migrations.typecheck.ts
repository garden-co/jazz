// Which steps `m.defineMigration` takes for a column made required. Checked by
// the type checker alone.
import { migration as m } from "../migration-namespace.js";
import { schema as s } from "../schema-namespace.js";

const optional = { t: s.table({ rank: s.int().optional(), tag: s.enum("a", "b").optional() }, {}) };
const required = { t: s.table({ rank: s.int(), tag: s.enum("a", "b") }, {}) };

m.defineMigration({
  from: optional,
  to: required,
  migrate: { t: { rank: m.require({ default: 3 }), tag: m.require({ default: "a" }) } },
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

// @ts-expect-error no step makes a required column optional
m.defineMigration({
  from: required,
  to: optional,
  migrate: { t: { rank: m.require({ default: 3 }), tag: m.require({ default: "a" }) } },
});

// @ts-expect-error a null can't read as null
m.require({ default: null });

const before = { t: s.table({ rank: s.int().optional() }, {}) };
const after = { t: s.table({ place: s.int() }, {}) };

m.defineMigration({
  from: before,
  to: after,
  migrate: { t: { place: m.require({ from: "rank", default: 3 }) } },
});

m.defineMigration({
  from: before,
  to: after,
  // @ts-expect-error no such column to rename
  migrate: { t: { place: m.require({ from: "score", default: 3 }) } },
});

// @ts-expect-error the type changes too
m.defineMigration({
  from: before,
  to: { t: s.table({ rank: s.string() }, {}) },
  migrate: { t: { rank: m.require({ default: "3" }) } },
});
