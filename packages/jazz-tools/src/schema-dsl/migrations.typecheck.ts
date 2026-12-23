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

const project = "00000000-0000-4000-8000-000000000001";
const unfiled = {
  projects: s.table({ name: s.string() }, {}),
  t: s.table({ projectId: s.uuid().optional() }, { project: s.rel("projects", "projectId") }),
};
const filed = {
  projects: s.table({ name: s.string() }, {}),
  t: s.table({ projectId: s.uuid() }, { project: s.rel("projects", "projectId") }),
};

// A reference's null points to a default row.
m.defineMigration({
  from: unfiled,
  to: filed,
  migrate: { t: { projectId: m.require({ default: project }) } },
});

// @ts-expect-error a reference needs the step too
m.defineMigration({ from: unfiled, to: filed, migrate: {} });

const before = { t: s.table({ rank: s.int().optional() }, {}) };

// @ts-expect-error renaming it too takes another migration
m.defineMigration({
  from: before,
  to: { t: s.table({ place: s.int() }, {}) },
  migrate: { t: { place: m.renameFrom("rank") } },
});

// @ts-expect-error the type changes too
m.defineMigration({
  from: before,
  to: { t: s.table({ rank: s.string() }, {}) },
  migrate: { t: { rank: m.require({ default: "3" }) } },
});
