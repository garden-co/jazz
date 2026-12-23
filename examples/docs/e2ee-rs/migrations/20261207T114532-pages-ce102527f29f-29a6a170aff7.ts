import { schema as s, migration as m } from "jazz-tools";

export default m.defineMigration({
  createTables: {
    pages: true,
  },
  fromHash: "ce102527f29f",
  toHash: "29a6a170aff7",
  from: {
    projects: s.table(
      {
        name: s.string(),
      },
      {},
    ),
  },
  to: {
    pages: s.table(
      {
        projectId: s.uuid(),
        body: s.bytes().merge("markdown"),
      },
      {
        project: s.rel("projects", "projectId"),
      },
    ),
    projects: s.table(
      {
        name: s.string(),
      },
      {},
    ),
  },
});
