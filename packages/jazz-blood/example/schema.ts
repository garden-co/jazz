import { schema as s } from "jazz-tools";

export const schema = s.defineSchema({
  todos: s.table({
    title: s.string(),
    done: s.boolean(),
  }),
});

export const permissions = schema.definePermissions({
  todos: {
    read: true,
    insert: true,
    update: true,
    delete: true,
  },
});
