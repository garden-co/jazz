import { schema as s } from "jazz-tools";

export const schema = s.defineSchema({
  todos: s.table({
    title: s.string(),
    done: s.boolean(),
  }),
});

const { definePermissions, session } = schema;

// Each user sees and changes only the to-dos they created.
const mine = { "$createdBy.account": session.user };

export const permissions = definePermissions({
  todos: {
    read: mine,
    insert: mine,
    update: mine,
    delete: mine,
  },
});
