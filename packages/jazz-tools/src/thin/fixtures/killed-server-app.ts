// The app the killed-server host serves, shared with the test that opens a
// thin client on it.
import { testApp } from "../../testing/test-app.js";

export const killedServerApp = testApp({
  tables: { notes: { columns: { text: "string" } } },
});
// Each user reads and writes their own notes.
export const killedServerPermissions = {
  format: 1,
  tables: {
    notes: {
      read: "$createdBy = session.user",
      insert: "true",
      update: "$createdBy = session.user",
      delete: "$createdBy = session.user",
    },
  },
};
