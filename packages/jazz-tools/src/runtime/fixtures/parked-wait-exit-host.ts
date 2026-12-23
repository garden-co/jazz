// A bare Node process for parked-wait-exit.test.ts (jazz#6598): it leaves a
// global write wait parked (no server will ever accept the write), shuts
// down, and exits on its own. The native binding's queue of pending
// promises is initialized first, by an encryption runtime's build, so
// Rust destroys it after the database's own thread-locals at thread exit.
// A closed database still held by a wait in that queue was dropped then,
// touching a destroyed thread-local: the process aborted (exit 134)
// after printing "shutdown done".
import { EncryptionRuntime, compileApp } from "jazz-napi";
import { createPolicyTestApp, testApp } from "../../testing/index.js";

const tables = { items: { columns: { title: "string" } } } as const;
const compiled = JSON.parse(compileApp(JSON.stringify({ format: 1, tables })));
EncryptionRuntime.fromBindings(
  JSON.stringify({ schema: compiled.schema, relations: compiled.relations }),
  "app1",
  "test",
  "11111111-1111-4111-8111-111111111111",
)
  .ready()
  .catch(() => {});

const app = testApp({ tables });
const expectStub = () => ({
  toThrow() {},
  not: { toThrow() {} },
  rejects: { async toThrow() {} },
});
const policies = await createPolicyTestApp(
  app,
  { tables: { items: { read: "true", insert: "true" } } },
  expectStub as never,
);
const user = policies.as({
  account_id: "11111111-1111-4111-8111-111111111111",
  issuer: "urn:test",
  user_id: "u1",
  claims: {},
  authMode: "device-account",
});
user
  .insert(app.items, { title: "x" })
  .wait({ tier: "global" })
  .catch(() => {});
await policies.shutdown();
console.log("shutdown done");
