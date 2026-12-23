// A Jazz server in its own process, for the thin client's test of a server
// that dies: it prints `<url> <appId>` once it serves, then runs until the
// test kills it.
import { startTestJazz } from "../../testing/test-jazz.js";
import { killedServerApp, killedServerPermissions } from "./killed-server-app.js";

const server = await startTestJazz({
  app: killedServerApp,
  permissions: killedServerPermissions,
  coreOptions: { inMemory: true },
});
console.log(`${server.url} ${server.appId}`);
// Nothing else holds the loop once the server is up.
setInterval(() => undefined, 1 << 30);
