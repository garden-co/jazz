// A bare Node process for the event-loop test (store-wake-exit.test.ts): it
// holds no timer or socket of its own, so only the encryption runtime can
// keep it alive. It prints what it reached and exits on its own; Node exits
// with code 13 if the loop empties while it still awaits something.
//
// - `build`: awaits the runtime's build, answering the store's requests.
// - `idle`: serves the store, never builds: nothing is pending.
// - `built-idle`: builds, then keeps serving the store, idle.
// - `client <serverUrl> <appId>`: opens an encrypted device client on the
//   server, awaits its encryption and closes.
import { EncryptionRuntime } from "jazz-napi";
import { compiledBindings } from "../build.js";
import { memoryPrivateStore, servePrivateStore, type PrivateStore } from "../private-store.js";
import { testAccountId } from "../../runtime/testing/account-fixtures.js";
import { memoryTestAccountStore } from "../../testing/encrypted-app.js";
import { testApp } from "../../testing/test-app.js";
import { createJazzClient } from "../../backend/index.js";
import appFile from "../../../tests/fixtures/encrypted/jazz.app.json" with { type: "json" };
import permissions from "../../../tests/fixtures/encrypted/jazz.permissions.json" with { type: "json" };

const [mode, serverUrl, appId] = process.argv.slice(2);
// The loader's own handles (tsx's IPC connection, file reads) would hold
// the loop for a moment: wait until only stdio is left, so the runtime is.
const stdio = new Set(["PipeWrap", "TTYWrap", "FSEventWrap"]);
for (let waited = 0; process.getActiveResourcesInfo().some((kind) => !stdio.has(kind)); waited++) {
  if (waited === 500) throw new Error(`still busy: ${process.getActiveResourcesInfo()}`);
  await new Promise((resolve) => setTimeout(resolve, 10));
}
// From the app file: the generated bindings import the built package.
const app = testApp(appFile);

/**
 * A memory store that answers from `setImmediate`: last in the loop's turn,
 * just before Node checks whether anything still holds the loop, the way a
 * store's I/O can complete. Its answer is the script's last event: only the
 * runtime's wake can carry on from it.
 */
function store(): PrivateStore {
  const memory = memoryPrivateStore();
  return new Proxy(memory, {
    get(target, key, receiver) {
      const value = Reflect.get(target, key, receiver);
      if (typeof value !== "function") return value;
      return async (...args: unknown[]) => {
        const answer = await value.apply(target, args);
        return new Promise((resolve) => setImmediate(() => resolve(answer)));
      };
    },
  });
}

function runtime() {
  return EncryptionRuntime.fromBindings(
    compiledBindings(app),
    "store-wake-exit",
    "test",
    testAccountId("store-wake-exit"),
  );
}

if (mode === "build" || mode === "built-idle") {
  const built = runtime();
  const serving = servePrivateStore(built, store());
  await built.ready();
  if (mode === "build") serving.stop();
  console.log("built");
} else if (mode === "idle") {
  servePrivateStore(runtime(), store());
  console.log("serving");
} else if (mode === "client") {
  const session = await createJazzClient({
    serverUrl,
    appId,
    app,
    permissions,
    store: memoryTestAccountStore(),
    initial: "device",
    driver: { type: "memory" },
    encryption: { store: store() },
  });
  console.log("opened", await session.db.encryption.ready({ timeoutMs: 20_000 }));
  await session.close();
  console.log("closed");
} else {
  throw new Error(`unknown mode ${mode}`);
}
