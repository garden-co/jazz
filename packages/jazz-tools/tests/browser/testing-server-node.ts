import type { VitestPluginContext } from "vitest/node";
import { storedBytes } from "../../src/testing/stored-bytes.js";
import { transportControlBrowserCommands } from "./transport-control-commands.js";
import {
  startLocalJazzServer,
  startTestJazz,
  type LocalJazzServerHandle,
  type TestJazz,
} from "../../src/testing/index.js";
import type { WasmSchema } from "../../src/drivers/types.js";
import { bindApp, type BoundApp } from "../../src/typed-app.js";
import { resolveSchemaSource } from "../../src/schema-source.js";
import type { TestPermissionsFile } from "../../src/testing/test-app.js";
import { loadBackendApp } from "../../src/dev/codegen-napi.js";
import { createJazzClient } from "../../src/backend/index.js";
import type { AppPermissionsFile } from "../../src/backend/create-jazz.js";
import type { LoadedDeployment } from "../../src/dev/catalogue.js";
import {
  createTransportControl,
  type TransportControl,
} from "../../src/runtime/testing/transport-control.js";

interface StartedJazzServer {
  server: LocalJazzServerHandle;
  /** The app's backend (createJazz) in front of the core, once a test deploys. */
  front?: TestJazz;
  /** The schema the app backend runs (from its latest `jazzAppFront`). */
  frontSchema?: WasmSchema;
  /** The `jazz.permissions.json` the app backend runs (from its latest `jazzAppFront`). */
  frontPermissions?: AppPermissionsFile;
  appId: string;
  serverUrl: string;
  adminSecret: string;
  /** Its store is on disk, in `server.dataDir`. */
  onDisk: boolean;
}

/** How a test's core starts; the first `jazzServerInfo` for an app id decides. */
export interface JazzServerStartOptions {
  /** Keep the core's store on disk (default: in memory), for {@link jazzServerStoreHolds}. */
  onDisk?: boolean;
}

const DEFAULT_JAZZ_SERVER_KEY = "__default__";
const jazzServerPromises = new Map<string, Promise<StartedJazzServer>>();
async function startJazzServer(
  appId?: string,
  options: JazzServerStartOptions = {},
): Promise<StartedJazzServer> {
  const adminSecret = "jazz-browser-test-admin";
  const backendSecret = "jazz-browser-test-backend";
  const server = await startLocalJazzServer({
    appId: appId ?? "00000000-0000-0000-0000-000000000001",
    // On disk only for a test that looks at what the core stores.
    inMemory: !options.onDisk,
    adminSecret,
    backendSecret,
  });
  return {
    server,
    appId: server.appId,
    serverUrl: server.url,
    adminSecret: server.adminSecret,
    onDisk: !!options.onDisk,
  };
}

async function getOrStartJazzServer(
  appId?: string,
  options?: JazzServerStartOptions,
): Promise<StartedJazzServer> {
  const key = appId ?? DEFAULT_JAZZ_SERVER_KEY;
  const existing = jazzServerPromises.get(key);

  if (!existing) {
    const startedServer = startJazzServer(appId, options).catch((error) => {
      jazzServerPromises.delete(key);
      throw error;
    });
    jazzServerPromises.set(key, startedServer);
    return startedServer;
  }

  return existing;
}

export async function jazzServerInfo(
  appId?: string,
  options?: JazzServerStartOptions,
): Promise<{
  appId: string;
  serverUrl: string;
  adminSecret: string;
}> {
  const started = await getOrStartJazzServer(appId, options);
  return {
    appId: started.appId,
    serverUrl: started.serverUrl,
    adminSecret: started.adminSecret,
  };
}

async function startedFor(url: string): Promise<[string, StartedJazzServer] | undefined> {
  for (const [key, runningServer] of jazzServerPromises) {
    const started = await runningServer.catch(() => undefined);
    if (started && (started.serverUrl === url || started.front?.url === url)) return [key, started];
  }
  return undefined;
}

/** The app backend (createJazz) a test started in front of a core, by its `/jazz` URL. */
export async function jazzAppFrontAt(frontUrl: string): Promise<TestJazz> {
  const front = (await startedFor(frontUrl))?.[1].front;
  if (!front) throw new Error(`No Jazz app backend is running at ${frontUrl}`);
  return front;
}

async function stopStarted(started: StartedJazzServer): Promise<void> {
  await started.front?.stop();
  await started.server.stop();
}

/**
 * Whether the files of the on-disk core at `serverUrl` (its own URL or its
 * app backend's) hold each of `needles`, as UTF-8 bytes: what the server
 * stores, read as an attacker with its disk would.
 */
export async function jazzServerStoreHolds(
  serverUrl: string,
  needles: string[],
): Promise<boolean[]> {
  const started = (await startedFor(serverUrl))?.[1];
  if (!started) throw new Error(`No Jazz test server is running at ${serverUrl}`);
  const dataDir = started.server.dataDir;
  if (!started.onDisk || !dataDir)
    throw new Error("This core keeps its store in memory: start it with onDisk");
  const stored = await storedBytes(dataDir);
  return needles.map((needle) => stored.includes(Buffer.from(needle, "utf8")));
}

/** Stop a core (named by its own URL or its app backend's) and its app backend. */
export async function stopJazzServerByUrl(serverUrl: string): Promise<void> {
  const found = await startedFor(serverUrl);
  if (!found) throw new Error(`No Jazz test server is running at ${serverUrl}`);
  jazzServerPromises.delete(found[0]);
  await stopStarted(found[1]);
}

/** The app whose bindings passed `bound` to `bindApp`, bound again here in Node. */
function rebind(bound: BoundApp): WasmSchema {
  return resolveSchemaSource(bindApp(bound as never));
}

/**
 * What `deploy` publishes for the app whose bindings passed `bound` to
 * `bindApp` and `permissions` (its `jazz.permissions.json`), as Jazz's Rust
 * loader builds it. The browser can't load jazz-napi, so it publishes this
 * with `publishLoadedDeployment`.
 */
export async function jazzTestDeployment(
  bound: BoundApp,
  permissions: TestPermissionsFile,
): Promise<LoadedDeployment> {
  const { deployment, warnings } = await loadBackendApp(
    bound,
    JSON.stringify({ format: 1, ...permissions }),
  );
  return { deployment, warnings };
}

/**
 * Run the app's backend for what a test just deployed to the core at
 * `coreUrl`: createJazz with that app and its `jazz.permissions.json`, as
 * the app's deployment does. A later call (a redeploy) restarts it on the
 * same origin. Returns the backend's `/jazz` URL, which browser clients sync
 * through.
 */
export async function jazzAppFront(
  coreUrl: string,
  app: {
    /** What the app's bindings passed to `bindApp`: schema, history and migrations. */
    bound: BoundApp;
    permissions: TestPermissionsFile;
    pageOrigin: string;
  },
): Promise<string> {
  const schema = rebind(app.bound);
  const found = await startedFor(coreUrl);
  if (!found) throw new Error(`No Jazz test server is running at ${coreUrl}`);
  const started = found[1];
  const port = started.front ? Number(new URL(started.front.url).port) : undefined;
  await started.front?.stop();
  const permissions = { format: 1, ...app.permissions };
  started.front = await startTestJazz({
    app: schema,
    permissions,
    core: started.server,
    port,
    // The test page is served from the browser runner's own origin.
    jazz: { allowedOrigins: [app.pageOrigin] },
  });
  started.frontSchema = schema;
  started.frontPermissions = permissions;
  return started.front.url;
}

/**
 * Insert `row` into `table` with the app backend's own authority, as the
 * app's server code does (e.g. a bootstrap route writing what no client may),
 * and return the row once the core has it.
 */
export async function jazzAppBackendInsert(
  frontUrl: string,
  table: string,
  row: Record<string, unknown>,
): Promise<Record<string, unknown>> {
  const started = (await startedFor(frontUrl))?.[1];
  if (
    !started?.front ||
    started.front.url !== frontUrl ||
    !started.frontSchema ||
    !started.frontPermissions
  )
    throw new Error(`No Jazz app backend is running at ${frontUrl}`);
  const proxy = {
    _table: table,
    _schema: started.frontSchema,
    _rowType: {} as Record<string, unknown>,
    _initType: {} as Record<string, unknown>,
  };
  // A client of the app's Jazz for this one write, as a server route opens one.
  const client = await createJazzClient({
    app: started.frontSchema,
    permissions: started.frontPermissions,
    jazz: started.front.jazz,
    driver: { type: "memory" },
  });
  try {
    return await client.db.insert(proxy, row).wait({ tier: "global" });
  } finally {
    await client.close();
  }
}

/** Sign `userId` in to the app backend at `frontUrl`: their own origin's `/jazz` URL. */
export async function jazzAppUser(
  frontUrl: string,
  userId: string,
  claims?: Record<string, unknown>,
): Promise<string> {
  const front = (await startedFor(frontUrl))?.[1].front;
  if (!front || front.url !== frontUrl)
    throw new Error(`No Jazz app backend is running at ${frontUrl}`);
  return (await front.as(userId, claims)).serverUrl;
}

/** Sign the user at `userUrl` (from `jazzAppUser`) out of the app backend at `frontUrl`. */
export async function jazzAppSignOut(frontUrl: string, userUrl: string): Promise<void> {
  const front = (await startedFor(frontUrl))?.[1].front;
  if (!front || front.url !== frontUrl)
    throw new Error(`No Jazz app backend is running at ${frontUrl}`);
  if (!front.signOut(userUrl)) throw new Error(`${userUrl} is not a user origin of ${frontUrl}`);
}

/** A new origin of the app backend at `frontUrl` where no one is signed in yet. */
export async function jazzAppVisitor(frontUrl: string): Promise<string> {
  const front = (await startedFor(frontUrl))?.[1].front;
  if (!front || front.url !== frontUrl)
    throw new Error(`No Jazz app backend is running at ${frontUrl}`);
  return front.visitor();
}

/** Sign `userId` up on `originUrl` (from `jazzAppVisitor`), as the app's own sign-up does. */
export async function jazzAppSignUp(
  frontUrl: string,
  originUrl: string,
  userId: string,
): Promise<void> {
  const front = (await startedFor(frontUrl))?.[1].front;
  if (!front || front.url !== frontUrl)
    throw new Error(`No Jazz app backend is running at ${frontUrl}`);
  if (!front.signUp(originUrl, userId))
    throw new Error(`${originUrl} is not an origin of ${frontUrl}`);
}

/**
 * Send an HTTP request to a test app backend from Node. A page's origin is not
 * the backend's (its user origins are other ports), and a backend answers no
 * CORS: an app serves its backend on its own origin. Loopback only.
 */
export async function jazzAppRequest(
  url: string,
  init: { method: string; headers: [string, string][]; body: string | null },
): Promise<{ status: number; headers: [string, string][]; body: string }> {
  if (new URL(url).hostname !== "127.0.0.1")
    throw new Error(`jazzAppRequest only reaches loopback test backends, not ${url}`);
  const response = await fetch(url, {
    method: init.method,
    headers: init.headers,
    body: init.body,
    redirect: "error",
  });
  return { status: response.status, headers: [...response.headers], body: await response.text() };
}

// Register teardown from the config module that owns the browser commands.
// A separately loaded globalSetup module gets its own, empty server registry.
export const jazzBrowserServerLifecycle = {
  name: "jazz-browser-server-lifecycle",
  configureVitest({ vitest, project }: VitestPluginContext) {
    project.onTestsRerun(stopJazzServer);
    vitest.onClose(stopJazzServer);
  },
};

export async function stopJazzServer(): Promise<void> {
  for (const url of transportControls.keys()) await stopJazzServerTransportControl(url);
  const runningServers = [...jazzServerPromises.values()];
  jazzServerPromises.clear();

  if (runningServers.length === 0) {
    return;
  }

  for (const runningServer of runningServers) {
    try {
      await stopStarted(await runningServer);
    } catch {
      // Swallow all errors: either startup never produced a server (nothing to stop),
      // or stop() itself failed (nothing recoverable during teardown).
    }
  }
}

const transportControls = new Map<string, TransportControl>();

function transportControl(url: string): TransportControl {
  const control = transportControls.get(url);
  if (!control) throw new Error(`No transport control is running at ${url}`);
  return control;
}

/**
 * A transport control in front of `serverUrl`. In front of a user's origin of
 * an app backend (from `jazzAppUser`), it carries that user's sign-in, as the
 * browser behind it would.
 */
export async function createJazzServerTransportControl(serverUrl: string): Promise<string> {
  const control = await createTransportControl(serverUrl);
  transportControls.set(control.url, control);
  for (const runningServer of jazzServerPromises.values()) {
    const front = (await runningServer.catch(() => undefined))?.front;
    if (front?.proxyOrigin(serverUrl, new URL(control.url).host)) break;
  }
  return control.url;
}

export function blockJazzServerTransport(url: string, direction: "both" | "inbound"): void {
  const control = transportControl(url);
  if (direction === "inbound") control.blockInbound();
  else control.block();
}

export function unblockJazzServerTransport(url: string): void {
  transportControl(url).unblock();
}

export function downJazzServerTransport(url: string): void {
  transportControl(url).down();
}

/** Bring the transport back up in front of `serverUrl` (a restarted front). */
export async function upJazzServerTransport(url: string, serverUrl?: string): Promise<void> {
  if (serverUrl) {
    for (const runningServer of jazzServerPromises.values()) {
      const front = (await runningServer.catch(() => undefined))?.front;
      if (front?.proxyOrigin(serverUrl, new URL(url).host)) break;
    }
  }
  transportControl(url).up(serverUrl);
}

export async function stopJazzServerTransportControl(url: string): Promise<void> {
  const control = transportControl(url);
  transportControls.delete(url);
  await control.stop();
}

/**
 * Every transport-control command the browser harness needs, for a browser
 * test project's `test.browser.commands`: spread it there instead of listing
 * the commands one by one (see transport-control-commands.ts).
 */
export function jazzServerTransportControlCommands() {
  return transportControlBrowserCommands({
    jazzServerTransportControlCreate: createJazzServerTransportControl,
    jazzServerTransportControlBlock: async (url, direction) =>
      blockJazzServerTransport(url, direction),
    jazzServerTransportControlUnblock: async (url) => unblockJazzServerTransport(url),
    jazzServerTransportControlDown: async (url) => downJazzServerTransport(url),
    jazzServerTransportControlUp: upJazzServerTransport,
    jazzServerTransportControlStop: stopJazzServerTransportControl,
  });
}
