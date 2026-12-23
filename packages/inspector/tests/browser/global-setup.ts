import { randomUUID } from "node:crypto";
import { fetchSchemaHashes } from "jazz-tools";
import { startTestJazz, type LocalJazzServerHandle, type TestJazz } from "jazz-tools/testing";
import runServer from "../../scripts/dev-sync-server.js";
import { createServer } from "vite";
import { fileURLToPath } from "node:url";
import { createServer as createHttpServer } from "node:http";
import { app, encrypted, permissions, standalonePermissions } from "./schema.js";

export default async function globalSetup(): Promise<() => Promise<void>> {
  // #2641: let each listener own an OS-assigned port for its entire lifetime.
  // Concurrent worktrees must neither collide nor reuse another checkout.
  const servers: LocalJazzServerHandle[] = [];
  const httpServer = createHttpServer();
  let backend: TestJazz | undefined;
  let encryptedBackend: TestJazz | undefined;
  let webServer: Awaited<ReturnType<typeof createServer>> | undefined;
  const cleanup = async () => {
    await backend?.stop();
    await encryptedBackend?.stop();
    await Promise.all([
      webServer?.close(),
      ...servers.map((server) => server.stop()),
      new Promise<void>((resolve, reject) => {
        if (!httpServer.listening) return resolve();
        httpServer.close((error) => (error ? reject(error) : resolve()));
        httpServer.closeAllConnections();
      }),
    ]);
  };
  try {
    const { serverHandle: overlay } = await runServer({ port: 0 });
    servers.push(overlay);
    // Standalone Inspector retrieves protected rows directly from Core, while
    // the embedded host keeps its public-read application.
    const { serverHandle: core } = await runServer({
      port: 0,
      serverPermissions: standalonePermissions,
    });
    servers.push(core);
    webServer = await createServer({
      root: fileURLToPath(new URL("../..", import.meta.url)),
      // Vite treats port 0 as its default port; Node owns the actual listener.
      server: { middlewareMode: true, hmr: { server: httpServer } },
    });
    httpServer.on("request", webServer.middlewares);
    await new Promise<void>((resolve, reject) => {
      httpServer.once("error", reject);
      httpServer.listen(0, "127.0.0.1", () => {
        httpServer.off("error", reject);
        resolve();
      });
    });
    const address = httpServer.address();
    if (!address || typeof address === "string") {
      throw new Error("Inspector browser web server did not bind a TCP listener");
    }
    process.env.JAZZ_INSPECTOR_TEST_WEB_URL = `http://127.0.0.1:${address.port}`;
    // A core admits only its app's backend: the embedded host syncs through
    // the app's createJazz, which keeps its data on the overlay core.
    backend = await startTestJazz({
      core: overlay,
      app,
      permissions,
      jazz: { allowedOrigins: [process.env.JAZZ_INSPECTOR_TEST_WEB_URL] },
    });
    process.env.JAZZ_INSPECTOR_TEST_SERVER_URL = backend.url;
    // An app with encrypted columns, on a core of its own.
    encryptedBackend = await startTestJazz({
      ...encrypted,
      // Encryption takes only a well-formed UUID, unlike the default test id.
      coreOptions: { inMemory: true, appId: randomUUID() },
      jazz: {
        allowedOrigins: [process.env.JAZZ_INSPECTOR_TEST_WEB_URL],
        inspect: () => ({ by: "test" }),
        inspector: { audit: () => {} },
      },
    });
    process.env.JAZZ_INSPECTOR_TEST_ENCRYPTED_SERVER_URL = encryptedBackend.url;
    process.env.JAZZ_INSPECTOR_TEST_STANDALONE_SERVER_URL = core.url;
    console.log("Inspector browser endpoints", {
      web: process.env.JAZZ_INSPECTOR_TEST_WEB_URL,
      sync: backend.url,
      standalone: core.url,
    });

    const { hashes } = await fetchSchemaHashes(core.url, {
      appId: core.appId,
      adminSecret: core.adminSecret,
    });

    const publishedSchemaHash = hashes.at(-1);
    if (!publishedSchemaHash) {
      throw new Error("No schema hashes were published during inspector browser global setup.");
    }

    process.env.PUBLISHED_SCHEMA_HASH = publishedSchemaHash;

    return cleanup;
  } catch (error) {
    await cleanup().catch((cleanupError) => {
      console.error("Inspector browser cleanup after setup failure failed", cleanupError);
    });
    throw error;
  }
}
