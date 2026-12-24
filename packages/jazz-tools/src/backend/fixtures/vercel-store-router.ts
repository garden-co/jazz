// Vercel's router in front of a core, and function instances behind it, for
// the tests of a core that is slow to open or that the router can't reach.
import {
  connect as connectTcp,
  createServer as createNetServer,
  type AddressInfo,
  type Server,
} from "node:net";
import { createJazz, type Jazz } from "../index.js";
import { vercel } from "../../vercel/index.js";
import { app, cleanups, fakeVercel, legacyNamespace, permissions } from "./vercel-store.js";

/**
 * Vercel's router in front of a core: while `target()` names no port the
 * core listens on, it answers as Vercel's does for a Sandbox whose port
 * nothing listens on (or for the session it can't route, `refuse()`), and
 * otherwise passes the connection through.
 */
export async function startRouter(
  target: () => number | undefined,
  refuse: () => boolean = () => false,
  /**
   * Hold the core's bytes back from the third chunk of each connection on
   * (the 101 and the core's first frame pass), as a core whose store is slow
   * to open a session holds back its hello.
   */
  holdBack?: { ms: number; passed: { chunks: number } },
) {
  const router: Server = createNetServer((client) => {
    client.on("error", () => {});
    client.once("data", (head) => {
      const port = target();
      if (port === undefined || refuse()) {
        client.end(
          "HTTP/1.1 502 Bad Gateway\r\nx-vercel-error: SANDBOX_NOT_LISTENING\r\n" +
            "content-length: 21\r\nconnection: close\r\n\r\nSANDBOX_NOT_LISTENING",
        );
        return;
      }
      const upstream = connectTcp(port, "127.0.0.1", () => {
        upstream.write(head);
        client.pipe(upstream);
        if (!holdBack) {
          upstream.pipe(client);
        } else {
          let chunks = 0;
          upstream.on("data", (chunk) => {
            chunks += 1;
            holdBack.passed.chunks = Math.max(holdBack.passed.chunks, chunks);
            if (chunks <= 2) client.write(chunk);
            else setTimeout(() => client.write(chunk), holdBack.ms);
          });
        }
      });
      const end = () => {
        client.destroy();
        upstream.destroy();
      };
      client.on("close", end);
      upstream.on("error", end).on("close", end);
    });
  });
  await new Promise<void>((resolve) => router.listen(0, "127.0.0.1", resolve));
  cleanups.push(() => new Promise((resolve) => router.close(resolve)));
  return `http://127.0.0.1:${(router.address() as AddressInfo).port}`;
}

export const instance = (fake: ReturnType<typeof fakeVercel>, credential: () => string) =>
  createJazz({
    app,
    permissions,
    store: vercel({
      blobs: "sqlite",
      namespace: legacyNamespace,
      region: "iad1",
      sdk: fake.sdk,
      backendCredential: credential,
    }),
  }).ready();

/** Each instance's own database: a client of its Jazz, closed before it. */
export async function clientsOf(instances: readonly Jazz[]) {
  const clients = await Promise.all(instances.map((jazz) => jazz.createClient()));
  for (const client of clients) cleanups.push(() => client.close({ timeoutMs: 0 }));
  return clients;
}
