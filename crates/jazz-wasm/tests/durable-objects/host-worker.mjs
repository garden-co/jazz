// The packaged Jazz core Durable Object (`jazz-wasm/durable-object`, as
// `run.sh` copies it into `do/` with a test build), for
// `host.test.mjs`: the Worker a deployment writes.
import { createJazzCore, routeJazzRequest } from "./do/index.js";

/**
 * Test-only: a hibernated socket is restored from what it saved, before the
 * object that wakes knows of anything else. `/test/saved` answers what the
 * open sockets saved, and `/test/restore` restores one from such bytes.
 */
export class JazzCore extends createJazzCore({ blobs: "sqlite" }) {
  async fetch(request) {
    const { pathname } = new URL(request.url);
    if (pathname === "/test/saved") {
      return Response.json(
        this.ctx.getWebSockets().map((ws) => Array.from(ws.deserializeAttachment() ?? [])),
      );
    }
    if (pathname === "/test/restore") {
      const saved = new Uint8Array(await request.arrayBuffer());
      try {
        this.open().restoreSocket(saved);
        return new Response("restored");
      } catch (error) {
        return new Response(String(error?.message ?? error));
      }
    }
    return super.fetch(request);
  }
}

export default { fetch: routeJazzRequest };
