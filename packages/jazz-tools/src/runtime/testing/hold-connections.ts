import { expect, vi } from "vitest";
import { WebSocketCarrier } from "../native-runtime/websocket.js";

export interface HeldConnections {
  /**
   * Keep back what `only` sends from here on, or, without it, every
   * connection that has sent something so far.
   */
  hold(only?: WebSocketCarrier): void;
  /** Send what was kept back, in order, and stop holding. */
  release(): void;
}

/**
 * Keeps back, in order until `release()`, what held connections send, as a
 * slow network would: a thin client's writes made after `hold()` are still
 * on their way to the server. A connection opened later (a local-first
 * client's, after the upgrade) is not held. Unlike `createTransportControl`,
 * it needs no proxy URL, so the thin and local-first clients of one session
 * can use the same server URL. `vi.restoreAllMocks()` ends it.
 */
export function holdConnections(): HeldConnections {
  type Write = (this: WebSocketCarrier, frames: readonly Uint8Array[]) => void;
  const prototype = WebSocketCarrier.prototype as unknown as { write: Write };
  const write = prototype.write;
  const open = new Set<WebSocketCarrier>();
  const held = new Map<WebSocketCarrier, (() => void)[]>();
  vi.spyOn(prototype, "write").mockImplementation(function (this: WebSocketCarrier, frames) {
    open.add(this);
    const queue = held.get(this);
    if (queue) queue.push(() => write.call(this, frames));
    else write.call(this, frames);
  });
  return {
    hold(only) {
      const carriers = only ? [only] : [...open];
      expect(carriers.length).toBeGreaterThan(0);
      for (const carrier of carriers) held.set(carrier, []);
    },
    release() {
      const queues = [...held.values()];
      held.clear();
      // A connection closed meanwhile fails its sends: the others still go.
      for (const queue of queues)
        for (const send of queue)
          try {
            send();
          } catch {}
    },
  };
}

/** The connection of a thin Db's runtime, for {@link HeldConnections.hold}. */
export function thinConnection(runtime: unknown): WebSocketCarrier {
  const carrier = (runtime as { carrier?: WebSocketCarrier }).carrier;
  if (!carrier) throw new Error("the thin runtime has no connection");
  return carrier;
}
