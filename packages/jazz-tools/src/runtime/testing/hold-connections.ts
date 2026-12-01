import { expect, vi } from "vitest";
import { WebSocketCarrier } from "../native-runtime/websocket.js";

export interface HeldConnections {
  /** Keep back what the connections open now send from here on. */
  hold(): void;
  /** Send what was kept back, in order, and stop holding. */
  release(): void;
}

/**
 * Keeps back, in order until `release()`, what the connections open when
 * `hold()` is called send, as a slow network would: a thin client's writes
 * made after `hold()` are still on their way to the server. A connection
 * opened later (a local-first client's, after the upgrade) is not held.
 * Unlike `createTransportControl`, it needs no proxy URL, so the thin and
 * local-first clients of one session can use the same server URL.
 * `vi.restoreAllMocks()` ends it.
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
    hold() {
      expect(open.size).toBeGreaterThan(0);
      for (const carrier of open) held.set(carrier, []);
    },
    release() {
      const queues = [...held.values()];
      held.clear();
      for (const queue of queues) for (const send of queue) send();
    },
  };
}
