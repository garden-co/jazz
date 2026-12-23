/**
 * A backend sends HTTP requests and opens a socket per core session.
 * Node's WebSocket accepts upgrade headers directly. A Worker upgrades with
 * fetch, using the global fetch for a remote core or stub.fetch for a binding.
 */

import { backendNative } from "./backend-native.js";

/** What `openRemoteCore` uses of a WebSocket. */
export interface CoreWebSocket {
  binaryType: string;
  readonly readyState: number;
  send(data: Uint8Array): void;
  close(code?: number, reason?: string): void;
  addEventListener(type: "open", listener: () => void): void;
  addEventListener(type: "message", listener: (event: { data: unknown }) => void): void;
  addEventListener(
    type: "close",
    listener: (event: { code: number; reason: string }) => void,
  ): void;
  addEventListener(type: "error", listener: () => void): void;
}

export interface CoreTransport {
  fetch(url: string, init: RequestInit): Promise<Response>;
  /** A socket to `url` (ws: or wss:), its upgrade carrying `headers`. */
  openWebSocket(url: string, headers: Record<string, string>): CoreWebSocket;
}

/** Network requests and authenticated socket upgrades on the backend host. */
export function networkTransport(): CoreTransport {
  // A redirect could forward the core credential to another origin.
  const fetchCore: CoreFetch = (url, init) => fetch(url, { ...init, redirect: "manual" });
  if (backendNative().host === "workerd") return workerdTransport(fetchCore);
  return {
    fetch: fetchCore,
    openWebSocket(url, headers) {
      if (!globalThis.WebSocket) {
        throw new Error("remote() needs a global WebSocket (Node 22 or newer)");
      }
      // Node's WebSocket (undici) takes upgrade headers as a second argument.
      const NodeWebSocket = globalThis.WebSocket as unknown as new (
        url: string,
        options?: { headers?: Record<string, string> },
      ) => CoreWebSocket;
      // undici opens the upgrade with redirect mode "error", as the WebSocket
      // standard says: a 3xx fails the socket, its headers go nowhere else.
      return new NodeWebSocket(url, { headers });
    },
  };
}

/** A core that answered a request with a redirect, which a backend never follows. */
export class CoreRedirectError extends Error {
  override name = "CoreRedirectError";
  constructor(
    /** The core's URL, as the store names it. */
    readonly url: string,
    /** Where the core pointed, when the host shows it (workerd hides it). */
    readonly location: string | undefined,
    /** The store that names the core. */
    store: "remote()" | "durableObjects()" = "remote()",
  ) {
    super(
      `the Jazz core at ${url} redirected to ${location ?? "another URL"}; Jazz never follows a core's redirects, since they would carry the backend credential along: configure ${store} with the core's final URL`,
    );
  }
}

/**
 * Throw {@link CoreRedirectError} if `response` (to a request for
 * `requestUrl`, at the core `coreUrl`) is a redirect.
 */
export async function refuseRedirect(
  coreUrl: string,
  requestUrl: string,
  response: Response,
  store?: "remote()" | "durableObjects()",
): Promise<void> {
  if (response.type !== "opaqueredirect" && (response.status < 300 || response.status >= 400)) {
    return;
  }
  await response.body?.cancel().catch(() => undefined);
  const location = response.headers.get("location");
  let resolved: string | undefined;
  if (location) {
    try {
      resolved = new URL(location, requestUrl).href;
    } catch {
      resolved = location;
    }
  }
  throw new CoreRedirectError(coreUrl, resolved, store);
}

export type CoreFetch = (input: string | Request, init?: RequestInit) => Promise<Response>;

/** Workerd opens authenticated sockets with a fetch upgrade. */
export function workerdTransport(fetch: CoreFetch): CoreTransport {
  return {
    fetch,
    openWebSocket(url, headers) {
      return upgradedSocket(
        fetch(url.replace(/^ws/, "http"), { headers: { ...headers, Upgrade: "websocket" } }),
      );
    },
  };
}

/**
 * A WebSocket a `fetch` upgrade answers (workerd's `response.webSocket`),
 * usable at once: messages sent before the upgrade completes are queued by
 * the caller, which waits for `open`.
 */
function upgradedSocket(upgrade: Promise<Response>): CoreWebSocket {
  type Listener = (event?: never) => void;
  const listeners = new Map<string, Listener[]>();
  const emit = (type: string, event?: unknown) => {
    for (const listener of listeners.get(type) ?? []) (listener as (event: unknown) => void)(event);
  };
  let socket: WorkerdWebSocket | undefined;
  let state = 0;
  let closing: { code?: number; reason?: string } | undefined;
  upgrade.then(
    (response) => {
      const ws = (response as Response & { webSocket?: WorkerdWebSocket }).webSocket;
      if (response.status !== 101 || !ws) {
        state = 3;
        emit("error");
        emit("close", { code: 1006, reason: `the core refused the socket (${response.status})` });
        return;
      }
      socket = ws;
      // workerd delivers binary messages as Blobs unless told otherwise.
      ws.binaryType = "arraybuffer";
      ws.accept();
      ws.addEventListener("message", (event) => emit("message", { data: event.data }));
      ws.addEventListener("close", (event) => {
        state = 3;
        emit("close", { code: event.code, reason: event.reason });
      });
      ws.addEventListener("error", () => emit("error"));
      if (closing) {
        state = 2;
        ws.close(closing.code, closing.reason);
        return;
      }
      state = 1;
      emit("open");
    },
    () => {
      state = 3;
      emit("error");
      emit("close", { code: 1006, reason: "connection to the core failed" });
    },
  );
  return {
    binaryType: "arraybuffer",
    get readyState() {
      return state;
    },
    send(data) {
      if (state !== 1 || !socket) throw new Error("the socket to the core is not open");
      socket.send(data);
    },
    close(code, reason) {
      if (state >= 2) return;
      if (!socket) {
        closing = { code, reason };
        return;
      }
      state = 2;
      socket.close(code, reason);
    },
    addEventListener(type: string, listener: Listener) {
      listeners.set(type, [...(listeners.get(type) ?? []), listener]);
    },
  } as CoreWebSocket;
}

/** workerd's server-side WebSocket, as a fetch upgrade or `WebSocketPair` hands it over. */
export interface WorkerdWebSocket {
  binaryType?: string;
  accept(): void;
  send(data: string | ArrayBuffer | ArrayBufferView): void;
  close(code?: number, reason?: string): void;
  addEventListener(type: "message", listener: (event: { data: unknown }) => void): void;
  addEventListener(
    type: "close",
    listener: (event: { code: number; reason: string }) => void,
  ): void;
  addEventListener(type: "error", listener: (event: unknown) => void): void;
}
