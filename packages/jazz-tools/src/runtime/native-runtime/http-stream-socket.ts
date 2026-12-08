import type { BrowserWebSocket, WebSocketConstructor } from "./websocket.js";
import {
  forgetStreamEndpoint,
  recallStreamEndpoint,
  recallStreamEndpointNow,
  rememberStreamEndpoint,
  streamEndpointMemoryAvailable,
} from "./stream-endpoint-memory.js";

/**
 * The HTTP stream transport: a WebSocket-shaped session over plain requests,
 * for hosts that can't upgrade a same-origin socket (such as `next dev`).
 *
 * - `POST <base>/apps/<appId>/stream` opens a session. Its response body is a
 *   stream of records; the first carries the session id.
 * - `POST <base>/apps/<appId>/stream/<session>` passes messages to the core,
 *   as records in the request body, in order.
 * - `DELETE <base>/apps/<appId>/stream/<session>` ends the session.
 *
 * A record is `[kind u8][length u32 BE][payload]`.
 */
export const STREAM_RECORD_SESSION = 0;
/** Header carrying the stream session's key, which the session record hands over. */
const STREAM_KEY_HEADER = "x-jazz-stream-key";
export const STREAM_RECORD_MESSAGE = 1;
export const STREAM_RECORD_CLOSE = 2;

export function encodeStreamRecord(kind: number, payload: Uint8Array): Uint8Array {
  const record = new Uint8Array(5 + payload.byteLength);
  record[0] = kind;
  new DataView(record.buffer).setUint32(1, payload.byteLength, false);
  record.set(payload, 5);
  return record;
}

export function concatBytes(parts: readonly Uint8Array[]): Uint8Array {
  const total = parts.reduce((sum, part) => sum + part.byteLength, 0);
  const out = new Uint8Array(total);
  let offset = 0;
  for (const part of parts) {
    out.set(part, offset);
    offset += part.byteLength;
  }
  return out;
}

/** Incrementally splits a byte stream into records. */
export class StreamRecordReader {
  private buffered: Uint8Array = new Uint8Array(0);

  push(chunk: Uint8Array): Array<{ kind: number; payload: Uint8Array }> {
    this.buffered = this.buffered.byteLength ? concatBytes([this.buffered, chunk]) : chunk;
    const records: Array<{ kind: number; payload: Uint8Array }> = [];
    let offset = 0;
    while (this.buffered.byteLength - offset >= 5) {
      const view = new DataView(this.buffered.buffer, this.buffered.byteOffset + offset);
      const length = view.getUint32(1, false);
      if (this.buffered.byteLength - offset < 5 + length) break;
      records.push({
        kind: this.buffered[offset]!,
        payload: this.buffered.slice(offset + 5, offset + 5 + length),
      });
      offset += 5 + length;
    }
    this.buffered = this.buffered.slice(offset);
    return records;
  }

  /** Bytes of an unfinished record. */
  get pending(): number {
    return this.buffered.byteLength;
  }
}

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();

export function encodeStreamClose(code: number, reason: string): Uint8Array {
  return encodeStreamRecord(
    STREAM_RECORD_CLOSE,
    textEncoder.encode(JSON.stringify({ code, reason })),
  );
}

/** `ws(s)://host/base/apps/<id>/ws` → `http(s)://host/base/apps/<id>/stream`. */
export function streamUrlForSocketUrl(url: string): string {
  const parsed = new URL(url);
  if (parsed.protocol === "ws:") parsed.protocol = "http:";
  if (parsed.protocol === "wss:") parsed.protocol = "https:";
  parsed.pathname = parsed.pathname.replace(/\/ws\/?$/, "/stream");
  return parsed.toString();
}

type Listener = (event?: any) => void;

/** Event plumbing shared by the WebSocket-shaped classes below. */
class SocketEvents {
  private readonly listeners = new Map<string, Listener[]>();

  addEventListener(type: string, listener: Listener): void {
    const list = this.listeners.get(type) ?? [];
    list.push(listener);
    this.listeners.set(type, list);
  }

  protected emit(type: string, event?: unknown): void {
    for (const listener of this.listeners.get(type) ?? []) listener(event);
  }
}

/** The most one send request carries, unless a single record is larger. */
const MAX_SEND_BYTES = 4 * 1024 * 1024;

/** The global `fetch`, looked up at each call (tests stub it). */
const globalFetch: typeof fetch = (input, init) => fetch(input, init);

/**
 * One sync session over the HTTP stream transport. Its requests go through
 * `request`: a backend client's sends its credential (see
 * `credentialedTransport`).
 */
export class HttpStreamSocket extends SocketEvents implements BrowserWebSocket {
  binaryType: "arraybuffer" | "blob" = "arraybuffer";
  readyState = 0;
  private readonly streamUrl: string;
  private readonly abort = new AbortController();
  private session: { id: string; key: string } | undefined;
  private queued: Uint8Array[] = [];
  private sending = false;

  constructor(
    url: string,
    private readonly request: typeof fetch = globalFetch,
  ) {
    super();
    this.streamUrl = streamUrlForSocketUrl(url);
    void this.run();
  }

  send(data: Uint8Array | string): void {
    if (this.readyState !== 1) throw new Error("HTTP stream session is not open");
    const bytes = typeof data === "string" ? textEncoder.encode(data) : data;
    this.queued.push(encodeStreamRecord(STREAM_RECORD_MESSAGE, bytes));
    void this.flush();
  }

  close(code = 1000, reason = "client closed"): void {
    if (this.readyState >= 2) return;
    const session = this.session;
    if (!session) return this.finish(code, reason);
    // The DELETE ends the session on the backend, and only then does the
    // response go: aborted first, it would end the session on its own,
    // and the DELETE would find it gone (a 404 the browser logs, #5187).
    this.finish(code, reason, false);
    void this.request(`${this.streamUrl}/${encodeURIComponent(session.id)}`, {
      method: "DELETE",
      credentials: "same-origin",
      headers: { [STREAM_KEY_HEADER]: session.key },
      signal: AbortSignal.timeout?.(SOCKET_OPEN_DEADLINE_MS),
    })
      .catch(() => undefined)
      .finally(() => this.abort.abort());
  }

  private async run(): Promise<void> {
    try {
      const response = await this.request(this.streamUrl, {
        method: "POST",
        credentials: "same-origin",
        signal: this.abort.signal,
      });
      if (!response.ok || !response.body) {
        throw new Error(`HTTP stream refused (${response.status})`);
      }
      const reader = response.body.getReader();
      const records = new StreamRecordReader();
      for (;;) {
        const { done, value } = await reader.read();
        if (done) break;
        for (const record of records.push(value)) {
          // Closed by the client: what the backend still sends is not news.
          if (this.readyState >= 2) return;
          this.receive(record.kind, record.payload);
        }
      }
      this.fail(1006, "HTTP stream ended");
    } catch (error) {
      if (this.readyState >= 2) return;
      this.emit("error", error);
      this.fail(1006, error instanceof Error ? error.message : String(error));
    }
  }

  private receive(kind: number, payload: Uint8Array): void {
    if (kind === STREAM_RECORD_SESSION) {
      this.session = JSON.parse(textDecoder.decode(payload)) as { id: string; key: string };
      this.readyState = 1;
      this.emit("open");
    } else if (kind === STREAM_RECORD_MESSAGE) {
      const data = payload.buffer.slice(
        payload.byteOffset,
        payload.byteOffset + payload.byteLength,
      );
      this.emit("message", { data });
    } else if (kind === STREAM_RECORD_CLOSE) {
      const { code, reason } = JSON.parse(textDecoder.decode(payload)) as {
        code: number;
        reason: string;
      };
      this.finish(code, reason);
    }
  }

  private async flush(): Promise<void> {
    if (this.sending || !this.session) return;
    this.sending = true;
    try {
      while (this.queued.length > 0 && this.readyState === 1) {
        // A bounded body per request, so the backend's pace (it answers a
        // send once the core has taken it) holds the next one back.
        let take = 0;
        let bytes = 0;
        while (
          take < this.queued.length &&
          (take === 0 || bytes + this.queued[take]!.byteLength <= MAX_SEND_BYTES)
        ) {
          bytes += this.queued[take]!.byteLength;
          take += 1;
        }
        const body = concatBytes(this.queued.splice(0, take));
        const response = await this.request(
          `${this.streamUrl}/${encodeURIComponent(this.session.id)}`,
          {
            method: "POST",
            credentials: "same-origin",
            headers: {
              "Content-Type": "application/octet-stream",
              [STREAM_KEY_HEADER]: this.session.key,
            },
            body: body as BodyInit,
            signal: this.abort.signal,
          },
        );
        if (!response.ok) throw new Error(`HTTP stream send refused (${response.status})`);
      }
    } catch (error) {
      // Closed meanwhile: the send's failure is not news.
      if (this.readyState >= 2) return;
      this.emit("error", error);
      this.close();
    } finally {
      this.sending = false;
    }
  }

  private fail(code: number, reason: string): void {
    this.finish(code, reason);
  }

  private finish(code: number, reason: string, abort = true): void {
    if (this.readyState >= 2) return;
    this.readyState = 3;
    this.queued.length = 0;
    if (abort) this.abort.abort();
    this.emit("close", { code, reason });
  }
}

/**
 * Endpoints in this process (page) that sync over the HTTP stream instead of a
 * socket. Two answers to a plain request for the socket path, after a socket
 * failed before it opened, switch an endpoint:
 * - a createJazz backend that can't upgrade sockets: 426 with the stream
 *   marker. That holds (in `streamEndpoints`, and across page loads).
 * - a createJazz backend that does upgrade them (426, no marker), reached
 *   this way while `UPGRADE_FAILURES_BEFORE_STREAM` sockets in a row failed:
 *   something in between (a proxy, a dev server, a PaaS edge) doesn't pass
 *   upgrades on, or the backend behind can't take sockets for a while (a
 *   core restarting). That is a guess, so it expires (in
 *   `inBetweenStreams`): see {@link IN_BETWEEN_STREAM_RETRY_MS}.
 * A socket that fails for any other reason (a restart, a proxy to a sync
 * server that has no stream) fails as a socket would.
 */
const streamEndpoints = new Set<string>();

/**
 * How long an endpoint switched to the stream because upgrades didn't get
 * through ("stream-in-between") stays on it before a socket is tried again,
 * in the background, while the stream keeps syncing. If that socket opens,
 * the stream ends and the next session is a socket; if not, the stream
 * stays and the wait doubles, up to {@link IN_BETWEEN_STREAM_RETRY_MAX_MS}.
 * Upgrades that stopped for a while (a core restarting behind a host that
 * upgrades) come back; a proxy that never passes them costs one failed
 * socket an hour.
 */
export const IN_BETWEEN_STREAM_RETRY_MS = 5 * 60_000;
export const IN_BETWEEN_STREAM_RETRY_MAX_MS = 60 * 60_000;
/**
 * Each wait is shortened by up to this share of it, at random, so clients
 * that fell back together (a core restarting under many of them) don't all
 * try their sockets at the same moment. A wait is so never longer than
 * {@link IN_BETWEEN_STREAM_RETRY_MS} at first, nor than the cap later.
 */
export const IN_BETWEEN_STREAM_RETRY_JITTER = 0.2;

/** When to try a socket again, `wait` from now, less the jitter. */
function retryAtAfter(wait: number): number {
  return Date.now() + wait - Math.floor(Math.random() * IN_BETWEEN_STREAM_RETRY_JITTER * wait);
}

/** Endpoints on the stream because upgrades didn't get through, with when to try a socket again. */
const inBetweenStreams = new Map<
  string,
  {
    retryAt: number;
    wait: number;
    /** A socket is being tried (one at a time, whatever number of clients use the endpoint). */
    trying: boolean;
    /** A tried socket opened: every stream to the endpoint ends. */
    through?: boolean;
  }
>();

/** Sockets in a row that failed to an endpoint whose backend answers and upgrades. */
const failedUpgrades = new Map<string, number>();

/**
 * How many failed sockets in a row, to a backend that answers and says it
 * upgrades them, mean they never get through: past a restart or a draining
 * instance, which fail a socket once or twice and then let it through.
 */
export const UPGRADE_FAILURES_BEFORE_STREAM = 3;

/**
 * How long a socket may stay connecting before it counts as failed before
 * opening. Some proxies (`vite preview` without `ws`, a fetch-based proxy)
 * never answer an upgrade at all, so the socket neither opens nor fails.
 * The probe that follows gets as long.
 */
export const SOCKET_OPEN_DEADLINE_MS = 10_000;

/**
 * How many sockets in a row that got no answer at all, to a backend that
 * answers and upgrades them, mean upgrades never get through. Two, not one:
 * a scale-to-zero host's edge holds the first upgrade after idle while the
 * instance cold-starts, and lets the next one through.
 */
export const UPGRADE_HANGS_BEFORE_STREAM = 2;

/** Sockets in a row that got no answer, to an endpoint whose backend answers and upgrades. */
const hungUpgrades = new Map<string, number>();

/** Header on createJazz's 426 for a socket path (see `createJazz`). */
const STREAM_AVAILABLE_HEADER = "x-jazz-stream";

/** Endpoints already warned that the backend refuses this page's origin. */
const refusedOrigins = new Set<string>();

/** Header on createJazz's development 503 whose body says why its store did not open. */
const STORE_ERROR_HEADER = "x-jazz-store-error";

/** Store-open failures already logged, by endpoint and reason. */
const reportedStoreErrors = new Set<string>();

/**
 * What a plain request for a socket path says about the endpoint. A POST,
 * so the browser sends the page's Origin and the backend checks it as it
 * checks the socket's: a refused origin fails the socket too, and is not a
 * proxy's doing.
 */
async function probeSocketPath(
  url: string,
  request: typeof fetch,
): Promise<"stream" | "upgrades" | "refused" | "other" | "silent"> {
  try {
    const response = await request(url.replace(/^ws/, "http"), {
      method: "POST",
      credentials: "same-origin",
      // A stall that holds plain requests too must not keep the socket
      // connecting: a probe that gets no answer says nothing.
      signal: AbortSignal.timeout?.(SOCKET_OPEN_DEADLINE_MS),
    });
    // In development a backend whose store can't open says why (see
    // createJazz's STORE_ERROR_HEADER): log it once, as the server does.
    if (response.status === 503 && response.headers.get(STORE_ERROR_HEADER) === "1") {
      const why = await response.text().catch(() => "");
      if (why && !reportedStoreErrors.has(`${url}\n${why}`)) {
        reportedStoreErrors.add(`${url}\n${why}`);
        console.error(`jazz: the backend at ${url} can't serve: ${why}`);
      }
      return "other";
    }
    void response.body?.cancel().catch(() => undefined);
    if (response.status === 403) return "refused";
    // Not a createJazz socket path (another server, or a proxy's error).
    if (response.status !== 426) return "other";
    return response.headers.get(STREAM_AVAILABLE_HEADER) === "1" ? "stream" : "upgrades";
  } catch {
    return "silent";
  }
}

/** Whether a socket to `url` that just failed before opening should give way
 * to the stream: "stream" when the backend says it can't upgrade sockets,
 * "stream-in-between" when upgrades keep failing at a backend that says it
 * does (only this process remembers that); else what the probe said.
 * Upgrades that got no answer at all (`hung`) count on their own: a backend
 * that restarts or drains refuses a socket, it doesn't leave one hanging,
 * so fewer of them in a row ({@link UPGRADE_HANGS_BEFORE_STREAM}) switch. */
async function servesStreamInstead(
  url: string,
  hung: boolean,
  request: typeof fetch,
): Promise<"stream" | "stream-in-between" | "upgrades" | "refused" | "other" | "silent"> {
  const answer = await probeSocketPath(url, request);
  if (answer === "stream") return answer;
  if (answer !== "upgrades") {
    // Not a backend that answered and upgrades (down, restarting, or
    // refusing this origin): the failures are no longer in a row.
    failedUpgrades.delete(url);
    hungUpgrades.delete(url);
    if (answer === "refused" && !refusedOrigins.has(url)) {
      refusedOrigins.add(url);
      console.warn(
        `jazz: the backend at ${url} refuses this page's origin (403). If a proxy rewrites the Host header, set the backend's publicUrl or allowedOrigins.`,
      );
    }
    return answer;
  }
  const failures = (failedUpgrades.get(url) ?? 0) + 1;
  failedUpgrades.set(url, failures);
  const hangs = hung ? (hungUpgrades.get(url) ?? 0) + 1 : 0;
  if (hung) hungUpgrades.set(url, hangs);
  else hungUpgrades.delete(url);
  const hangsSwitch = hangs >= UPGRADE_HANGS_BEFORE_STREAM;
  if (failures < UPGRADE_FAILURES_BEFORE_STREAM && !hangsSwitch) return answer;
  failedUpgrades.delete(url);
  hungUpgrades.delete(url);
  const retryIn = `trying WebSockets again in ${IN_BETWEEN_STREAM_RETRY_MS / 60_000} min`;
  if (hangsSwitch) {
    console.warn(
      `jazz: ${hangs} WebSockets in a row to ${url} got no answer in ${SOCKET_OPEN_DEADLINE_MS / 1000} s, although the backend answers and upgrades them: something in between (a proxy or dev server) doesn't pass WebSocket upgrades on. Syncing over the HTTP stream instead, ${retryIn}.`,
    );
    return "stream-in-between";
  }
  console.warn(
    `jazz: ${failures} WebSockets in a row to ${url} failed, although the backend answers and upgrades them: something in between (a proxy or dev server) doesn't pass WebSocket upgrades on. Syncing over the HTTP stream instead, ${retryIn}.`,
  );
  return "stream-in-between";
}

/**
 * Whether a native socket to `url` opens within
 * {@link SOCKET_OPEN_DEADLINE_MS}. It is closed right away either way: it
 * only tells whether upgrades get through now.
 */
function trySocket(native: WebSocketConstructor, url: string): Promise<boolean> {
  return new Promise((resolve) => {
    let socket: BrowserWebSocket;
    try {
      socket = new native(url);
    } catch {
      return resolve(false);
    }
    let done = false;
    const settle = (through: boolean) => {
      if (done) return;
      done = true;
      clearTimeout(deadline);
      try {
        socket.close();
      } catch {
        // Already gone.
      }
      resolve(through);
    };
    const deadline = setTimeout(() => settle(false), SOCKET_OPEN_DEADLINE_MS);
    socket.addEventListener("open", () => settle(true));
    socket.addEventListener("error", () => settle(false));
    socket.addEventListener("close", () => settle(false));
  });
}

export type HttpStreamFallbackOptions = {
  /** How the probe and the stream's requests go out (default: the global `fetch`). */
  fetch?: typeof fetch;
  /**
   * Why a socket that failed before opening, and doesn't give way to the
   * stream, failed: its error and close then say so. On Node, the HTTP
   * status its upgrade got, which a WebSocket doesn't show. Asked only when
   * the upgrade was answered (not `hung`) and the probe got an answer from
   * the backend; `signal` aborts when the socket is closed meanwhile.
   */
  describeFailedUpgrade?: (url: string, signal: AbortSignal) => Promise<string | undefined>;
};

/**
 * A WebSocket constructor for a Jazz endpoint the client can reach with
 * plain requests too (same-origin in a browser, a backend client's main
 * backend): a native socket when the host upgrades it, else, on a
 * createJazz backend that can't, the HTTP stream transport. The switch
 * happens before the session opens, so the carrier never sees it.
 */
export function httpStreamFallbackWebSocket(
  native: WebSocketConstructor,
  options: HttpStreamFallbackOptions = {},
): WebSocketConstructor {
  const request = options.fetch ?? globalFetch;
  const describeFailedUpgrade = options.describeFailedUpgrade;
  return class StreamFallbackSocket extends SocketEvents implements BrowserWebSocket {
    binaryType: "arraybuffer" | "blob" = "arraybuffer";
    /** Unset while looking up whether the backend serves the stream instead. */
    private inner: BrowserWebSocket | undefined;
    /** Closed before the lookup decided what to open. */
    private closedEarly = false;
    /** The client closed this socket (a refused stream is not its doing). */
    private closedByClient = false;
    private settled = false;
    /** The native socket failed and we're asking whether to use the stream. */
    private probing = false;
    /** Ends a socket that stays connecting (see {@link SOCKET_OPEN_DEADLINE_MS}). */
    private openDeadline: ReturnType<typeof setTimeout> | undefined;
    /** Tries a socket again, on a stream chosen because upgrades didn't get through. */
    private retryTimer: ReturnType<typeof setTimeout> | undefined;
    /** Cancels `describeFailedUpgrade` when the socket is closed. */
    private readonly abort = new AbortController();

    constructor(private readonly url: string) {
      super();
      if (streamEndpoints.has(url) || inBetweenStreams.has(url)) {
        this.openStream();
        return;
      }
      if (!streamEndpointMemoryAvailable()) {
        this.inner = this.openNative();
        return;
      }
      // A page answers from its copy of the memory, without waiting for
      // IndexedDB (see `recallStreamEndpointNow`).
      const known = recallStreamEndpointNow(url);
      if (known === true) {
        streamEndpoints.add(url);
        this.openStream();
        return;
      }
      if (known === false) {
        this.inner = this.openNative();
        return;
      }
      // Another page or worker may have learned that this backend can't
      // upgrade sockets: then a socket here would only fail, loudly.
      void recallStreamEndpoint(url).then((stream) => {
        if (this.closedEarly) return;
        if (stream) {
          streamEndpoints.add(url);
          this.openStream();
        } else {
          this.inner = this.openNative();
        }
      });
    }

    get readyState(): number {
      if (!this.inner) return this.closedEarly ? 3 : 0;
      // Still connecting while the probe runs: the session hasn't failed yet.
      return this.probing ? 0 : this.inner.readyState;
    }

    send(data: Uint8Array | string): void {
      if (!this.inner) throw new Error("WebSocket is not open");
      this.inner.send(data);
    }

    close(): void {
      this.closedByClient = true;
      this.settled = true;
      this.probing = false;
      clearTimeout(this.openDeadline);
      this.abort.abort();
      if (this.inner) return this.inner.close();
      if (this.closedEarly) return;
      this.closedEarly = true;
      // Like a WebSocket's, the close event comes after close() returns.
      queueMicrotask(() => this.emit("close", { code: 1000, reason: "" }));
    }

    private openStream(): void {
      // Taken now, not once the stream opens: a trial may get through (and
      // end the entry) while this stream's opening request is in flight.
      const inBetween = inBetweenStreams.get(this.url);
      const stream = new HttpStreamSocket(this.url, request);
      let opened = false;
      stream.addEventListener("open", () => {
        opened = true;
        this.retrySocketLater(stream, inBetween);
      });
      stream.addEventListener("close", () => {
        clearTimeout(this.retryTimer);
        // Refused before it opened: the next session tries a socket again.
        if (!opened && !this.closedByClient) {
          streamEndpoints.delete(this.url);
          inBetweenStreams.delete(this.url);
          void forgetStreamEndpoint(this.url);
        }
      });
      this.inner = stream;
      this.forward(stream);
    }

    /**
     * On a stream chosen because upgrades didn't get through, try a socket
     * once its wait is over (see {@link IN_BETWEEN_STREAM_RETRY_MS}),
     * beside the stream, which keeps syncing meanwhile. A socket that opens
     * is closed at once, and so is the stream: the client reconnects, as a
     * socket now. One that doesn't leaves the stream, for twice as long.
     * `entry` is the endpoint's in `inBetweenStreams` when the stream was
     * opened: a stream that opens after a trial got through ends at once.
     */
    private retrySocketLater(
      stream: HttpStreamSocket,
      entry: NonNullable<ReturnType<typeof inBetweenStreams.get>> | undefined,
    ): void {
      const url = this.url;
      if (!entry) return;
      const reconnect = () => stream.close(1012, "reconnect: WebSocket upgrades get through again");
      if (entry.through) {
        // After the open event has reached the client, as any close does.
        queueMicrotask(() => {
          if (stream.readyState === 1) reconnect();
        });
        return;
      }
      clearTimeout(this.retryTimer);
      this.retryTimer = setTimeout(
        () => {
          if (stream.readyState !== 1) return;
          // Another client's socket got through.
          if (entry.through) return reconnect();
          if (inBetweenStreams.get(url) !== entry) return;
          // One trial at a time; and the wait may have grown since this was set.
          if (entry.trying || Date.now() < entry.retryAt) {
            return this.retrySocketLater(stream, entry);
          }
          entry.trying = true;
          void trySocket(native, url).then((through) => {
            entry.trying = false;
            if (inBetweenStreams.get(url) !== entry) return;
            if (!through) {
              entry.wait = Math.min(entry.wait * 2, IN_BETWEEN_STREAM_RETRY_MAX_MS);
              entry.retryAt = retryAtAfter(entry.wait);
              if (stream.readyState === 1) this.retrySocketLater(stream, entry);
              return;
            }
            entry.through = true;
            inBetweenStreams.delete(url);
            failedUpgrades.delete(url);
            hungUpgrades.delete(url);
            console.info(`jazz: WebSocket upgrades get through to ${url} again; reconnecting.`);
            if (stream.readyState === 1) reconnect();
          });
        },
        entry.trying ? SOCKET_OPEN_DEADLINE_MS : Math.max(0, entry.retryAt - Date.now()),
      );
    }

    private openNative(): BrowserWebSocket {
      const socket = new native(this.url);
      socket.binaryType = "arraybuffer";
      let opened = false;
      let failure: { error?: unknown; close?: unknown } | undefined;
      const failedBeforeOpen = (kind: "error" | "close", event: unknown, hung = false) => {
        clearTimeout(this.openDeadline);
        if (this.settled) return;
        if (failure) {
          failure[kind] ??= event;
          return;
        }
        failure = { [kind]: event };
        this.probing = true;
        void servesStreamInstead(this.url, hung, request).then(async (answer) => {
          const stream = answer === "stream" || answer === "stream-in-between";
          // A hung upgrade, or a probe with no answer, has no status to tell.
          const answered = !hung && (answer === "upgrades" || answer === "other");
          const why =
            !answered || this.settled
              ? undefined
              : await describeFailedUpgrade?.(this.url, this.abort.signal).catch(() => undefined);
          this.probing = false;
          if (this.settled) return;
          this.settled = true;
          if (stream) {
            // The backend's own word lasts, across page loads too; a
            // proxy's doing only for a while, in this process (it may be
            // fixed meanwhile, or have been a backend restarting).
            if (answer === "stream") {
              streamEndpoints.add(this.url);
              void rememberStreamEndpoint(this.url);
            } else {
              inBetweenStreams.set(this.url, {
                retryAt: retryAtAfter(IN_BETWEEN_STREAM_RETRY_MS),
                wait: IN_BETWEEN_STREAM_RETRY_MS,
                trying: false,
              });
            }
            this.openStream();
            return;
          }
          if (why) {
            this.emit("error", new Error(why));
            this.emit("close", { code: 1006, reason: why });
            return;
          }
          if (failure?.error !== undefined) this.emit("error", failure.error);
          this.emit("close", failure?.close ?? { code: 1006, reason: "" });
        });
      };
      this.openDeadline = setTimeout(() => {
        failedBeforeOpen(
          "close",
          { code: 1006, reason: "the WebSocket upgrade got no answer" },
          true,
        );
        socket.close();
      }, SOCKET_OPEN_DEADLINE_MS);
      socket.addEventListener("open", () => {
        // A socket given up on (its open deadline passed) says nothing more.
        if (failure) return;
        clearTimeout(this.openDeadline);
        opened = true;
        failedUpgrades.delete(this.url);
        hungUpgrades.delete(this.url);
        this.settled = true;
        this.emit("open");
      });
      socket.addEventListener("message", (event) => {
        if (!failure) this.emit("message", event);
      });
      socket.addEventListener("error", (event) => {
        if (opened) this.emit("error", event);
        else failedBeforeOpen("error", event);
      });
      socket.addEventListener("close", (event) => {
        if (opened) this.emit("close", event);
        else failedBeforeOpen("close", event);
      });
      return socket;
    }

    private forward(socket: BrowserWebSocket): void {
      socket.addEventListener("open", () => this.emit("open"));
      socket.addEventListener("message", (event) => this.emit("message", event));
      socket.addEventListener("error", (event) => this.emit("error", event));
      socket.addEventListener("close", (event) => this.emit("close", event));
    }
  };
}
