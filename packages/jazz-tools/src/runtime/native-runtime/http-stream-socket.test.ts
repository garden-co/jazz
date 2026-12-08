import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  HttpStreamSocket,
  IN_BETWEEN_STREAM_RETRY_JITTER,
  IN_BETWEEN_STREAM_RETRY_MS,
  encodeStreamClose,
  SOCKET_OPEN_DEADLINE_MS,
  STREAM_RECORD_SESSION,
  UPGRADE_FAILURES_BEFORE_STREAM,
  UPGRADE_HANGS_BEFORE_STREAM,
  encodeStreamRecord,
  httpStreamFallbackWebSocket,
  streamUrlForSocketUrl,
} from "./http-stream-socket.js";
import type { WebSocketConstructor } from "./websocket.js";

type Listener = (event?: unknown) => void;

/** A native socket that fails before it opens, as one a host can't upgrade. */
function failingNative(): WebSocketConstructor {
  return class FailingSocket {
    binaryType = "blob";
    readyState = 0;
    private listeners = new Map<string, Listener[]>();
    constructor(_url: string) {
      queueMicrotask(() => {
        this.readyState = 3;
        for (const listener of this.listeners.get("error") ?? []) listener({});
        for (const listener of this.listeners.get("close") ?? [])
          listener({ code: 1006, reason: "" });
      });
    }
    addEventListener(type: string, listener: Listener) {
      this.listeners.set(type, [...(this.listeners.get(type) ?? []), listener]);
    }
    send() {}
    close() {}
  } as unknown as WebSocketConstructor;
}

/** A native socket that opens, as one a host upgrades. */
function openingNative(): WebSocketConstructor {
  return class OpeningSocket {
    binaryType = "blob";
    readyState = 0;
    private listeners = new Map<string, Listener[]>();
    constructor(_url: string) {
      queueMicrotask(() => {
        this.readyState = 1;
        for (const listener of this.listeners.get("open") ?? []) listener({});
      });
    }
    addEventListener(type: string, listener: Listener) {
      this.listeners.set(type, [...(this.listeners.get(type) ?? []), listener]);
    }
    send() {}
    close() {}
  } as unknown as WebSocketConstructor;
}

/** A native socket whose upgrade never gets an answer, behind a proxy that holds it. */
function hangingNative(closed: string[]): WebSocketConstructor {
  return class HangingSocket {
    binaryType = "blob";
    readyState = 0;
    private listeners = new Map<string, Listener[]>();
    constructor(private readonly url: string) {}
    addEventListener(type: string, listener: Listener) {
      this.listeners.set(type, [...(this.listeners.get(type) ?? []), listener]);
    }
    send() {}
    close() {
      closed.push(this.url);
      this.readyState = 3;
      for (const listener of this.listeners.get("close") ?? [])
        listener({ code: 1006, reason: "" });
    }
  } as unknown as WebSocketConstructor;
}

function outcome(socket: { addEventListener(type: string, listener: Listener): void }) {
  return new Promise<string>((resolve) => {
    socket.addEventListener("open", () => resolve("open"));
    socket.addEventListener("close", () => resolve("closed"));
  });
}

/** A stream response that opens session `id` and stays open. */
function openStreamResponse(id: string): Response {
  return new Response(
    new ReadableStream({
      start(controller) {
        controller.enqueue(
          encodeStreamRecord(
            STREAM_RECORD_SESSION,
            new TextEncoder().encode(JSON.stringify({ id, key: "k" })),
          ),
        );
      },
    }),
  );
}

afterEach(() => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
  vi.useRealTimers();
});

describe("HTTP stream session lifetime", () => {
  it("does not reopen on a session record already buffered when the client closes", async () => {
    vi.stubGlobal("fetch", async () => openStreamResponse("a"));
    const socket = new HttpStreamSocket("ws://stream.test/apps/a/ws");
    const opened = vi.fn();
    socket.addEventListener("open", opened);
    socket.close();
    await new Promise<void>((resolve) => setTimeout(resolve, 0));
    expect(opened).not.toHaveBeenCalled();
    expect(socket.readyState).toBe(3);
  });

  it.each(["client", "server", "send failure"] as const)(
    "ends outstanding sends on %s close",
    async (end) => {
      const events: string[] = [];
      let feed!: ReadableStreamDefaultController<Uint8Array>;
      let rejectSend!: (error: Error) => void;
      let sendSignal: AbortSignal | null | undefined;
      const methods: string[] = [];
      let deleteSignal: AbortSignal | null | undefined;
      vi.stubGlobal("fetch", (url: string, init: RequestInit) => {
        methods.push(init.method!);
        if (init.method === "DELETE") {
          deleteSignal = init.signal;
          return Promise.resolve(new Response(null, { status: 204 }));
        }
        if (url.endsWith("/stream")) {
          return Promise.resolve(
            new Response(
              new ReadableStream<Uint8Array>({
                start(controller) {
                  feed = controller;
                  feed.enqueue(
                    encodeStreamRecord(
                      STREAM_RECORD_SESSION,
                      new TextEncoder().encode(JSON.stringify({ id: "a", key: "k" })),
                    ),
                  );
                },
              }),
            ),
          );
        }
        sendSignal = init.signal;
        return new Promise<Response>((_, reject) => {
          rejectSend = reject;
        });
      });
      const socket = new HttpStreamSocket("ws://stream.test/apps/a/ws");
      socket.addEventListener("error", () => events.push("error"));
      const closed = new Promise<void>((resolve) =>
        socket.addEventListener("close", ({ code }) => {
          events.push("close:" + code);
          resolve();
        }),
      );
      expect(await outcome(socket)).toBe("open");
      socket.send("in flight");
      socket.send("queued");
      if (end === "client") socket.close();
      else if (end === "server") feed.enqueue(encodeStreamClose(1001, "server closed"));
      else rejectSend(new Error("send failed while open"));
      await closed;
      rejectSend(new Error("late failure"));
      // The abort follows the DELETE (#5187): let it settle.
      await new Promise<void>((resolve) => setTimeout(resolve, 0));
      expect(sendSignal?.aborted).toBe(true);
      expect(events).toEqual(
        end === "send failure"
          ? ["error", "close:1000"]
          : [end === "server" ? "close:1001" : "close:1000"],
      );
      expect(methods).toEqual(end === "server" ? ["POST", "POST"] : ["POST", "POST", "DELETE"]);
      expect(deleteSignal?.aborted).not.toBe(true);
      feed.close();
    },
  );
});

/** A createJazz backend that upgrades sockets (426, no stream marker) and serves the stream. */
function backendThatUpgrades(host: string, url: string, session: string) {
  return vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
    const target = String(input);
    if (init?.method === "POST" && target === `http://${host}/jazz/apps/a1/ws`) {
      return new Response("Upgrade to a WebSocket", { status: 426 });
    }
    if (init?.method === "POST" && target === streamUrlForSocketUrl(url)) {
      return openStreamResponse(session);
    }
    return new Response(null, { status: 404 });
  });
}

type HeldSocket = { closed: boolean; fire(type: string, event?: unknown): void };

/** Native sockets the test opens (or not) by hand. */
function heldNative(sockets: HeldSocket[]): WebSocketConstructor {
  return class Held {
    binaryType = "blob";
    readyState = 0;
    closed = false;
    private listeners = new Map<string, Listener[]>();
    constructor(_url: string) {
      sockets.push(this);
    }
    addEventListener(type: string, listener: Listener) {
      this.listeners.set(type, [...(this.listeners.get(type) ?? []), listener]);
    }
    fire(type: string, event: unknown = {}) {
      for (const listener of this.listeners.get(type) ?? []) listener(event);
    }
    send() {}
    close() {
      this.closed = true;
    }
  } as unknown as WebSocketConstructor;
}

describe("same-origin socket fallback", () => {
  it("switches to the HTTP stream only when a createJazz backend says it serves one", async () => {
    const url = "ws://app.test/jazz/apps/a1/ws";
    const fetchMock = vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
      const target = String(input);
      if (init?.method === "POST" && target === "http://app.test/jazz/apps/a1/ws") {
        return new Response("use the stream", { status: 426, headers: { "x-jazz-stream": "1" } });
      }
      if (init?.method === "POST" && target === streamUrlForSocketUrl(url)) {
        return openStreamResponse("s1");
      }
      return new Response(null, { status: 404 });
    });
    vi.stubGlobal("fetch", fetchMock);

    const Socket = httpStreamFallbackWebSocket(failingNative());
    const socket = new Socket(url);
    expect(await outcome(socket)).toBe("open");
    socket.close();
    // The endpoint is remembered: the next session goes straight to the stream.
    const next = new Socket(url);
    expect(await outcome(next)).toBe("open");
    next.close();
    expect(
      fetchMock.mock.calls.filter(([input]) => String(input) === "http://app.test/jazz/apps/a1/ws"),
    ).toHaveLength(1);
  });

  // #5053: a dev backend whose store can't open says why in its 503; the
  // browser logs it once instead of retrying silently.
  it("logs once why a development backend's store did not open", async () => {
    const url = "ws://dev-store.test/jazz/apps/a1/ws";
    const why =
      "Jazz is unavailable; try again shortly: the store did not open: Deploy failed: deployment cannot replace the runtime genesis schema";
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => new Response(why, { status: 503, headers: { "x-jazz-store-error": "1" } })),
    );
    const error = vi.spyOn(console, "error").mockImplementation(() => undefined);
    const Socket = httpStreamFallbackWebSocket(failingNative());
    expect(await outcome(new Socket(url))).toBe("closed");
    expect(await outcome(new Socket(url))).toBe("closed");
    expect(error).toHaveBeenCalledTimes(1);
    expect(error.mock.calls[0]!.join(" ")).toContain(
      `jazz: the backend at ${url} can't serve: ${why}`,
    );
    error.mockRestore();
  });

  it("switches to the HTTP stream when upgrades never get through to a backend that upgrades", async () => {
    // A proxy that passes plain requests and streams on, but not upgrades.
    const url = "ws://behind-proxy.test/jazz/apps/a1/ws";
    const fetchMock = vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
      const target = String(input);
      if (init?.method === "POST" && target === "http://behind-proxy.test/jazz/apps/a1/ws") {
        return new Response("Upgrade to a WebSocket", { status: 426 });
      }
      if (init?.method === "POST" && target === streamUrlForSocketUrl(url)) {
        return openStreamResponse("s2");
      }
      return new Response(null, { status: 404 });
    });
    vi.stubGlobal("fetch", fetchMock);
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);

    const Socket = httpStreamFallbackWebSocket(failingNative());
    // A restart or a draining instance fails a socket or two: retried as sockets.
    for (let attempt = 1; attempt < UPGRADE_FAILURES_BEFORE_STREAM; attempt++) {
      expect(await outcome(new Socket(url))).toBe("closed");
    }
    expect(warn).not.toHaveBeenCalled();
    // One more in a row, and the stream takes over, saying why.
    const socket = new Socket(url);
    expect(await outcome(socket)).toBe("open");
    socket.close();
    expect(warn.mock.calls.flat().join(" ")).toMatch(/doesn't pass WebSocket upgrades on/);
    warn.mockRestore();
  });

  it("switches to the HTTP stream when upgrades get no answer at all, twice in a row", async () => {
    // A proxy (vite preview without ws) that passes plain requests on and
    // holds upgrades: the socket neither opens nor fails.
    vi.useFakeTimers();
    const url = "ws://holding-proxy.test/jazz/apps/a1/ws";
    const fetchMock = backendThatUpgrades("holding-proxy.test", url, "s3");
    vi.stubGlobal("fetch", fetchMock);
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
    const closed: string[] = [];
    const Socket = httpStreamFallbackWebSocket(hangingNative(closed));
    // The first hang fails as a socket: a scale-to-zero edge holds the
    // first upgrade after idle while the instance starts.
    const first = outcome(new Socket(url));
    await vi.advanceTimersByTimeAsync(SOCKET_OPEN_DEADLINE_MS - 1);
    expect(fetchMock).not.toHaveBeenCalled();
    await vi.advanceTimersByTimeAsync(1);
    expect(await first).toBe("closed");
    expect(closed).toEqual([url]);
    expect(warn).not.toHaveBeenCalled();
    // A second in a row, and the stream takes over, saying why.
    const socket = new Socket(url);
    const second = outcome(socket);
    await vi.advanceTimersByTimeAsync(SOCKET_OPEN_DEADLINE_MS);
    expect(await second).toBe("open");
    expect(warn.mock.calls.flat().join(" ")).toMatch(/got no answer/);
    socket.close();
  });

  it("keeps a socket that opens just before its deadline, and nothing it said after", async () => {
    vi.useFakeTimers();
    const url = "ws://opening-stream.test/jazz/apps/a1/ws";
    const fetchMock = backendThatUpgrades("slow-open.test", url, "s4");
    vi.stubGlobal("fetch", fetchMock);
    const natives: HeldSocket[] = [];
    const Socket = httpStreamFallbackWebSocket(heldNative(natives));
    const socket = new Socket(url);
    const result = outcome(socket);
    await vi.advanceTimersByTimeAsync(SOCKET_OPEN_DEADLINE_MS - 1);
    natives[0]!.fire("open");
    expect(await result).toBe("open");
    await vi.advanceTimersByTimeAsync(SOCKET_OPEN_DEADLINE_MS);
    expect(fetchMock).not.toHaveBeenCalled();
    expect(natives[0]!.closed).toBe(false);
    socket.close();

    // A socket past its deadline is given up on: an open it reports later
    // is not taken.
    const late = new Socket(url);
    const events: string[] = [];
    late.addEventListener("open", () => events.push("open"));
    late.addEventListener("message", () => events.push("message"));
    late.addEventListener("close", () => events.push("close"));
    await vi.advanceTimersByTimeAsync(SOCKET_OPEN_DEADLINE_MS);
    natives[1]!.fire("open");
    natives[1]!.fire("message", { data: "late" });
    await vi.advanceTimersByTimeAsync(0);
    expect(events).toEqual(["close"]);
  });

  it("stops the deadline when the socket is closed while connecting", async () => {
    vi.useFakeTimers();
    const url = "ws://closed-early.test/jazz/apps/a1/ws";
    const fetchMock = backendThatUpgrades("closed-early.test", url, "s5");
    vi.stubGlobal("fetch", fetchMock);
    const natives: HeldSocket[] = [];
    const socket = new (httpStreamFallbackWebSocket(heldNative(natives)))(url);
    socket.close();
    await vi.advanceTimersByTimeAsync(2 * SOCKET_OPEN_DEADLINE_MS);
    expect(fetchMock).not.toHaveBeenCalled();
  });

  it("leaves a hung upgrade to fail as a socket when the endpoint is not a createJazz backend", async () => {
    vi.useFakeTimers();
    const url = "ws://elsewhere.test/jazz/apps/a1/ws";
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => new Response(null, { status: 404 })),
    );
    const Socket = httpStreamFallbackWebSocket(hangingNative([]));
    for (let attempt = 0; attempt < 3; attempt++) {
      const result = outcome(new Socket(url));
      await vi.advanceTimersByTimeAsync(SOCKET_OPEN_DEADLINE_MS);
      expect(await result).toBe("closed");
    }
  });

  it("starts the count of failed upgrades again once a socket opens", async () => {
    const url = "ws://flaky.test/jazz/apps/a1/ws";
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => new Response("Upgrade to a WebSocket", { status: 426 })),
    );
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
    const Failing = httpStreamFallbackWebSocket(failingNative());
    const Opening = httpStreamFallbackWebSocket(openingNative());
    for (let round = 0; round < 2; round++) {
      for (let attempt = 1; attempt < UPGRADE_FAILURES_BEFORE_STREAM; attempt++) {
        expect(await outcome(new Failing(url))).toBe("closed");
      }
      const opened = new Opening(url);
      expect(await outcome(opened)).toBe("open");
      opened.close();
    }
    // Never three failures in a row: it stayed on sockets.
    expect(warn).not.toHaveBeenCalled();
    warn.mockRestore();
  });

  it("starts the count again when the backend is down or refuses the origin in between", async () => {
    const url = "ws://between.test/jazz/apps/a1/ws";
    const answers: Array<() => Response> = [];
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => answers.shift()!()),
    );
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
    const Socket = httpStreamFallbackWebSocket(failingNative());
    const fail = async (answer: () => Response) => {
      answers.push(answer);
      expect(await outcome(new Socket(url))).toBe("closed");
    };
    const upgrades = () => new Response("Upgrade to a WebSocket", { status: 426 });
    // Two failures, then a restart (503), then two more: never three in a row.
    await fail(upgrades);
    await fail(upgrades);
    await fail(() => new Response("Jazz is unavailable", { status: 503 }));
    await fail(upgrades);
    await fail(upgrades);
    // An origin the backend refuses (a proxy that rewrites Host) is said as
    // such, once, and isn't counted as upgrades not getting through.
    await fail(() => new Response("origin not allowed", { status: 403 }));
    await fail(() => new Response("origin not allowed", { status: 403 }));
    await fail(upgrades);
    await fail(upgrades);
    expect(warn.mock.calls.flat()).toEqual([
      expect.stringMatching(/refuses this page's origin \(403\)/),
    ]);
    warn.mockRestore();
  });

  it("fails as a socket when the endpoint is not a createJazz backend", async () => {
    // A same-origin proxy to a sync server: no stream marker on the socket path.
    const fetchMock = vi.fn(
      async (_input: string | URL | Request, _init?: RequestInit) =>
        new Response("not found", { status: 404 }),
    );
    vi.stubGlobal("fetch", fetchMock);

    const Socket = httpStreamFallbackWebSocket(failingNative());
    const url = "ws://proxy.test/apps/a1/ws";
    expect(await outcome(new Socket(url))).toBe("closed");
    // Not remembered: the next session tries a native socket again.
    expect(await outcome(new Socket(url))).toBe("closed");
    // Only probes of the socket path: no stream was tried.
    expect(
      fetchMock.mock.calls.every(([input]) => String(input) === "http://proxy.test/apps/a1/ws"),
    ).toBe(true);
  });

  it("fails as a socket when the backend can't be reached at all", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => {
        await new Promise((resolve) => setTimeout(resolve, 20));
        throw new TypeError("network down");
      }),
    );
    const Socket = httpStreamFallbackWebSocket(failingNative());
    const socket = new Socket("ws://down.test/jazz/apps/a1/ws");
    const result = outcome(socket);
    // The native socket has failed, but while the probe runs it's still connecting.
    await new Promise((resolve) => setTimeout(resolve, 5));
    expect(socket.readyState).toBe(0);
    expect(await result).toBe("closed");
  });
});

describe("why a socket failed (describeFailedUpgrade)", () => {
  it("is asked after an answered upgrade, and its answer is the socket's error", async () => {
    const url = "ws://says-why.test/jazz/apps/a1/ws";
    vi.stubGlobal("fetch", backendThatUpgrades("says-why.test", url, "w1"));
    const describe = vi.fn(async () => "the WebSocket upgrade was answered with HTTP 500");
    const socket = new (httpStreamFallbackWebSocket(failingNative(), {
      describeFailedUpgrade: describe,
    }))(url);
    const errors: unknown[] = [];
    socket.addEventListener("error", (event) => errors.push(event));
    expect(await outcome(socket)).toBe("closed");
    expect(describe).toHaveBeenCalledTimes(1);
    expect(String(errors[0])).toMatch(/answered with HTTP 500/);
  });

  it("is not asked for a hung upgrade, nor when the probe got no answer", async () => {
    vi.useFakeTimers();
    const describe = vi.fn(async () => "never asked");
    // Hung: the upgrade got no answer, so it has no status to tell.
    const hungUrl = "ws://holds.test/jazz/apps/a1/ws";
    vi.stubGlobal("fetch", backendThatUpgrades("holds.test", hungUrl, "w2"));
    const hung = outcome(
      new (httpStreamFallbackWebSocket(hangingNative([]), { describeFailedUpgrade: describe }))(
        hungUrl,
      ),
    );
    await vi.advanceTimersByTimeAsync(SOCKET_OPEN_DEADLINE_MS);
    expect(await hung).toBe("closed");
    // The probe fails (the backend is down): nothing answers there either.
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => {
        throw new TypeError("fetch failed");
      }),
    );
    vi.useRealTimers();
    const down = new (httpStreamFallbackWebSocket(failingNative(), {
      describeFailedUpgrade: describe,
    }))("ws://down.test/jazz/apps/a1/ws");
    expect(await outcome(down)).toBe("closed");
    expect(describe).not.toHaveBeenCalled();
  });

  it("is aborted when the socket is closed meanwhile", async () => {
    const url = "ws://closed-meanwhile.test/jazz/apps/a1/ws";
    vi.stubGlobal("fetch", backendThatUpgrades("closed-meanwhile.test", url, "w3"));
    let signal: AbortSignal | undefined;
    let asked!: () => void;
    const wasAsked = new Promise<void>((resolve) => (asked = resolve));
    const socket = new (httpStreamFallbackWebSocket(failingNative(), {
      describeFailedUpgrade: (_url, given) => {
        signal = given;
        asked();
        return new Promise(() => {});
      },
    }))(url);
    await wasAsked;
    expect(signal?.aborted).toBe(false);
    socket.close();
    expect(signal?.aborted).toBe(true);
  });
});

/**
 * Native sockets whose upgrades fail, hang or open, as `upgrades.mode` says
 * when each is made: a host whose sockets stop getting through for a while.
 */
function switchableNative(upgrades: { mode: "fail" | "hang" | "open"; made: number }) {
  return class Switchable {
    binaryType = "blob";
    readyState = 0;
    private listeners = new Map<string, Listener[]>();
    constructor(_url: string) {
      upgrades.made += 1;
      const mode = upgrades.mode;
      if (mode === "hang") return;
      queueMicrotask(() => {
        if (this.readyState === 3) return;
        if (mode === "open") {
          this.readyState = 1;
          this.fire("open", {});
        } else {
          this.readyState = 3;
          this.fire("error", {});
          this.fire("close", { code: 1006, reason: "" });
        }
      });
    }
    private fire(type: string, event: unknown) {
      for (const listener of this.listeners.get(type) ?? []) listener(event);
    }
    addEventListener(type: string, listener: Listener) {
      this.listeners.set(type, [...(this.listeners.get(type) ?? []), listener]);
    }
    send() {}
    close() {
      if (this.readyState === 3) return;
      this.readyState = 3;
      this.fire("close", { code: 1006, reason: "" });
    }
  } as unknown as WebSocketConstructor;
}

/** Whether `socket` closes, and how, within the time advanced next. */
function closeOf(socket: { addEventListener(type: string, listener: Listener): void }) {
  const seen: { close?: { code: number; reason: string } } = {};
  socket.addEventListener("close", (event) => {
    seen.close = event as { code: number; reason: string };
  });
  return seen;
}

describe("a stream chosen because upgrades didn't get through", () => {
  // No jitter on the waits, unless a test asks for it.
  beforeEach(() => {
    vi.spyOn(Math, "random").mockReturnValue(0);
  });

  // The case seen in production: after an app's core restarted, upgrades to
  // a Vercel route hung for a few minutes while the route still answered the
  // probe ("upgrades"). The client switched to the stream for good, and the
  // stream, on Vercel, got cut off at each deadline and lost its session on
  // other instances.
  it("goes back to sockets once upgrades get through again", async () => {
    vi.useFakeTimers();
    const url = "ws://restarting-core.test/jazz/apps/a1/ws";
    const fetchMock = backendThatUpgrades("restarting-core.test", url, "r1");
    vi.stubGlobal("fetch", fetchMock);
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
    vi.spyOn(console, "info").mockImplementation(() => undefined);
    const upgrades = { mode: "hang" as "fail" | "hang" | "open", made: 0 };
    const Socket = httpStreamFallbackWebSocket(switchableNative(upgrades));
    for (let attempt = 1; attempt < UPGRADE_HANGS_BEFORE_STREAM; attempt++) {
      const hung = outcome(new Socket(url));
      await vi.advanceTimersByTimeAsync(SOCKET_OPEN_DEADLINE_MS);
      expect(await hung).toBe("closed");
    }
    const stream = new Socket(url);
    const opened = outcome(stream);
    await vi.advanceTimersByTimeAsync(SOCKET_OPEN_DEADLINE_MS);
    expect(await opened).toBe("open");
    expect(warn.mock.calls.flat().join(" ")).toMatch(/trying WebSockets again in 5 min/);
    const streamClose = closeOf(stream);

    // The core is back; the stream syncs on until its wait is over.
    upgrades.mode = "open";
    const madeBefore = upgrades.made;
    await vi.advanceTimersByTimeAsync(IN_BETWEEN_STREAM_RETRY_MS - 1);
    expect(upgrades.made).toBe(madeBefore);
    expect(stream.readyState).toBe(1);
    // Then a socket is tried beside it, opens, and the stream ends so the
    // client reconnects.
    await vi.advanceTimersByTimeAsync(1);
    expect(upgrades.made).toBe(madeBefore + 1);
    expect(streamClose.close).toEqual({
      code: 1012,
      reason: "reconnect: WebSocket upgrades get through again",
    });
    // The backend's session ended too.
    expect(fetchMock.mock.calls.some(([, init]) => init?.method === "DELETE")).toBe(true);

    // The reconnect is a socket, not the stream.
    const streamsOpened = () =>
      fetchMock.mock.calls.filter(
        ([input, init]) => init?.method === "POST" && String(input) === streamUrlForSocketUrl(url),
      ).length;
    const streamsBefore = streamsOpened();
    const next = new Socket(url);
    expect(await outcome(next)).toBe("open");
    expect(streamsOpened()).toBe(streamsBefore);
    next.close();
  });

  it("keeps the stream while upgrades still fail, trying again less and less often", async () => {
    vi.useFakeTimers();
    const url = "ws://never-upgrades.test/jazz/apps/a1/ws";
    vi.stubGlobal("fetch", backendThatUpgrades("never-upgrades.test", url, "r2"));
    vi.spyOn(console, "warn").mockImplementation(() => undefined);
    const upgrades = { mode: "fail" as "fail" | "hang" | "open", made: 0 };
    const Socket = httpStreamFallbackWebSocket(switchableNative(upgrades));
    for (let attempt = 1; attempt < UPGRADE_FAILURES_BEFORE_STREAM; attempt++) {
      expect(await outcome(new Socket(url))).toBe("closed");
    }
    const stream = new Socket(url);
    expect(await outcome(stream)).toBe("open");
    const streamClose = closeOf(stream);
    const made = upgrades.made;

    await vi.advanceTimersByTimeAsync(IN_BETWEEN_STREAM_RETRY_MS);
    expect(upgrades.made).toBe(made + 1);
    // The trial failed: the stream stays, and the next wait is twice as long.
    expect(stream.readyState).toBe(1);
    expect(streamClose.close).toBeUndefined();
    await vi.advanceTimersByTimeAsync(2 * IN_BETWEEN_STREAM_RETRY_MS - 1);
    expect(upgrades.made).toBe(made + 1);
    await vi.advanceTimersByTimeAsync(1);
    expect(upgrades.made).toBe(made + 2);
    expect(stream.readyState).toBe(1);

    // A session that starts meanwhile stays on the stream, without a socket first.
    const other = new Socket(url);
    expect(await outcome(other)).toBe("open");
    expect(upgrades.made).toBe(made + 2);
    other.close();
    stream.close();
  });

  it("ends every stream to the endpoint once one tried socket gets through", async () => {
    vi.useFakeTimers();
    const url = "ws://two-clients.test/jazz/apps/a1/ws";
    vi.stubGlobal("fetch", backendThatUpgrades("two-clients.test", url, "r4"));
    vi.spyOn(console, "warn").mockImplementation(() => undefined);
    vi.spyOn(console, "info").mockImplementation(() => undefined);
    const upgrades = { mode: "fail" as "fail" | "hang" | "open", made: 0 };
    const Socket = httpStreamFallbackWebSocket(switchableNative(upgrades));
    for (let attempt = 1; attempt < UPGRADE_FAILURES_BEFORE_STREAM; attempt++) {
      expect(await outcome(new Socket(url))).toBe("closed");
    }
    const first = new Socket(url);
    expect(await outcome(first)).toBe("open");
    const second = new Socket(url);
    expect(await outcome(second)).toBe("open");
    const closes = [closeOf(first), closeOf(second)];
    upgrades.mode = "open";
    const made = upgrades.made;
    await vi.advanceTimersByTimeAsync(IN_BETWEEN_STREAM_RETRY_MS + SOCKET_OPEN_DEADLINE_MS);
    // One socket tried, for both.
    expect(upgrades.made).toBe(made + 1);
    expect(closes.map((seen) => seen.close?.code)).toEqual([1012, 1012]);
  });

  it("ends a stream that was still opening when a tried socket got through", async () => {
    vi.useFakeTimers();
    const url = "ws://opening-stream.test/jazz/apps/a1/ws";
    const streamUrl = streamUrlForSocketUrl(url);
    // The third stream's opening request hangs until the test lets it answer.
    let releaseThird!: () => void;
    let streamPosts = 0;
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
        const target = String(input);
        if (init?.method === "POST" && target === "http://opening-stream.test/jazz/apps/a1/ws") {
          return new Response("Upgrade to a WebSocket", { status: 426 });
        }
        if (init?.method === "POST" && target === streamUrl) {
          streamPosts += 1;
          if (streamPosts === 2) {
            await new Promise<void>((resolve) => (releaseThird = resolve));
          }
          return openStreamResponse(`r5-${streamPosts}`);
        }
        return new Response(null, { status: 404 });
      }),
    );
    vi.spyOn(console, "warn").mockImplementation(() => undefined);
    vi.spyOn(console, "info").mockImplementation(() => undefined);
    const upgrades = { mode: "fail" as "fail" | "hang" | "open", made: 0 };
    const Socket = httpStreamFallbackWebSocket(switchableNative(upgrades));
    for (let attempt = 1; attempt < UPGRADE_FAILURES_BEFORE_STREAM; attempt++) {
      expect(await outcome(new Socket(url))).toBe("closed");
    }
    const first = new Socket(url);
    expect(await outcome(first)).toBe("open");
    const firstClose = closeOf(first);

    // Just before the trial, another session starts; its stream is still
    // opening when the trial gets through.
    await vi.advanceTimersByTimeAsync(IN_BETWEEN_STREAM_RETRY_MS - 1);
    const late = new Socket(url);
    const lateOpened = outcome(late);
    const lateClose = closeOf(late);
    expect(streamPosts).toBe(2);
    upgrades.mode = "open";
    await vi.advanceTimersByTimeAsync(1 + SOCKET_OPEN_DEADLINE_MS);
    expect(firstClose.close?.code).toBe(1012);
    expect(lateClose.close).toBeUndefined();

    // Its stream opens, and ends at once, so it reconnects as a socket.
    releaseThird();
    expect(await lateOpened).toBe("open");
    await vi.advanceTimersByTimeAsync(0);
    expect(lateClose.close).toEqual({
      code: 1012,
      reason: "reconnect: WebSocket upgrades get through again",
    });
  });

  it("spreads the wait before a socket is tried, never past its length", async () => {
    vi.useFakeTimers();
    vi.mocked(Math.random).mockReturnValue(0.5);
    const shortenedBy = (wait: number) => Math.floor(0.5 * IN_BETWEEN_STREAM_RETRY_JITTER * wait);
    const url = "ws://jittered.test/jazz/apps/a1/ws";
    vi.stubGlobal("fetch", backendThatUpgrades("jittered.test", url, "r6"));
    vi.spyOn(console, "warn").mockImplementation(() => undefined);
    const upgrades = { mode: "fail" as "fail" | "hang" | "open", made: 0 };
    const Socket = httpStreamFallbackWebSocket(switchableNative(upgrades));
    for (let attempt = 1; attempt < UPGRADE_FAILURES_BEFORE_STREAM; attempt++) {
      expect(await outcome(new Socket(url))).toBe("closed");
    }
    const stream = new Socket(url);
    expect(await outcome(stream)).toBe("open");
    const made = upgrades.made;

    const first = IN_BETWEEN_STREAM_RETRY_MS - shortenedBy(IN_BETWEEN_STREAM_RETRY_MS);
    expect(first).toBeLessThan(IN_BETWEEN_STREAM_RETRY_MS);
    await vi.advanceTimersByTimeAsync(first - 1);
    expect(upgrades.made).toBe(made);
    await vi.advanceTimersByTimeAsync(1);
    expect(upgrades.made).toBe(made + 1);

    // The doubled wait is spread the same way.
    const second = 2 * IN_BETWEEN_STREAM_RETRY_MS;
    await vi.advanceTimersByTimeAsync(second - shortenedBy(second) - 1);
    expect(upgrades.made).toBe(made + 1);
    await vi.advanceTimersByTimeAsync(1);
    expect(upgrades.made).toBe(made + 2);
    stream.close();
  });

  it("keeps the stream for good where the backend says it can't upgrade", async () => {
    vi.useFakeTimers();
    const url = "ws://no-upgrades.test/jazz/apps/a1/ws";
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
        const target = String(input);
        if (init?.method === "POST" && target === "http://no-upgrades.test/jazz/apps/a1/ws") {
          return new Response("use the stream", { status: 426, headers: { "x-jazz-stream": "1" } });
        }
        if (init?.method === "POST" && target === streamUrlForSocketUrl(url)) {
          return openStreamResponse("r3");
        }
        return new Response(null, { status: 404 });
      }),
    );
    const upgrades = { mode: "fail" as "fail" | "hang" | "open", made: 0 };
    const Socket = httpStreamFallbackWebSocket(switchableNative(upgrades));
    const stream = new Socket(url);
    expect(await outcome(stream)).toBe("open");
    expect(upgrades.made).toBe(1);
    upgrades.mode = "open";
    await vi.advanceTimersByTimeAsync(4 * IN_BETWEEN_STREAM_RETRY_MS);
    // No socket tried: the backend's own word holds.
    expect(upgrades.made).toBe(1);
    expect(stream.readyState).toBe(1);
    const next = new Socket(url);
    expect(await outcome(next)).toBe("open");
    expect(upgrades.made).toBe(1);
    next.close();
    stream.close();
  });
});

describe("a send to a stream session this instance doesn't know", () => {
  it("ends the stream, so the client reopens it", async () => {
    vi.stubGlobal("fetch", (url: string, init: RequestInit) => {
      if (init.method === "DELETE") return Promise.resolve(new Response(null, { status: 404 }));
      if (url.endsWith("/stream")) return Promise.resolve(openStreamResponse("elsewhere"));
      return Promise.resolve(new Response("unknown stream session", { status: 404 }));
    });
    const socket = new HttpStreamSocket("ws://many-instances.test/apps/a/ws");
    const errors: unknown[] = [];
    socket.addEventListener("error", (event) => errors.push(event));
    expect(await outcome(socket)).toBe("open");
    const closed = new Promise<unknown>((resolve) => socket.addEventListener("close", resolve));
    socket.send("lands on another instance");
    await closed;
    expect(socket.readyState).toBe(3);
    expect(String(errors[0])).toMatch(/send refused \(404\)/);
  });
});
