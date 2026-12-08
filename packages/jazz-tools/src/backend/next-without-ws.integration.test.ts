import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { testApp } from "../testing/test-app.js";
import { createJazz, memory } from "./index.js";
import {
  STREAM_RECORD_CLOSE,
  STREAM_RECORD_MESSAGE,
  STREAM_RECORD_SESSION,
  StreamRecordReader,
  encodeStreamRecord,
} from "../runtime/native-runtime/http-stream-socket.js";

// #5055: next() on Vercel without the optional `ws` peer. Vercel's
// upgradeWebSocket() needs it, so every sync socket used to get a 500,
// logged only per request. Now createJazz says so once, at startup, and
// sockets get the HTTP stream marker, so clients switch to the stream.
vi.mock("ws", () => {
  throw Object.assign(new Error("Cannot find package 'ws' imported from jazz-tools"), {
    code: "ERR_MODULE_NOT_FOUND",
  });
});

// The invocation's deadline, as Vercel's getDeadline() tells it (unset: none).
const vercel = vi.hoisted(() => ({ deadline: undefined as number | undefined }));
vi.mock("@vercel/functions", () => ({
  getDeadline: () => (vercel.deadline === undefined ? undefined : new Date(vercel.deadline)),
  upgradeWebSocket: () => {
    throw new Error("not in these tests");
  },
}));

const app = testApp({ tables: { todos: { columns: { title: "string" } } } });
const permissions = { format: 1, tables: { todos: { read: "true" } } };

let previous: string | undefined;
beforeEach(() => {
  previous = process.env.VERCEL;
  process.env.VERCEL = "1";
});
afterEach(() => {
  vercel.deadline = undefined;
  if (previous === undefined) delete process.env.VERCEL;
  else process.env.VERCEL = previous;
  vi.restoreAllMocks();
});

it("answers sockets on Vercel with the HTTP stream marker when `ws` is missing, and says so once", async () => {
  const error = vi.spyOn(console, "error").mockImplementation(() => undefined);
  const jazz = await createJazz({ app, permissions, store: memory() }).ready();
  try {
    const socketUrl = `http://app.test/jazz/apps/${jazz.appId}/ws`;
    const { GET, POST } = jazz.next();

    // The upgrade itself, as Vercel hands it to the route.
    const upgrade = await GET(
      new Request(socketUrl, { headers: { upgrade: "websocket", connection: "Upgrade" } }),
    );
    expect(upgrade.status).toBe(426);
    expect(upgrade.headers.get("x-jazz-stream")).toBe("1");
    // The plain request a browser sends after its socket failed: the stream
    // at once, not "retry the socket".
    const probe = await POST(new Request(socketUrl, { method: "POST" }));
    expect(probe.status).toBe(426);
    expect(probe.headers.get("x-jazz-stream")).toBe("1");
    // The stream itself is served.
    const stream = await POST(
      new Request(`http://app.test/jazz/apps/${jazz.appId}/stream`, { method: "POST" }),
    );
    expect(stream.status).toBe(200);
    await stream.body?.cancel();

    // One clear error, naming the fix, however many sockets come.
    await GET(new Request(socketUrl, { headers: { upgrade: "websocket" } }));
    const logged = error.mock.calls.map((call) => call.join(" "));
    // (vitest wraps the mocked import's failure, so this reads "could not
    // load"; a package that isn't installed reads "needs the ws package:
    // npm install ws".)
    expect(logged.filter((line) => /the ws package/.test(line))).toEqual([
      expect.stringMatching(
        /^jazz: next\(\) on Vercel (needs|could not load) the ws package.*Without it, sync sockets can't open: clients sync over the HTTP stream instead\.$/s,
      ),
    ]);
  } finally {
    await jazz.close();
  }
});

it("tells a send to a stream session that ended why, not that it reached another instance", async () => {
  const jazz = await createJazz({ app, permissions, store: memory() }).ready();
  try {
    const { POST } = jazz.next();
    const streamUrl = `http://app.test/jazz/apps/${jazz.appId}/stream`;
    const opened = await POST(new Request(streamUrl, { method: "POST" }));
    const reader = opened.body!.getReader();
    const records = new StreamRecordReader();
    let session: { id: string; key: string } | undefined;
    while (!session) {
      const { value } = await reader.read();
      for (const record of records.push(value!)) {
        if (record.kind === STREAM_RECORD_SESSION)
          session = JSON.parse(new TextDecoder().decode(record.payload));
      }
    }
    const send = (key: string) =>
      POST(
        new Request(`${streamUrl}/${session!.id}`, {
          method: "POST",
          headers: { "x-jazz-stream-key": key },
          body: encodeStreamRecord(
            STREAM_RECORD_MESSAGE,
            new TextEncoder().encode("not a prelude"),
          ) as BodyInit,
        }),
      );
    // A prelude no one is admitted with ends the session (during its send).
    await send(session.key);
    const again = await send(session.key);
    expect(again.status).toBe(410);
    expect(await again.text()).toBe("stream session ended: not signed in");
    // Only to its own client.
    expect((await send("c29tZW9uZSBlbHNl")).status).toBe(403);
    // An id this instance never served is still "unknown".
    const unknown = await POST(
      new Request(`${streamUrl}/${crypto.randomUUID()}`, {
        method: "POST",
        body: new Uint8Array(),
      }),
    );
    expect(unknown.status).toBe(404);
    await reader.cancel();
  } finally {
    await jazz.close();
  }
});

it("ends a stream session with a close record shortly before the function's deadline", async () => {
  const jazz = await createJazz({ app, permissions, store: memory() }).ready();
  try {
    const { POST } = jazz.next();
    const streamUrl = `http://app.test/jazz/apps/${jazz.appId}/stream`;
    // A 3 s maxDuration: the quiet close comes 30% before (0.9 s), the
    // latest 10% before (0.3 s), as for a socket (closingBeforeDeadline).
    const openedAt = Date.now();
    vercel.deadline = openedAt + 3_000;
    const opened = await POST(new Request(streamUrl, { method: "POST" }));
    expect(opened.status).toBe(200);
    const reader = opened.body!.getReader();
    const records = new StreamRecordReader();
    const kinds: number[] = [];
    let close: { code: number; reason: string } | undefined;
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      for (const record of records.push(value!)) {
        kinds.push(record.kind);
        if (record.kind === STREAM_RECORD_CLOSE)
          close = JSON.parse(new TextDecoder().decode(record.payload));
      }
    }
    const closedAt = Date.now();
    // The response ended on its own, before Vercel would cut it off.
    expect(kinds).toEqual([STREAM_RECORD_SESSION, STREAM_RECORD_CLOSE]);
    expect(close).toEqual({ code: 1012, reason: "reconnect: the function reaches its deadline" });
    expect(closedAt).toBeLessThan(vercel.deadline);
    expect(closedAt - openedAt).toBeGreaterThanOrEqual(2_000);
  } finally {
    await jazz.close();
  }
});

it("doesn't end a stream session before the deadline while a send is in progress", async () => {
  const jazz = await createJazz({ app, permissions, store: memory() }).ready();
  try {
    const { POST } = jazz.next();
    const streamUrl = `http://app.test/jazz/apps/${jazz.appId}/stream`;
    // A 6 s maxDuration: quiet moments count from 1.8 s before, the latest
    // close is 0.6 s before.
    const openedAt = Date.now();
    vercel.deadline = openedAt + 6_000;
    const opened = await POST(new Request(streamUrl, { method: "POST" }));
    const reader = opened.body!.getReader();
    const records = new StreamRecordReader();
    let session: { id: string; key: string } | undefined;
    let closedAt: number | undefined;
    const reading = (async () => {
      for (;;) {
        const { done, value } = await reader.read();
        if (done) return;
        for (const record of records.push(value!)) {
          if (record.kind === STREAM_RECORD_SESSION)
            session = JSON.parse(new TextDecoder().decode(record.payload));
          if (record.kind === STREAM_RECORD_CLOSE) closedAt = Date.now();
        }
      }
    })();
    while (!session) await new Promise((resolve) => setTimeout(resolve, 10));
    // A send whose body comes slowly: it lasts from before the window into
    // it, with nothing passing either way for much longer than counts as quiet.
    let finishBody!: () => void;
    const body = new ReadableStream<Uint8Array>({
      start(controller) {
        finishBody = () => controller.close();
      },
    });
    const sending = POST(
      new Request(`${streamUrl}/${session.id}`, {
        method: "POST",
        headers: { "x-jazz-stream-key": session.key },
        body,
        duplex: "half",
      } as RequestInit),
    );
    await new Promise((resolve) => setTimeout(resolve, openedAt + 4_900 - Date.now()));
    // Not ended partway through the send.
    expect(closedAt).toBeUndefined();
    finishBody();
    const sent = await sending;
    const sentAt = Date.now();
    expect(sent.status).toBe(204);
    await reading;
    // It ends after the send, still before the deadline.
    expect(closedAt).toBeGreaterThanOrEqual(sentAt);
    expect(closedAt).toBeLessThan(vercel.deadline);
  } finally {
    await jazz.close();
  }
});

it("keeps a stream session open where the host tells no deadline", async () => {
  const jazz = await createJazz({ app, permissions, store: memory() }).ready();
  try {
    const { POST } = jazz.next();
    const opened = await POST(
      new Request(`http://app.test/jazz/apps/${jazz.appId}/stream`, { method: "POST" }),
    );
    const reader = opened.body!.getReader();
    const records = new StreamRecordReader();
    const kinds: number[] = [];
    const reading = (async () => {
      for (;;) {
        const { done, value } = await reader.read();
        if (done) return;
        for (const record of records.push(value!)) kinds.push(record.kind);
      }
    })();
    await new Promise((resolve) => setTimeout(resolve, 1_500));
    expect(kinds).toEqual([STREAM_RECORD_SESSION]);
    await reader.cancel();
    await reading.catch(() => undefined);
  } finally {
    await jazz.close();
  }
});
