import { Buffer } from "node:buffer";
import { readFileSync } from "node:fs";
import { describe, expect, expectTypeOf, it, vi } from "vitest";
import type { BrowserWebSocket, WireError } from "./websocket.js";
import { PostcardReader, PostcardWriter } from "./native-codec.js";
import {
  CLIENT_WIRE_FEATURES,
  REAUTHENTICATE_WIRE_MESSAGE_PREFIX,
  isReauthenticateWireError,
  FEATURE_EARLY_ACCEPT,
  FEATURE_HEARTBEAT,
  FEATURE_TYPED_ERROR_REASON,
  FEATURE_PAYLOAD_ZSTD,
  FEATURE_SPECIALISED_INDEXES,
  CORE_BUSY_TIMEOUT_MS,
  HANDSHAKE_TIMEOUT_MS,
  HEARTBEAT_SILENCE_MS,
  SUSPENDED_SILENCE_MS,
  MAX_WIRE_PROTOCOL_VERSION,
  MIN_WIRE_PROTOCOL_VERSION,
  WIRE_PROTOCOL_VERSION,
  WebSocketCarrier,
  decodeWireError,
  decodeWebSocketFrameBatch,
  webSocketUrl,
  encodeWireClientHello,
  encodeWebSocketPrelude,
  encodeWebSocketFrameBatch,
  isEarlyCoreMessage,
  isWireHello,
  isWireError,
  isSocketDropWireError,
  peerIdentityForWebSocketAuth,
  policyClaimsForAdmittedWebSocket,
} from "./websocket.js";

function authorBytes(issuer: string, subject: string): Uint8Array {
  return new TextEncoder().encode(JSON.stringify([issuer, subject]));
}

describe("admitted websocket policy claims", () => {
  const token = (payload: Record<string, unknown>) =>
    `header.${Buffer.from(JSON.stringify(payload)).toString("base64url")}.signature`;

  it("uses the same provider projection and credential precedence as session admission", () => {
    const jwt_token = token({
      iss: "https://issuer.example",
      sub: "alice",
      iat: 1,
      exp: 2,
      aud: "app",
      role: "reader",
      metadata: { enabled: true },
    });
    expect(
      policyClaimsForAdmittedWebSocket(
        JSON.stringify({ jwt_token, backend_session: { claims: { role: "wrong" } } }),
      ),
    ).toEqual({ role: "reader", metadata: { enabled: true } });
    expect(
      policyClaimsForAdmittedWebSocket(
        JSON.stringify({
          jwt_token,
          backend_secret: "synthetic",
          backend_session: { claims: { role: "editor" } },
        }),
      ),
    ).toEqual({ role: "editor" });
    expect(
      policyClaimsForAdmittedWebSocket(JSON.stringify({ jwt_token, admin_secret: "synthetic" })),
    ).toEqual({});
  });

  it("omits reserved proof material without inventing a provider authMode", () => {
    expect(
      policyClaimsForAdmittedWebSocket(
        JSON.stringify({
          jwt_token: token({
            iss: "urn:jazz:local-first",
            sub: "alice",
            jazz_pub_key: "proof",
            role: "reader",
          }),
        }),
      ),
    ).toEqual({ role: "reader" });
    expect(
      policyClaimsForAdmittedWebSocket(
        JSON.stringify({
          jwt_token: token({
            iss: "https://issuer.example",
            sub: "alice",
            authMode: "provider-owned",
          }),
        }),
      ),
    ).toEqual({ authMode: "provider-owned" });
  });
});

describe("websocket frame carrier", () => {
  it("offers SPEC 20 as bit 25, which nothing else uses", () => {
    expect(FEATURE_SPECIALISED_INDEXES).toBe(1 << 25);
    expect(CLIENT_WIRE_FEATURES & FEATURE_SPECIALISED_INDEXES).toBe(FEATURE_SPECIALISED_INDEXES);
    // The bits before it, as `wire.rs` numbers them.
    const taken = Array.from({ length: 22 }, (_, i) => i + 3).reduce(
      (bits, n) => bits | (1 << n),
      0,
    );
    expect(taken & FEATURE_SPECIALISED_INDEXES).toBe(0);
  });

  it("types close listeners with close event details", () => {
    type CloseListener = Parameters<BrowserWebSocket["addEventListener"]>[1];

    expectTypeOf<Parameters<CloseListener>[0]>().toEqualTypeOf<{
      code: number;
      reason: string;
    }>();
  });

  it("encodes a large frame among small ones whole, in order, and quickly", () => {
    const leaf = new Uint8Array(1_000_000);
    for (let i = 0; i < leaf.length; i += 1) leaf[i] = (i * 31) & 0xff;
    const frames = [Uint8Array.from([1, 2, 3]), leaf, Uint8Array.from([4, 5])];
    const batch = encodeWebSocketFrameBatch(frames);
    leaf[0] = 99; // the batch holds its own copy
    const decoded = decodeWebSocketFrameBatch(batch);
    expect(decoded.map((frame) => frame.byteLength)).toEqual([3, 1_000_000, 2]);
    expect(decoded[1]![0]).toBe(0);
    expect(Buffer.from(decoded[1]!.subarray(1)).equals(Buffer.from(leaf.subarray(1)))).toBe(true);
    expect([...decoded[2]!]).toEqual([4, 5]);
    // A large value used to be pushed byte by byte: ~80 ms per MB on the
    // event loop, over a second for these 16 MB. The bound leaves room for
    // a busy runner.
    const large = new Uint8Array(16_000_000);
    const started = performance.now();
    const timed = new PostcardWriter();
    timed.bytes(large);
    const encoded = timed.finish();
    const took = performance.now() - started;
    expect(encoded.byteLength).toBeGreaterThan(16_000_000);
    expect(took).toBeLessThan(500);

    // A Node Buffer is copied too, not shared.
    const buffer = Buffer.alloc(1024, 7);
    const fromBuffer = encodeWebSocketFrameBatch([buffer]);
    buffer[0] = 99;
    expect(decodeWebSocketFrameBatch(fromBuffer)[0]![0]).toBe(7);

    // Scalars and short strings around a large value keep their order.
    const writer = new PostcardWriter();
    writer.u64(7);
    writer.string("short");
    writer.bytes(leaf);
    writer.bool(true);
    const reader = new PostcardReader(writer.finish());
    expect(reader.u64()).toBe(7);
    expect(reader.string()).toBe("short");
    expect(reader.bytes().byteLength).toBe(leaf.length);
    expect(reader.bool()).toBe(true);
    expect(reader.done()).toBe(true);
  });

  it("encodes websocket messages as postcard batches of encoded frames", () => {
    const frames = [Uint8Array.from([1, 2, 3]), Uint8Array.from([4, 5])];

    const decoded = decodeWebSocketFrameBatch(encodeWebSocketFrameBatch(frames));

    expect(decoded.map((frame) => [...frame])).toEqual([
      [1, 2, 3],
      [4, 5],
    ]);

    const suffixed = Uint8Array.from([...encodeWebSocketFrameBatch(frames), 0]);
    expect(new PostcardReader(suffixed).readVec((reader) => reader.bytes())).toHaveLength(2);
    expect(() => decodeWebSocketFrameBatch(suffixed)).toThrow(
      "websocket frame batch has trailing postcard bytes",
    );
  });

  it("bounds and canonicalizes inbound websocket batches before retaining frames", () => {
    expect(() => encodeWebSocketFrameBatch([])).toThrow(
      "websocket frame batch exceeds frame-count limit of 4096",
    );
    expect(() =>
      encodeWebSocketFrameBatch(Array.from({ length: 4097 }, () => new Uint8Array())),
    ).toThrow("websocket frame batch exceeds frame-count limit of 4096");

    // The count is intentionally not followed by any elements: this proves
    // the carrier rejects it before an attacker-declared frame array is made.
    expect(() => decodeWebSocketFrameBatch(Uint8Array.of(0x81, 0x20))).toThrow(
      "websocket frame batch exceeds frame-count limit of 4096",
    );
    expect(() => decodeWebSocketFrameBatch(Uint8Array.of(0))).toThrow(
      "websocket frame batch exceeds frame-count limit of 4096",
    );
    expect(() => decodeWebSocketFrameBatch(Uint8Array.of(0x81, 0, 1, 0x42))).toThrow(
      "postcard u64 is not minimally encoded",
    );
    expect(() => decodeWebSocketFrameBatch(Uint8Array.of(1, 0x81, 0, 0x42))).toThrow(
      "postcard u64 is not minimally encoded",
    );
    expect(() => decodeWebSocketFrameBatch(Uint8Array.of(1, 2, 0x42))).toThrow(
      "postcard bytes overflow",
    );

    // 2 MiB + 1, encoded in postcard's canonical varint form.
    expect(() => decodeWebSocketFrameBatch(Uint8Array.of(1, 0x81, 0x80, 0x80, 1))).toThrow(
      "websocket frame exceeds maximum length of 2097152 bytes",
    );

    const largestSingleton = new Uint8Array(2 * 1024 * 1024 - 4);
    const exactCarrier = encodeWebSocketFrameBatch([largestSingleton]);
    expect(exactCarrier.byteLength).toBe(2 * 1024 * 1024);
    const decoded = decodeWebSocketFrameBatch(exactCarrier);
    expect(decoded).toHaveLength(1);
    // Compare every byte without asking the general deep-equality matcher to
    // walk two million indexed properties under a busy full-suite worker pool.
    expect(Buffer.from(decoded[0]!).equals(Buffer.from(largestSingleton))).toBe(true);

    const rawLimit = new Uint8Array(2 * 1024 * 1024);
    expect(() => encodeWebSocketFrameBatch([rawLimit])).toThrow(
      "websocket frame batch exceeds maximum length of 2097152 bytes",
    );
    expect(() => encodeWebSocketFrameBatch([Uint8Array.of(0x11), rawLimit])).toThrow(
      "websocket frame batch exceeds maximum length of 2097152 bytes",
    );
  });

  // This is intentionally transport-level: the public Db API cannot expose
  // individual WebSocket message boundaries, which are the limit being kept.
  it("splits a burst of wire frames into server-sized websocket messages", async () => {
    let socket: RecordingWebSocket | undefined;
    const carrier = new WebSocketCarrier({
      endpointUrl: "ws://127.0.0.1:4200/apps/app-a/ws",
      peerIdentity: new Uint8Array(16),
      onFrame: () => {},
      WebSocket: class extends RecordingWebSocket {
        constructor(url: string) {
          super(url, (created) => {
            socket = created;
          });
        }
      },
    });

    await carrier.ready();
    socket!.sent.length = 0;
    const frames = [0x11, 0x22, 0x33].map((sentinel) => {
      const frame = new Uint8Array(600_000);
      frame[0] = sentinel;
      frame[frame.byteLength - 1] = sentinel ^ 0xff;
      return frame;
    });
    await carrier.sendBatch(frames);

    const batches = socket!.sent.filter(
      (message): message is Uint8Array => message instanceof Uint8Array,
    );
    expect(batches).toHaveLength(3);
    expect(batches.every((batch) => batch.byteLength <= 1 << 20)).toBe(true);
    const decoded = batches.flatMap((batch) => decodeWebSocketFrameBatch(batch));
    expect(decoded).toHaveLength(frames.length);
    for (const [index, frame] of frames.entries()) {
      expect(bytesEqual(decoded[index]!, frame)).toBe(true);
    }
  });

  it("uses app-scoped websocket URLs without identity query parameters", () => {
    expect(webSocketUrl("http://127.0.0.1:4200", "app-a")).toBe(
      "ws://127.0.0.1:4200/apps/app-a/ws",
    );
  });

  it("encodes the websocket auth prelude as the server AuthHandshake shape", () => {
    expect(
      JSON.parse(
        encodeWebSocketPrelude('{"admin_secret":"s"}', authorBytes("urn:jazz:system", "system")),
      ),
    ).toEqual({
      peer_identity: '["urn:jazz:system","system"]',
      auth: { sub: "system", admin_secret: "s" },
      sub: "system",
      admin_secret: "s",
    });
  });

  it("matches the shared websocket prelude v1 fixture", () => {
    const fixture = JSON.parse(
      readFileSync(
        new URL("../../../../../crates/jazz/fixtures/websocket_prelude_v1.json", import.meta.url),
        "utf8",
      ),
    ) as {
      fixtures: Array<{
        name: string;
        writer: string;
        peer_identity: string;
        auth_json?: string;
        requested_link: string;
        json: string;
      }>;
    };

    for (const entry of fixture.fixtures.filter(
      (candidate) => candidate.writer === "typescript-native-runtime",
    )) {
      expect(
        encodeWebSocketPrelude(
          entry.auth_json!,
          new TextEncoder().encode(entry.peer_identity),
          entry.requested_link === "scope_isolated_client_relay"
            ? "scope_isolated_client_relay"
            : undefined,
        ),
      ).toBe(entry.json);
    }
  });

  it("uses the JWT subject for the websocket auth prelude when present", () => {
    const token = `header.${btoa(JSON.stringify({ iss: "https://issuer.example", sub: "user-123" }))}.sig`;

    expect(
      JSON.parse(
        encodeWebSocketPrelude(
          JSON.stringify({ jwt_token: token }),
          authorBytes("https://issuer.example", "user-123"),
        ),
      ),
    ).toEqual({
      peer_identity: '["https://issuer.example","user-123"]',
      auth: { sub: "user-123", jwt_token: token },
      sub: "user-123",
      jwt_token: token,
    });
  });

  it("derives websocket peer identity from the full canonical session author", () => {
    const jwt = (issuer: string) =>
      `header.${btoa(JSON.stringify({ iss: issuer, sub: "same-provider-subject" }))}.signature`;
    const fallback = new TextEncoder().encode('["https://jazz.test","cache"]');

    const issuerA = new TextDecoder().decode(
      peerIdentityForWebSocketAuth(
        JSON.stringify({ jwt_token: jwt("https://issuer-a.example") }),
        fallback,
      ),
    );
    const issuerB = new TextDecoder().decode(
      peerIdentityForWebSocketAuth(
        JSON.stringify({ jwt_token: jwt("https://issuer-b.example") }),
        fallback,
      ),
    );

    expect(issuerA).toBe('["https://issuer-a.example","same-provider-subject"]');
    expect(issuerB).toBe('["https://issuer-b.example","same-provider-subject"]');
    expect(issuerA).not.toBe(issuerB);
  });

  it("retains the account on matching JWT refresh and rejects another acting identity", () => {
    const author = '["00000000-0000-0000-0000-000000000001","https://issuer.example","alice"]';
    const identity = new TextEncoder().encode(author);
    const auth = (sub: string) =>
      JSON.stringify({
        jwt_token: `header.${btoa(JSON.stringify({ iss: "https://issuer.example", sub }))}.signature`,
      });
    expect(peerIdentityForWebSocketAuth(auth("alice"), identity)).toEqual(identity);
    expect(JSON.parse(encodeWebSocketPrelude(auth("alice"), identity)).peer_identity).toBe(author);
    expect(() => peerIdentityForWebSocketAuth(auth("bob"), identity)).toThrow(
      "context account identity",
    );
  });

  it("preserves verified external JWT issuer and subject bytes exactly", () => {
    const fallback = new TextEncoder().encode('["https://jazz.test","cache"]');
    const jwt = (iss: string) =>
      `header.${btoa(JSON.stringify({ iss, sub: " provider-subject " }))}.signature`;

    const normalized = new TextDecoder().decode(
      peerIdentityForWebSocketAuth(
        JSON.stringify({ jwt_token: jwt(" https://issuer.example ") }),
        fallback,
      ),
    );
    expect(normalized).toBe('[" https://issuer.example "," provider-subject "]');

    // The server rejects a verified external token whose issuer is ASCII-blank.
    // Keep the client sessionless instead of fabricating an
    // author that would only self-reject at WebSocket admission.
    expect(peerIdentityForWebSocketAuth(JSON.stringify({ jwt_token: jwt(" \t ") }), fallback)).toBe(
      fallback,
    );
  });

  it("derives impersonated websocket peer identity from the complete backend session", () => {
    const fallback = new TextEncoder().encode('["https://jazz.test","cache"]');
    const actual = new TextDecoder().decode(
      peerIdentityForWebSocketAuth(
        JSON.stringify({
          backend_secret: "not inspected by the client",
          backend_session: {
            issuer: "https://issuer.example",
            user_id: "provider-subject",
          },
        }),
        fallback,
      ),
    );

    expect(actual).toBe('["https://issuer.example","provider-subject"]');
  });

  it("uses SYSTEM as the wire identity for a credential-only backend open", () => {
    const fallback = new TextEncoder().encode('["https://jazz.test","backend-cache"]');

    const actual = new TextDecoder().decode(
      peerIdentityForWebSocketAuth(
        JSON.stringify({ backend_secret: "not inspected by the client" }),
        fallback,
      ),
    );

    expect(actual).toBe('["urn:jazz:system","system"]');
  });

  it("ignores an incidental bearer token for a credential-only backend open", () => {
    const fallback = new TextEncoder().encode('["https://jazz.test","backend-cache"]');
    const jwt = `header.${btoa(
      JSON.stringify({ iss: "https://issuer.example", sub: "user-123" }),
    )}.signature`;

    const actual = new TextDecoder().decode(
      peerIdentityForWebSocketAuth(
        JSON.stringify({ backend_secret: "not inspected by the client", jwt_token: jwt }),
        fallback,
      ),
    );

    expect(actual).toBe('["urn:jazz:system","system"]');
  });

  it("matches the server's backend-session precedence over a simultaneous bearer token", () => {
    const fallback = new TextEncoder().encode('["https://jazz.test","cache"]');
    const jwt = `header.${btoa(
      JSON.stringify({ iss: "https://bearer.example", sub: "bearer-subject" }),
    )}.signature`;
    const actual = new TextDecoder().decode(
      peerIdentityForWebSocketAuth(
        JSON.stringify({
          jwt_token: jwt,
          backend_secret: "not inspected by the client",
          backend_session: {
            issuer: "https://backend.example",
            user_id: "backend-subject",
          },
        }),
        fallback,
      ),
    );

    expect(actual).toBe('["https://backend.example","backend-subject"]');
  });

  it("uses SYSTEM for sessionless admin websocket links despite accompanying credentials", () => {
    const fallback = new TextEncoder().encode('["https://jazz.test","admin-cache"]');
    const system = authorBytes("urn:jazz:system", "system");
    const validJwt = `header.${btoa(
      JSON.stringify({ iss: "https://issuer.example", sub: "provider-subject" }),
    )}.signature`;

    for (const jwt_token of [validJwt, "forged.token.payload", "malformed-token"]) {
      expect(
        peerIdentityForWebSocketAuth(
          JSON.stringify({ admin_secret: "not inspected by the client", jwt_token }),
          fallback,
        ),
      ).toEqual(system);
    }

    expect(
      peerIdentityForWebSocketAuth(
        JSON.stringify({
          admin_secret: "not inspected by the client",
          backend_secret: "not inspected by the client",
          backend_session: {
            issuer: "https://backend.example",
            user_id: "backend-subject",
          },
        }),
        fallback,
      ),
    ).toEqual(system);
  });

  it("uses validated fallback subjects over whitespace raw auth subjects in both handshake shapes", () => {
    const jwt = `header.${btoa(JSON.stringify({ sub: "jwt-user" }))}.sig`;
    const cases = [
      { auth: { sub: " \t ", jwt_token: jwt }, expected: "jwt-user" },
      {
        auth: {
          sub: " \t ",
          backend_session: {
            issuer: "https://issuer.example",
            user_id: "backend-user",
          },
        },
        expected: "backend-user",
      },
    ];

    for (const { auth, expected } of cases) {
      const prelude = JSON.parse(encodeWebSocketPrelude(JSON.stringify(auth), Uint8Array.of(1)));
      expect(prelude.sub).toBe(expected);
      expect(prelude.auth.sub).toBe(expected);
    }
  });

  it("offers the encryption stage feature, bit 18 as in the Rust wire", () => {
    // Without it the core never tells a browser its encryption stage, so the
    // browser reads "accept" and never moves its account to post-quantum keys.
    expect(CLIENT_WIRE_FEATURES & (1 << 18)).toBe(1 << 18);
  });

  it("encodes the client wire hello as a websocket-negotiation frame", () => {
    const hello = encodeWireClientHello();
    const reader = new PostcardReader(hello);

    expect(isWireHello(hello)).toBe(true);
    expect(reader.u64()).toBe(0);
    expect(reader.u64()).toBe(MIN_WIRE_PROTOCOL_VERSION);
    expect(reader.u64()).toBe(MAX_WIRE_PROTOCOL_VERSION);
    expect(reader.u64()).toBe(CLIENT_WIRE_FEATURES);
    expect(reader.u64()).toBe(0);
    expect(reader.option((authority) => authority.bytes(false))).toBeUndefined();

    const suffixed = Uint8Array.from([...hello, 0]);
    expect(new PostcardReader(suffixed).u64()).toBe(0);
    expect(() => isWireHello(suffixed)).toThrow("WireFrame::Hello has trailing postcard bytes");
  });

  it("rejects a server codec that this native artifact did not advertise", async () => {
    const localFeatures = CLIENT_WIRE_FEATURES & ~FEATURE_PAYLOAD_ZSTD;
    const { carrier, socket } = carrierForTest({ features: localFeatures });
    socket.emitMessage(
      encodeWebSocketFrameBatch([
        encodeServerHello(1n, WIRE_PROTOCOL_VERSION, { features: CLIENT_WIRE_FEATURES }),
      ]),
    );
    await expect(carrier.ready()).rejects.toThrow("server accepted unsupported wire features 0x10");
    expect(socket.closed).toBe(true);
  });

  it("decodes exact Rust-produced Hello frames and rejects only true suffixes", async () => {
    const manifest = rustWireHelloFixtureManifest();

    for (const fixture of manifest.fixtures) {
      const frame = hexToBytes(fixture.frame_hex);
      expect(isWireHello(frame), fixture.name).toBe(true);
      expect(() => isWireHello(Uint8Array.from([...frame, 0])), fixture.name).toThrow(
        "WireFrame::Hello has trailing postcard bytes",
      );

      if (fixture.role !== 1) continue;
      let socket: MessageWebSocket | undefined;
      const carrier = new WebSocketCarrier({
        endpointUrl: "ws://127.0.0.1:4200/apps/app-a/ws",
        peerIdentity: new Uint8Array(16),
        onFrame: () => {},
        WebSocket: class extends MessageWebSocket {
          constructor(url: string) {
            super(url, (created) => {
              socket = created;
            });
          }
        },
      });
      socket!.emitMessage(encodeWebSocketFrameBatch([frame]));
      const negotiated = await carrier.ready();
      expect(negotiated.features, fixture.name).toBe(fixture.features);
      expect(negotiated.authority?.node, fixture.name).toEqual(
        fixture.authority_node_hex ? hexToBytes(fixture.authority_node_hex) : undefined,
      );
      expect(negotiated.authority?.epoch, fixture.name).toBe(
        fixture.authority_epoch === null ? undefined : BigInt(fixture.authority_epoch),
      );
      carrier.close();
    }
  });

  it("rejects malformed authority UUID lengths and unsupported u64 feature bits", async () => {
    const cases: Array<{ name: string; frame: Uint8Array; error: string }> = [
      {
        name: "15-byte authority UUID",
        frame: encodeServerHello(1n, WIRE_PROTOCOL_VERSION, {
          authorityNode: new Uint8Array(15),
        }),
        error: "WireHello.authority.node must be exactly 16 bytes, got 15",
      },
      {
        name: "17-byte authority UUID",
        frame: encodeServerHello(1n, WIRE_PROTOCOL_VERSION, {
          authorityNode: new Uint8Array(17),
        }),
        error: "WireHello.authority.node must be exactly 16 bytes, got 17",
      },
      {
        name: "unsupported low feature bit",
        frame: encodeServerHello(1n, WIRE_PROTOCOL_VERSION, { features: 1n << 1n }),
        error: "server accepted unsupported wire features 0x2",
      },
      {
        name: "unsupported bit 32",
        frame: encodeServerHello(1n, WIRE_PROTOCOL_VERSION, { features: 1n << 32n }),
        error: "server accepted unsupported wire features 0x100000000",
      },
      {
        name: "unsupported high feature bit",
        frame: encodeServerHello(1n, WIRE_PROTOCOL_VERSION, { features: 1n << 63n }),
        error: "server accepted unsupported wire features 0x8000000000000000",
      },
    ];

    for (const testCase of cases) {
      const { carrier, socket } = carrierForTest();
      socket.emitMessage(encodeWebSocketFrameBatch([testCase.frame]));
      await expect(carrier.ready(), testCase.name).rejects.toThrow(testCase.error);
      expect(socket.closed, testCase.name).toBe(true);
    }
  });

  it("accepts supported feature masks without losing u64 validation", async () => {
    for (const features of [0n, BigInt(CLIENT_WIRE_FEATURES)]) {
      const { carrier, socket } = carrierForTest();
      socket.emitMessage(
        encodeWebSocketFrameBatch([encodeServerHello(1n, WIRE_PROTOCOL_VERSION, { features })]),
      );
      await expect(carrier.ready()).resolves.toMatchObject({ features: Number(features) });
      carrier.close();
    }
  });

  it("accepts the exact v6 Core advertisement for current and historical support", async () => {
    expect(WIRE_PROTOCOL_VERSION).toBe(6);
    const { carrier, socket } = carrierForTest();
    socket.emitMessage(encodeWebSocketFrameBatch([encodeServerHello(1n, 6)]));
    await expect(carrier.ready()).resolves.toBeDefined();
    carrier.close();
  });

  it("rejects non-exact server wire-version advertisements before payload decode", async () => {
    for (const [minProtocolVersion, maxProtocolVersion] of [
      [0, 1],
      [1, 2],
      [2, 2],
      [2, 3],
      [3, 3],
      [3, 4],
      [3, 15],
      [4, 4],
      [4, 5],
      [5, 5],
      [5, 6],
      [4, 15],
      [5, 15],
      [6, 15],
      [1, 15],
      [12, 12],
    ]) {
      const { carrier, socket } = carrierForTest();
      socket.emitMessage(
        encodeWebSocketFrameBatch([
          encodeServerHello(1n, WIRE_PROTOCOL_VERSION, {
            minProtocolVersion,
            maxProtocolVersion,
          }),
        ]),
      );

      await expect(carrier.ready()).rejects.toThrow(
        `server must advertise exactly wire protocol ${WIRE_PROTOCOL_VERSION}, got ${minProtocolVersion}..=${maxProtocolVersion}`,
      );
      expect(socket.closed).toBe(true);
    }
  });

  it("reports a later-version server Hello as a version mismatch, whatever its body (#2468)", async () => {
    // Only the tag and version range are shared across wire versions. A later
    // server may lay out the rest of its Hello differently.
    const next = WIRE_PROTOCOL_VERSION + 1;
    const writer = new PostcardWriter();
    writer.u64(0); // WireFrame::Hello
    writer.u64(next);
    writer.u64(next);
    writer.u64(0x7f); // a body this version cannot parse
    writer.u64(0x3fff);
    writer.u64(42);
    const laterHello = writer.finish();

    expect(isWireHello(laterHello)).toBe(true);
    const { carrier, socket } = carrierForTest();
    socket.emitMessage(encodeWebSocketFrameBatch([laterHello]));
    await expect(carrier.ready()).rejects.toThrow(
      `server must advertise exactly wire protocol ${WIRE_PROTOCOL_VERSION}, got ${next}..=${next}`,
    );
    expect(socket.closed).toBe(true);
  });

  it("sends an authority-unbound hello first on every reconnect", async () => {
    const sockets: RecordingWebSocket[] = [];
    const peerIdentity = Uint8Array.from({ length: 16 }, (_, index) => index + 1);
    const WebSocket = class extends RecordingWebSocket {
      constructor(url: string) {
        super(url, (socket) => sockets.push(socket));
      }
    };

    const first = new WebSocketCarrier({
      endpointUrl: "ws://127.0.0.1:4200/apps/app-a/ws",
      peerIdentity,
      onFrame: () => {},
      WebSocket,
    });
    await first.ready();
    first.close();
    const second = new WebSocketCarrier({
      endpointUrl: "ws://127.0.0.1:4200/apps/app-a/ws",
      peerIdentity,
      onFrame: () => {},
      WebSocket,
    });
    await second.ready();

    const hello = (socket: RecordingWebSocket) => {
      expect(socket.sent[0]).toEqual(encodeWebSocketPrelude("{}", peerIdentity));
      const frame = decodeWebSocketFrameBatch(socket.sent[1] as Uint8Array)[0]!;
      const reader = new PostcardReader(frame);
      expect(reader.u64()).toBe(0);
      reader.u64();
      reader.u64();
      reader.u64();
      reader.u64();
      return reader.option((authority) => authority.bytes(false));
    };
    expect(hello(sockets[0]!)).toBeUndefined();
    expect(hello(sockets[1]!)).toBeUndefined();
    const firstNegotiation = await first.ready();
    const secondNegotiation = await second.ready();
    expect(firstNegotiation.authority?.node).toEqual(Uint8Array.from({ length: 16 }, () => 0x5e));
    expect(secondNegotiation.authority?.epoch).toBeGreaterThan(
      firstNegotiation.authority?.epoch ?? 0n,
    );
  });

  it("preserves full u64 server authority epochs across stale/current hellos", async () => {
    const staleEpoch = 9_007_199_254_740_993n;
    const currentEpoch = staleEpoch + 1n;
    const sockets: MessageWebSocket[] = [];
    const WebSocket = class extends MessageWebSocket {
      constructor(url: string) {
        super(url);
        sockets.push(this);
      }
    };
    const stale = new WebSocketCarrier({
      endpointUrl: "ws://127.0.0.1:4200/apps/app-a/ws",
      peerIdentity: new Uint8Array(16),
      onFrame: () => {},
      WebSocket,
    });
    sockets[0]!.emitMessage(encodeWebSocketFrameBatch([encodeServerHello(staleEpoch)]));
    const current = new WebSocketCarrier({
      endpointUrl: "ws://127.0.0.1:4200/apps/app-a/ws",
      peerIdentity: new Uint8Array(16),
      onFrame: () => {},
      WebSocket,
    });
    sockets[1]!.emitMessage(encodeWebSocketFrameBatch([encodeServerHello(currentEpoch)]));

    const staleNegotiation = await stale.ready();
    const currentNegotiation = await current.ready();

    expect(staleNegotiation.authority?.epoch).toBe(staleEpoch);
    expect(currentNegotiation.authority?.epoch).toBe(currentEpoch);
    expect(currentNegotiation.authority!.epoch > staleNegotiation.authority!.epoch).toBe(true);

    const writer = new PostcardWriter();
    writer.u64(staleEpoch);
    const encodedEpoch = writer.finish();
    expect(new PostcardReader(encodedEpoch).u64BigInt()).toBe(staleEpoch);
    expect(() => new PostcardReader(encodedEpoch).u64()).toThrow(
      "postcard u64 exceeds Number.MAX_SAFE_INTEGER",
    );
  });

  it("does not send or deliver semantic frames before the server hello", async () => {
    let socket: MessageWebSocket | undefined;
    const delivered: Uint8Array[] = [];
    const carrier = new WebSocketCarrier({
      endpointUrl: "ws://127.0.0.1:4200/apps/app-a/ws",
      peerIdentity: new Uint8Array(16),
      onFrame: (frame) => delivered.push(frame),
      WebSocket: class extends MessageWebSocket {
        constructor(url: string) {
          super(url, (created) => {
            socket = created;
          });
        }
      },
    });

    socket!.emitMessage(encodeWebSocketFrameBatch([Uint8Array.of(1, 6, 0, 0)]));
    await expect(carrier.ready()).rejects.toThrow("before server hello");
    await expect(carrier.send(Uint8Array.of(1))).rejects.toThrow("before server hello");
    expect(delivered).toEqual([]);
    expect(socket!.closed).toBe(true);
  });
  it("sends frames ahead right behind its hello, in order, in messages of their own", async () => {
    let socket: SilentRecordingWebSocket | undefined;
    const carrier = new WebSocketCarrier({
      endpointUrl: "ws://127.0.0.1:4200/apps/app-a/ws",
      peerIdentity: new Uint8Array(16),
      onFrame: () => {},
      WebSocket: class extends SilentRecordingWebSocket {
        constructor(url: string) {
          super(url, (created) => {
            socket = created;
          });
        }
      },
    });
    // Before the socket opened: queued behind the prelude and the hello.
    carrier.sendAhead([Uint8Array.of(4, 1)]);
    carrier.sendAhead([Uint8Array.of(4, 2), Uint8Array.of(4, 3)]);
    expect(socket!.sent).toEqual([]);
    await Promise.resolve();
    await Promise.resolve();
    // Opened, and the server has not said hello: still goes out at once.
    carrier.sendAhead([Uint8Array.of(4, 4)]);

    const [prelude, hello, ...ahead] = socket!.sent;
    expect(typeof prelude === "string" || prelude instanceof Uint8Array).toBe(true);
    // The hello's message holds the hello alone, as the server requires.
    const helloFrames = decodeWebSocketFrameBatch(hello as Uint8Array);
    expect(helloFrames).toHaveLength(1);
    expect(isWireHello(helloFrames[0]!)).toBe(true);
    expect(ahead.map((message) => decodeWebSocketFrameBatch(message as Uint8Array))).toEqual([
      [Uint8Array.of(4, 1)],
      [Uint8Array.of(4, 2), Uint8Array.of(4, 3)],
      [Uint8Array.of(4, 4)],
    ]);

    // Once negotiated, frames sent ahead still go out in the order sent.
    socket!.emitMessage(encodeWebSocketFrameBatch([encodeServerHello(1n)]));
    await carrier.ready();
    carrier.sendAhead([Uint8Array.of(4, 5)]);
    expect(decodeWebSocketFrameBatch(socket!.sent.at(-1) as Uint8Array)).toEqual([
      Uint8Array.of(4, 5),
    ]);
  });

  it("drops frames sent ahead once its hello is refused or it closes before sending one", async () => {
    let socket: SilentRecordingWebSocket | undefined;
    const errors: unknown[] = [];
    const carrier = new WebSocketCarrier({
      endpointUrl: "ws://127.0.0.1:4200/apps/app-a/ws",
      peerIdentity: new Uint8Array(16),
      onFrame: () => {},
      onError: (error) => errors.push(error),
      WebSocket: class extends SilentRecordingWebSocket {
        constructor(url: string) {
          super(url, (created) => {
            socket = created;
          });
        }
      },
    });
    carrier.sendAhead([Uint8Array.of(4, 1)]);
    await Promise.resolve();
    await Promise.resolve();
    expect(socket!.sent).toHaveLength(3);
    socket!.emitMessage(encodeWebSocketFrameBatch([encodeWireError(3, 1, "invalid token")]));
    await expect(carrier.ready()).rejects.toThrow("authentication failed before server hello");
    carrier.sendAhead([Uint8Array.of(4, 2)]);
    expect(socket!.sent).toHaveLength(3);
    expect(errors).toMatchObject([{ code: "auth_failed" }]);

    // Closed before the socket opened: nothing sent ahead goes out.
    let unopened: SilentRecordingWebSocket | undefined;
    const closing = new WebSocketCarrier({
      endpointUrl: "ws://127.0.0.1:4200/apps/app-a/ws",
      peerIdentity: new Uint8Array(16),
      onFrame: () => {},
      WebSocket: class extends SilentRecordingWebSocket {
        constructor(url: string) {
          super(url, (created) => {
            unopened = created;
          });
        }
      },
    });
    closing.sendAhead([Uint8Array.of(4, 1)]);
    closing.close();
    await Promise.resolve();
    await Promise.resolve();
    expect(unopened!.sent).toEqual([]);
    await expect(closing.ready()).rejects.toThrow();
  });

  it("rejects readiness when intentionally closed before server hello and ignores late socket events", async () => {
    vi.useFakeTimers();
    try {
      let socket: MessageWebSocket | undefined;
      const errors: unknown[] = [];
      const terminals: unknown[] = [];
      const carrier = new WebSocketCarrier({
        endpointUrl: "ws://127.0.0.1:4200/apps/app-a/ws",
        peerIdentity: new Uint8Array(16),
        onFrame: () => {},
        onError: (error) => errors.push(error),
        onTerminal: (error) => terminals.push(error),
        WebSocket: class extends MessageWebSocket {
          constructor(url: string) {
            super(url, (created) => {
              socket = created;
            });
          }
        },
      });

      const ready = carrier.ready();
      expect(carrier.ready()).toBe(ready);
      carrier.close();
      carrier.close();

      const readiness = Promise.race([
        ready.then(
          () => ({ kind: "resolved" as const }),
          (error) => ({ kind: "rejected" as const, error }),
        ),
        new Promise<{ kind: "timeout" }>((resolve) => {
          setTimeout(() => resolve({ kind: "timeout" }), 100);
        }),
      ]);
      await vi.advanceTimersByTimeAsync(100);
      const result = await readiness;
      expect(result.kind).toBe("rejected");
      if (result.kind === "rejected") {
        expect(result.error).toBeInstanceOf(Error);
      }

      socket!.emitError(new Error("late transport error"));
      socket!.emitClose({ code: 1000, reason: "intentional" });
      socket!.emitMessage(encodeWebSocketFrameBatch([encodeServerHello(1n)]));
      await Promise.resolve();

      expect(socket!.closeCalls).toBe(1);
      expect(socket!.closed).toBe(true);
      expect(errors).toEqual([]);
      expect(terminals).toEqual([]);
    } finally {
      vi.useRealTimers();
    }
  });

  it("surfaces an authentication failure before server hello without negotiating", async () => {
    let socket: MessageWebSocket | undefined;
    const frames: Uint8Array[] = [];
    const errors: unknown[] = [];
    const carrier = new WebSocketCarrier({
      endpointUrl: "ws://127.0.0.1:4200/apps/app-a/ws",
      peerIdentity: new Uint8Array(16),
      onFrame: (frame) => frames.push(frame),
      onError: (error) => errors.push(error),
      WebSocket: class extends MessageWebSocket {
        constructor(url: string) {
          super(url, (created) => {
            socket = created;
          });
        }
      },
    });

    socket!.emitMessage(encodeWebSocketFrameBatch([encodeWireError(3, 1, "invalid token")]));

    await expect(carrier.ready()).rejects.toThrow("authentication failed before server hello");
    socket!.emitMessage(encodeWebSocketFrameBatch([encodeServerHello(1n)]));
    socket!.emitMessage(encodeWebSocketFrameBatch([Uint8Array.of(1, 6, 0, 0)]));
    await Promise.resolve();

    expect(errors).toEqual([
      { code: "auth_failed", retry: "after_auth", message: "invalid token" },
    ]);
    expect(frames).toEqual([]);
    expect(socket!.closed).toBe(true);
  });

  it("surfaces terminal structured errors before server hello", async () => {
    let socket: MessageWebSocket | undefined;
    const errors: unknown[] = [];
    const carrier = new WebSocketCarrier({
      endpointUrl: "ws://127.0.0.1:4200/apps/app-a/ws",
      peerIdentity: new Uint8Array(16),
      onFrame: () => {},
      onError: (error) => errors.push(error),
      WebSocket: class extends MessageWebSocket {
        constructor(url: string) {
          super(url, (created) => {
            socket = created;
          });
        }
      },
    });

    socket!.emitMessage(
      encodeWebSocketFrameBatch([encodeWireError(5, 3, "conflicting commit unit")]),
    );

    await expect(carrier.ready()).rejects.toThrow(
      "websocket internal before server hello: conflicting commit unit",
    );
    expect(errors).toEqual([
      { code: "internal", retry: "later", message: "conflicting commit unit" },
    ]);
    expect(socket!.closed).toBe(true);
  });

  it("preserves a typed retryable not-ready error before server hello", async () => {
    let socket: MessageWebSocket | undefined;
    const errors: unknown[] = [];
    const carrier = new WebSocketCarrier({
      endpointUrl: "ws://127.0.0.1:4200/apps/app-a/ws",
      peerIdentity: new Uint8Array(16),
      onFrame: () => {},
      onError: (error) => errors.push(error),
      WebSocket: class extends MessageWebSocket {
        constructor(url: string) {
          super(url, (created) => {
            socket = created;
          });
        }
      },
    });

    socket!.emitMessage(
      encodeWebSocketFrameBatch([encodeWireError(6, 3, "catalogue bootstrapping")]),
    );

    await expect(carrier.ready()).rejects.toMatchObject({
      name: "PreHelloWireError",
      wireError: { code: "not_ready", retry: "later", message: "catalogue bootstrapping" },
    });
    expect(errors).toEqual([
      { code: "not_ready", retry: "later", message: "catalogue bootstrapping" },
    ]);
    expect(socket!.closed).toBe(true);
  });

  it("decodes structured wire error frames", () => {
    const encoded = encodeWireError(3, 1, "bad credentials");
    expect(isWireError(encoded)).toBe(true);
    expect(decodeWireError(encoded)).toEqual({
      code: "auth_failed",
      retry: "after_auth",
      message: "bad credentials",
    });

    // One byte after the message is the reason a server names to a client
    // that offered FEATURE_TYPED_ERROR_REASON (wire-error-reason-v1); any
    // byte past that is still trailing.
    const suffixed = Uint8Array.from([...encoded, 0, 0]);
    expect(new PostcardReader(suffixed).u64()).toBe(1);
    expect(() => isWireError(suffixed)).toThrow("WireFrame::Error has trailing postcard bytes");
    expect(() => decodeWireError(suffixed)).toThrow("WireFrame::Error has trailing postcard bytes");

    expect(encoded[0]).toBe(1);
    const nonminimalTag = Uint8Array.from([0x81, 0x00, ...encoded.slice(1)]);
    // Frames are told apart by their first byte, so this is no Error frame.
    expect(isWireError(nonminimalTag)).toBe(false);
    expect(() => decodeWireError(nonminimalTag)).toThrow("postcard u64 is not minimally encoded");

    // A code or retry from a newer server is still the server's error: it is
    // read, and the link retries it as a refusal (#5927 R10), instead of throwing.
    const unknownCode = encodeWireError(7, 3, "future code");
    expect(isWireError(unknownCode)).toBe(true);
    expect(decodeWireError(unknownCode)).toEqual({
      code: "unknown:7",
      retry: "later",
      message: "future code",
    });

    const unknownRetry = encodeWireError(6, 4, "future retry");
    expect(decodeWireError(unknownRetry)).toEqual({
      code: "not_ready",
      retry: "unknown:4",
      message: "future retry",
    });
  });

  describe("heartbeat", () => {
    function heartbeatCarrier(extra: { coreBusyTimeoutMs?: number } = {}) {
      // Records what the carrier sends; the test plays the server.
      class SilentServerSocket extends MessageWebSocket {
        sent: Uint8Array[] = [];
        override send(data: Uint8Array | string): void {
          if (data instanceof Uint8Array) this.sent.push(data);
        }
      }
      let socket: SilentServerSocket | undefined;
      const frames: Uint8Array[] = [];
      const terminals: unknown[] = [];
      const carrier = new WebSocketCarrier({
        endpointUrl: "ws://127.0.0.1:4200/apps/app-a/ws",
        peerIdentity: new Uint8Array(16),
        onFrame: (frame) => frames.push(frame),
        onTerminal: (error) => terminals.push(error),
        ...extra,
        WebSocket: class extends SilentServerSocket {
          constructor(url: string) {
            super(url, (created) => {
              socket = created as SilentServerSocket;
            });
          }
        },
      });
      return { carrier, socket: socket!, frames, terminals };
    }
    const heartbeat = encodeWebSocketFrameBatch([Uint8Array.of(7)]);

    it("asks every server for a heartbeat, and keeps it from the runtime above", async () => {
      vi.useFakeTimers();
      try {
        const { carrier, socket, frames, terminals } = heartbeatCarrier();
        await vi.advanceTimersByTimeAsync(0);
        const hello = decodeWebSocketFrameBatch(socket.sent.at(-1)!)[0]!;
        const reader = new PostcardReader(hello);
        reader.u64();
        reader.u64();
        reader.u64();
        expect(reader.u64()).toBe(
          CLIENT_WIRE_FEATURES |
            FEATURE_HEARTBEAT |
            FEATURE_TYPED_ERROR_REASON |
            FEATURE_EARLY_ACCEPT,
        );

        socket.emitMessage(
          encodeWebSocketFrameBatch([
            encodeServerHello(1n, WIRE_PROTOCOL_VERSION, {
              features: CLIENT_WIRE_FEATURES | FEATURE_HEARTBEAT,
            }),
          ]),
        );
        // The runtime above never hears of the feature or its frames.
        await expect(carrier.ready()).resolves.toMatchObject({ features: CLIENT_WIRE_FEATURES });
        for (let beat = 0; beat < 10; beat += 1) {
          await vi.advanceTimersByTimeAsync(20_000);
          socket.emitMessage(heartbeat);
        }
        await vi.advanceTimersByTimeAsync(0);
        expect(frames).toEqual([]);
        expect(terminals).toEqual([]);
        expect(socket.closed).toBe(false);
        carrier.close();
      } finally {
        vi.useRealTimers();
      }
    });

    it("gives a heartbeat link up once the server goes silent", async () => {
      vi.useFakeTimers();
      try {
        const { socket, terminals } = heartbeatCarrier();
        await vi.advanceTimersByTimeAsync(0);
        socket.emitMessage(
          encodeWebSocketFrameBatch([
            encodeServerHello(1n, WIRE_PROTOCOL_VERSION, {
              features: CLIENT_WIRE_FEATURES | FEATURE_HEARTBEAT,
            }),
          ]),
        );
        await vi.advanceTimersByTimeAsync(20_000);
        socket.emitMessage(heartbeat);
        // Then nothing at all, as from a half-open TCP link. Past the limit
        // the silence is confirmed a moment later.
        await vi.advanceTimersByTimeAsync(HEARTBEAT_SILENCE_MS);
        expect(terminals).toEqual([]);
        await vi.advanceTimersByTimeAsync(1_000);
        expect(terminals).toEqual([
          expect.objectContaining({ code: "websocket_silent", retry: "later" }),
        ]);
        expect(socket.closed).toBe(true);
      } finally {
        vi.useRealTimers();
      }
    });

    // wire-early-accept-v1: a core that sent `Accepted` was reached, so the
    // handshake timer (reachability only) stops; its slowness afterwards is
    // `core_busy`, bounded separately, never "did not answer".
    const accepted = encodeWebSocketFrameBatch([Uint8Array.of(8)]);
    const progress = (stage: number, waitedMs: number) =>
      // postcard varints: waitedMs below 16384 takes two bytes
      encodeWebSocketFrameBatch([Uint8Array.of(9, stage, (waitedMs & 0x7f) | 0x80, waitedMs >> 7)]);

    it("waits for a core that accepted the connection and reports it as busy, not silent", async () => {
      vi.useFakeTimers();
      try {
        const { carrier, socket, terminals } = heartbeatCarrier({ coreBusyTimeoutMs: 30_000 });
        void carrier.ready().catch(() => {});
        await vi.advanceTimersByTimeAsync(0);
        socket.emitMessage(accepted);
        await vi.advanceTimersByTimeAsync(HANDSHAKE_TIMEOUT_MS + 5_000);
        socket.emitMessage(progress(1, 3000));
        await vi.advanceTimersByTimeAsync(10_000);
        expect(terminals).toEqual([]);
        expect(socket.closed).toBe(false);
        await vi.advanceTimersByTimeAsync(10_000);
        expect(terminals).toEqual([expect.objectContaining({ code: "core_busy", retry: "later" })]);
        expect(String((terminals[0] as { message: string }).message)).toContain("busy");
        expect(isSocketDropWireError(terminals[0] as WireError)).toBe(true);
        expect(socket.closed).toBe(true);
      } finally {
        vi.useRealTimers();
      }
    });

    it("negotiates once a busy core's hello arrives, keeping its early frames from the runtime", async () => {
      vi.useFakeTimers();
      try {
        const { carrier, socket, frames, terminals } = heartbeatCarrier();
        await vi.advanceTimersByTimeAsync(0);
        socket.emitMessage(accepted);
        await vi.advanceTimersByTimeAsync(40_000);
        socket.emitMessage(progress(1, 9000));
        socket.emitMessage(
          encodeWebSocketFrameBatch([
            encodeServerHello(1n, WIRE_PROTOCOL_VERSION, {
              features: CLIENT_WIRE_FEATURES | FEATURE_HEARTBEAT,
            }),
          ]),
        );
        await expect(carrier.ready()).resolves.toMatchObject({ features: CLIENT_WIRE_FEATURES });
        await vi.advanceTimersByTimeAsync(CORE_BUSY_TIMEOUT_MS);
        expect(frames).toEqual([]);
        expect(terminals).toEqual([]);
        carrier.close();
      } finally {
        vi.useRealTimers();
      }
    });

    // A core that predates the feature ignores the bit and says nothing
    // before its hello: the handshake timer then bounds it, as it always did.
    it("still gives up on a core that sends no early frame, as silent", async () => {
      vi.useFakeTimers();
      try {
        const { carrier, terminals } = heartbeatCarrier();
        void carrier.ready().catch(() => {});
        await vi.advanceTimersByTimeAsync(HANDSHAKE_TIMEOUT_MS + 1_000);
        expect(terminals).toEqual([expect.objectContaining({ code: "websocket_silent" })]);
      } finally {
        vi.useRealTimers();
      }
    });

    it("keeps a link whose held-back messages arrive once the silence is noticed", async () => {
      vi.useFakeTimers();
      try {
        const { carrier, socket, terminals } = heartbeatCarrier();
        await vi.advanceTimersByTimeAsync(0);
        socket.emitMessage(
          encodeWebSocketFrameBatch([
            encodeServerHello(1n, WIRE_PROTOCOL_VERSION, {
              features: CLIENT_WIRE_FEATURES | FEATURE_HEARTBEAT,
            }),
          ]),
        );
        // A frozen page: its timer fires first, then the heartbeats queued
        // meanwhile are delivered.
        await vi.advanceTimersByTimeAsync(HEARTBEAT_SILENCE_MS);
        socket.emitMessage(heartbeat);
        await vi.advanceTimersByTimeAsync(1_000);
        expect(terminals).toEqual([]);
        expect(socket.closed).toBe(false);
        carrier.close();
      } finally {
        vi.useRealTimers();
      }
    });

    // #5225: an attempt nobody answers (a proxy holding the upgrade for a
    // backend that is down) used to hang forever, so the link never failed
    // an attempt and never published the outage.
    it("gives up an attempt whose server never says hello, as a network drop", async () => {
      vi.useFakeTimers();
      try {
        const { carrier, socket, terminals } = heartbeatCarrier();
        const ready = carrier.ready().catch((error: unknown) => error);
        await vi.advanceTimersByTimeAsync(0);
        await vi.advanceTimersByTimeAsync(HANDSHAKE_TIMEOUT_MS);
        expect(terminals).toEqual([]);
        await vi.advanceTimersByTimeAsync(1_000);
        expect(terminals).toEqual([
          expect.objectContaining({ code: "websocket_silent", retry: "later" }),
        ]);
        expect(isSocketDropWireError(terminals[0] as WireError)).toBe(true);
        expect(socket.closed).toBe(true);
        await expect(ready).resolves.toMatchObject({
          message:
            "the server did not answer the connection within 10 s (the socket opened, but the server sent no hello)",
        });
      } finally {
        vi.useRealTimers();
      }
    });

    it("keeps an attempt whose hello arrives within the handshake window", async () => {
      vi.useFakeTimers();
      try {
        const { carrier, socket, terminals } = heartbeatCarrier();
        await vi.advanceTimersByTimeAsync(HANDSHAKE_TIMEOUT_MS - 1_000);
        socket.emitMessage(
          encodeWebSocketFrameBatch([
            encodeServerHello(1n, WIRE_PROTOCOL_VERSION, {
              features: CLIENT_WIRE_FEATURES | FEATURE_HEARTBEAT,
            }),
          ]),
        );
        await expect(carrier.ready()).resolves.toBeDefined();
        await vi.advanceTimersByTimeAsync(HANDSHAKE_TIMEOUT_MS * 2);
        expect(terminals).toEqual([]);
        expect(socket.closed).toBe(false);
        carrier.close();
      } finally {
        vi.useRealTimers();
      }
    });

    /**
     * Suspend this process for `ms`, as Vercel freezes a function between
     * requests: the clock moves on, and no timer or socket event runs until
     * it resumes. Fake timers don't move for it, so expired timers fire late,
     * the way they do on resume.
     */
    function suspendFor(ms: number, now: { offset: number }) {
      now.offset += ms;
    }
    function suspendableClock() {
      const now = { offset: 0 };
      const fakeNow = performance.now.bind(performance);
      vi.spyOn(performance, "now").mockImplementation(() => fakeNow() + now.offset);
      return now;
    }

    // A function frozen between short requests: the handshake timeout
    // expired during one freeze, the next request ran for a few
    // milliseconds, then another freeze. On resume, the confirmation timer
    // fired before the hello waiting in the socket was read, and gave up a
    // connection the server had answered.
    it("keeps an attempt whose hello a suspension held back past the handshake timeout", async () => {
      vi.useFakeTimers();
      const clock = suspendableClock();
      try {
        const { carrier, socket, terminals } = heartbeatCarrier();
        await vi.advanceTimersByTimeAsync(0);
        suspendFor(HANDSHAKE_TIMEOUT_MS + 2_000, clock);
        // Resumed for a moment: the expired timeout starts its confirmation.
        await vi.advanceTimersByTimeAsync(HANDSHAKE_TIMEOUT_MS);
        expect(terminals).toEqual([]);
        // Suspended again, past the confirmation, then resumed: timers first.
        suspendFor(5_000, clock);
        await vi.advanceTimersByTimeAsync(1_000);
        expect(terminals).toEqual([]);
        // Then the hello the suspension held back.
        socket.emitMessage(
          encodeWebSocketFrameBatch([
            encodeServerHello(1n, WIRE_PROTOCOL_VERSION, {
              features: CLIENT_WIRE_FEATURES | FEATURE_HEARTBEAT,
            }),
          ]),
        );
        await expect(carrier.ready()).resolves.toBeDefined();
        await vi.advanceTimersByTimeAsync(HANDSHAKE_TIMEOUT_MS * 2);
        expect(terminals).toEqual([]);
        carrier.close();
      } finally {
        vi.restoreAllMocks();
        vi.useRealTimers();
      }
    });

    it("says which step a timed-out attempt was stuck in, and how long it was suspended", async () => {
      vi.useFakeTimers();
      const clock = suspendableClock();
      try {
        const { carrier, terminals } = heartbeatCarrier();
        const ready = carrier.ready().catch((error: unknown) => error);
        suspendFor(HANDSHAKE_TIMEOUT_MS + 5_000, clock);
        await vi.advanceTimersByTimeAsync(HANDSHAKE_TIMEOUT_MS);
        // Awake for the whole confirmation, and still no hello.
        await vi.advanceTimersByTimeAsync(1_000);
        expect(terminals).toEqual([
          expect.objectContaining({ code: "websocket_silent", retry: "later" }),
        ]);
        await expect(ready).resolves.toMatchObject({
          message:
            "the server did not answer the connection within 10 s (the socket opened, but the server sent no hello; this process was suspended for 15 s of 26 s)",
        });
      } finally {
        vi.restoreAllMocks();
        vi.useRealTimers();
      }
    });

    // A function frozen while idle: a proxy dropped its link without a
    // close meanwhile. The next request waited for the full silence limit
    // (its queries timing out after 15 s) before the link was replaced.
    it("gives a heartbeat link up soon after a suspension when no heartbeat was waiting", async () => {
      vi.useFakeTimers();
      const clock = suspendableClock();
      try {
        const { socket, terminals } = heartbeatCarrier();
        await vi.advanceTimersByTimeAsync(0);
        socket.emitMessage(
          encodeWebSocketFrameBatch([
            encodeServerHello(1n, WIRE_PROTOCOL_VERSION, {
              features: CLIENT_WIRE_FEATURES | FEATURE_HEARTBEAT,
            }),
          ]),
        );
        await vi.advanceTimersByTimeAsync(5_000);
        suspendFor(SUSPENDED_SILENCE_MS + 25_000, clock);
        // Resumed: the late check notices the suspension and confirms.
        await vi.advanceTimersByTimeAsync(5_000);
        expect(terminals).toEqual([]);
        await vi.advanceTimersByTimeAsync(1_000);
        expect(terminals).toEqual([
          expect.objectContaining({ code: "websocket_silent", retry: "later" }),
        ]);
        expect(socket.closed).toBe(true);
      } finally {
        vi.restoreAllMocks();
        vi.useRealTimers();
      }
    });

    it("keeps a link whose heartbeats were waiting when the process resumed", async () => {
      vi.useFakeTimers();
      const clock = suspendableClock();
      try {
        const { carrier, socket, terminals } = heartbeatCarrier();
        await vi.advanceTimersByTimeAsync(0);
        socket.emitMessage(
          encodeWebSocketFrameBatch([
            encodeServerHello(1n, WIRE_PROTOCOL_VERSION, {
              features: CLIENT_WIRE_FEATURES | FEATURE_HEARTBEAT,
            }),
          ]),
        );
        await vi.advanceTimersByTimeAsync(5_000);
        suspendFor(SUSPENDED_SILENCE_MS + 25_000, clock);
        // Resumed: the late check starts its confirmation, and the heartbeat
        // that waited in the socket arrives within it.
        await vi.advanceTimersByTimeAsync(5_000);
        socket.emitMessage(heartbeat);
        await vi.advanceTimersByTimeAsync(1_000);
        expect(terminals).toEqual([]);
        await vi.advanceTimersByTimeAsync(19_000);
        // Heartbeats again from here on: the ordinary limit applies.
        for (let beat = 0; beat < 5; beat += 1) {
          await vi.advanceTimersByTimeAsync(20_000);
          socket.emitMessage(heartbeat);
        }
        expect(terminals).toEqual([]);
        expect(socket.closed).toBe(false);
        carrier.close();
      } finally {
        vi.restoreAllMocks();
        vi.useRealTimers();
      }
    });

    // A hidden tab's timers are throttled, by up to a minute: that lateness
    // is no suspension, so the ordinary limits apply (a slow link in a
    // background tab keeps 120 s, an unanswered attempt still ends).
    it("keeps the ordinary limits in a hidden tab, whose timers fire late", async () => {
      vi.useFakeTimers();
      const clock = suspendableClock();
      vi.stubGlobal("document", { visibilityState: "hidden" });
      try {
        const { socket, terminals } = heartbeatCarrier();
        await vi.advanceTimersByTimeAsync(0);
        socket.emitMessage(
          encodeWebSocketFrameBatch([
            encodeServerHello(1n, WIRE_PROTOCOL_VERSION, {
              features: CLIENT_WIRE_FEATURES | FEATURE_HEARTBEAT,
            }),
          ]),
        );
        await vi.advanceTimersByTimeAsync(5_000);
        // Throttled: the next check runs 50 s late, 55 s into the silence.
        suspendFor(SUSPENDED_SILENCE_MS + 20_000, clock);
        await vi.advanceTimersByTimeAsync(5_000);
        await vi.advanceTimersByTimeAsync(1_000);
        expect(terminals).toEqual([]);
        expect(socket.closed).toBe(false);
        // The ordinary limit still applies.
        await vi.advanceTimersByTimeAsync(HEARTBEAT_SILENCE_MS);
        expect(terminals).toEqual([
          expect.objectContaining({ code: "websocket_silent", retry: "later" }),
        ]);
      } finally {
        vi.unstubAllGlobals();
        vi.restoreAllMocks();
        vi.useRealTimers();
      }
    });

    it("still ends an unanswered attempt in a hidden tab", async () => {
      vi.useFakeTimers();
      const clock = suspendableClock();
      vi.stubGlobal("document", { visibilityState: "hidden" });
      try {
        const { carrier, terminals } = heartbeatCarrier();
        const ready = carrier.ready().catch((error: unknown) => error);
        await vi.advanceTimersByTimeAsync(0);
        // Every timer fires a throttled minute late.
        suspendFor(60_000, clock);
        await vi.advanceTimersByTimeAsync(HANDSHAKE_TIMEOUT_MS);
        suspendFor(60_000, clock);
        await vi.advanceTimersByTimeAsync(1_000);
        expect(terminals).toEqual([
          expect.objectContaining({ code: "websocket_silent", retry: "later" }),
        ]);
        await expect(ready).resolves.toMatchObject({
          message: expect.stringContaining("the server did not answer the connection within 10 s"),
        });
      } finally {
        vi.unstubAllGlobals();
        vi.restoreAllMocks();
        vi.useRealTimers();
      }
    });

    // #6294: `vercel()`'s socket wakes the core before it connects, under a
    // deadline of its own. A wake longer than the handshake timeout gave up
    // attempts that would have connected.
    function deferredCarrier() {
      class DeferredSocket extends MessageWebSocket {
        readonly defersConnect = true;
        private readonly phaseListeners = new Map<string, Array<() => void>>();
        override addEventListener(type: string, listener: unknown): void {
          if (type === "connecting" || type === "waking") {
            const list = this.phaseListeners.get(type) ?? [];
            list.push(listener as () => void);
            this.phaseListeners.set(type, list);
          } else super.addEventListener(type as "message", listener as () => void);
        }
        emitPhase(type: "connecting" | "waking"): void {
          for (const listener of this.phaseListeners.get(type) ?? []) listener();
        }
      }
      let socket: DeferredSocket | undefined;
      const terminals: unknown[] = [];
      const carrier = new WebSocketCarrier({
        endpointUrl: "ws://127.0.0.1:4200/apps/app-a/ws",
        peerIdentity: new Uint8Array(16),
        onFrame: () => {},
        onTerminal: (error) => terminals.push(error),
        WebSocket: class extends DeferredSocket {
          constructor(url: string) {
            super(url, (created) => {
              socket = created as DeferredSocket;
            });
          }
        },
      });
      return { carrier, socket: socket!, terminals };
    }

    it("starts the handshake timeout only once a socket that defers its connection connects", async () => {
      vi.useFakeTimers();
      try {
        const { carrier, socket, terminals } = deferredCarrier();
        const ready = carrier.ready().catch((error: unknown) => error);
        // Waking, for longer than the handshake timeout: no connection yet.
        await vi.advanceTimersByTimeAsync(HANDSHAKE_TIMEOUT_MS * 3);
        expect(terminals).toEqual([]);
        expect(socket.closed).toBe(false);
        // Connected, and then the server never says hello.
        socket.emitPhase("connecting");
        await vi.advanceTimersByTimeAsync(HANDSHAKE_TIMEOUT_MS);
        expect(terminals).toEqual([]);
        await vi.advanceTimersByTimeAsync(1_000);
        expect(terminals).toEqual([
          expect.objectContaining({ code: "websocket_silent", retry: "later" }),
        ]);
        expect(socket.closed).toBe(true);
        await expect(ready).resolves.toMatchObject({
          message:
            "the server did not answer the connection within 10 s (the socket opened, but the server sent no hello)",
        });
      } finally {
        vi.useRealTimers();
      }
    });

    it("gives each connection a socket starts a fresh handshake window, and none while it wakes again", async () => {
      vi.useFakeTimers();
      try {
        const { carrier, socket, terminals } = deferredCarrier();
        socket.emitPhase("connecting");
        await vi.advanceTimersByTimeAsync(HANDSHAKE_TIMEOUT_MS - 2_000);
        // That connection never opened: the socket wakes the core again.
        socket.emitPhase("waking");
        await vi.advanceTimersByTimeAsync(HANDSHAKE_TIMEOUT_MS * 3);
        socket.emitPhase("connecting");
        await vi.advanceTimersByTimeAsync(HANDSHAKE_TIMEOUT_MS - 1_000);
        expect(terminals).toEqual([]);
        socket.emitMessage(
          encodeWebSocketFrameBatch([
            encodeServerHello(1n, WIRE_PROTOCOL_VERSION, {
              features: CLIENT_WIRE_FEATURES | FEATURE_HEARTBEAT,
            }),
          ]),
        );
        await expect(carrier.ready()).resolves.toBeDefined();
        await vi.advanceTimersByTimeAsync(HANDSHAKE_TIMEOUT_MS * 2);
        expect(terminals).toEqual([]);
        expect(socket.closed).toBe(false);
        carrier.close();
      } finally {
        vi.useRealTimers();
      }
    });

    it("classes a silent link as a network drop, which clients retry", () => {
      expect(isSocketDropWireError({ code: "websocket_silent", retry: "later", message: "" })).toBe(
        true,
      );
      expect(isSocketDropWireError({ code: "websocket_closed", retry: "later", message: "" })).toBe(
        true,
      );
      expect(isSocketDropWireError({ code: "protocol_error", retry: "never", message: "" })).toBe(
        false,
      );
    });

    it("never times out a server that sends no heartbeat", async () => {
      vi.useFakeTimers();
      try {
        const { carrier, socket, terminals } = heartbeatCarrier();
        await vi.advanceTimersByTimeAsync(0);
        socket.emitMessage(encodeWebSocketFrameBatch([encodeServerHello(1n)]));
        await carrier.ready();
        await vi.advanceTimersByTimeAsync(10 * HEARTBEAT_SILENCE_MS);
        expect(terminals).toEqual([]);
        expect(socket.closed).toBe(false);
        carrier.close();
      } finally {
        vi.useRealTimers();
      }
    });
  });

  it("surfaces structured wire error frames without forwarding them as payload frames", async () => {
    let socket: MessageWebSocket | undefined;
    const frames: Uint8Array[] = [];
    const errors: unknown[] = [];
    new WebSocketCarrier({
      endpointUrl: "ws://127.0.0.1:4200/apps/app-a/ws",
      peerIdentity: new Uint8Array(16),
      onFrame: (frame) => frames.push(frame),
      onError: (error) => errors.push(error),
      WebSocket: class extends MessageWebSocket {
        constructor(url: string) {
          super(url, (created) => {
            socket = created;
          });
        }
      },
    });

    socket!.emitMessage(
      encodeWebSocketFrameBatch([encodeServerHello(1n), encodeWireError(3, 1, "expired")]),
    );
    await Promise.resolve();

    expect(frames).toEqual([]);
    expect(errors).toEqual([{ code: "auth_failed", retry: "after_auth", message: "expired" }]);
  });

  // The HTTP stream hands a backend's last message and its close over in one
  // read, so the close event comes before the message is handled. A refusal
  // in that message (jazz.revokeUser's) must still read as a refusal, not as
  // a dropped connection the link retries.
  it("reports a refusal that arrives in the same tick as the close before the close", async () => {
    const run = (frames: Uint8Array[]) => {
      let socket: MessageWebSocket | undefined;
      const errors: Array<{ code: string }> = [];
      const terminals: Array<{ code: string }> = [];
      const carrier = new WebSocketCarrier({
        endpointUrl: "ws://127.0.0.1:4200/apps/app-a/ws",
        peerIdentity: new Uint8Array(16),
        onFrame: () => {},
        onError: (error) => errors.push(error),
        onTerminal: (error) => terminals.push(error),
        WebSocket: class extends MessageWebSocket {
          constructor(url: string) {
            super(url, (created) => {
              socket = created;
            });
          }
        },
      });
      // Refused before hello, readiness rejects: nothing here waits on it.
      carrier.ready().catch(() => {});
      socket!.emitMessage(encodeWebSocketFrameBatch(frames));
      socket!.emitClose({ code: 1008, reason: "session revoked" });
      return { errors, terminals };
    };
    const revoked = encodeWireError(3, 0, "session revoked: revokeUser");

    // Admitted, then revoked: the refusal comes first, then the close.
    const admitted = run([encodeServerHello(1n), revoked]);
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect(admitted.errors.map((error) => error.code)).toEqual(["auth_failed", "websocket_closed"]);
    expect(admitted.terminals.map((error) => error.code)).toEqual(["websocket_closed"]);

    // Refused at sign-in (a stream reopened after the revoke): the refusal
    // is what ends the carrier.
    const refused = run([revoked]);
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect(refused.terminals).toEqual([
      { code: "auth_failed", retry: "never", message: "session revoked: revokeUser" },
    ]);
  });

  it("passes the parts of a split sync message on, whatever bytes follow their marker", async () => {
    let socket: MessageWebSocket | undefined;
    const frames: Uint8Array[] = [];
    const errors: unknown[] = [];
    const carrier = new WebSocketCarrier({
      endpointUrl: "ws://127.0.0.1:4200/apps/app-a/ws",
      peerIdentity: new Uint8Array(16),
      onFrame: (frame) => frames.push(frame),
      onError: (error) => errors.push(error),
      WebSocket: class extends MessageWebSocket {
        constructor(url: string) {
          super(url, (created) => {
            socket = created;
          });
        }
      },
    });
    socket!.emitMessage(encodeWebSocketFrameBatch([encodeServerHello(1n)]));
    await carrier.ready();

    // A message too large for one frame travels as parts behind a marker
    // byte (`encode_frames` in sync.rs). A last part whose bytes start with
    // 0 reads as a non-minimal varint if taken for a postcard tag: a large
    // query answer did, and the link closed for good.
    const parts = [Uint8Array.of(0xff, 0x08, 0xca), Uint8Array.of(0xfe, 0x00, 0x00, 0x1a)];
    socket!.emitMessage(encodeWebSocketFrameBatch(parts));
    await Promise.resolve();

    expect(errors).toEqual([]);
    expect(frames).toEqual(parts);
    expect(socket!.closed).toBe(false);
  });
});

type RustWireHelloFixtureManifest = {
  fixtures: Array<{
    name: string;
    features: number;
    role: number;
    authority_node_hex: string | null;
    authority_epoch: number | string | null;
    frame_hex: string;
  }>;
};

function rustWireHelloFixtureManifest(): RustWireHelloFixtureManifest {
  return JSON.parse(
    readFileSync(
      new URL("../../../../../crates/jazz/fixtures/wire_hello_frames_v6.json", import.meta.url),
      "utf8",
    ),
  ) as RustWireHelloFixtureManifest;
}

function hexToBytes(hex: string): Uint8Array {
  const bytes = new Uint8Array(hex.length / 2);
  for (let index = 0; index < bytes.length; index += 1) {
    bytes[index] = Number.parseInt(hex.slice(index * 2, index * 2 + 2), 16);
  }
  return bytes;
}

function bytesEqual(left: Uint8Array, right: Uint8Array): boolean {
  if (left.byteLength !== right.byteLength) return false;
  return (
    Buffer.compare(
      Buffer.from(left.buffer, left.byteOffset, left.byteLength),
      Buffer.from(right.buffer, right.byteOffset, right.byteLength),
    ) === 0
  );
}

function encodeWireError(code: number, retry: number, message: string): Uint8Array {
  const writer = new PostcardWriter();
  writer.u64(1);
  writer.u64(code);
  writer.u64(retry);
  writer.string(message);
  return writer.finish();
}

function encodeServerHello(
  epoch: bigint,
  protocolVersion = WIRE_PROTOCOL_VERSION,
  options: {
    features?: number | bigint;
    authorityNode?: Uint8Array | null;
    minProtocolVersion?: number;
    maxProtocolVersion?: number;
  } = {},
): Uint8Array {
  const writer = new PostcardWriter();
  writer.u64(0); // WireFrame::Hello
  writer.u64(options.minProtocolVersion ?? protocolVersion);
  writer.u64(options.maxProtocolVersion ?? protocolVersion);
  writer.u64(options.features ?? CLIENT_WIRE_FEATURES);
  writer.u64(1); // WirePeerRole::Core
  const authorityNode =
    options.authorityNode === undefined
      ? Uint8Array.from({ length: 16 }, () => 0x5e)
      : options.authorityNode;
  if (authorityNode === null) {
    writer.none();
  } else {
    writer.some((authority) => {
      authority.bytes(authorityNode);
      authority.u64(epoch);
    });
  }
  return writer.finish();
}

function carrierForTest(options: { features?: number } = {}): {
  carrier: WebSocketCarrier;
  socket: MessageWebSocket;
} {
  let socket: MessageWebSocket | undefined;
  const carrier = new WebSocketCarrier({
    endpointUrl: "ws://127.0.0.1:4200/apps/app-a/ws",
    peerIdentity: new Uint8Array(16),
    features: options.features,
    onFrame: () => {},
    WebSocket: class extends MessageWebSocket {
      constructor(url: string) {
        super(url, (created) => {
          socket = created;
        });
      }
    },
  });
  return { carrier, socket: socket! };
}

class MessageWebSocket {
  binaryType: "arraybuffer" | "blob" = "arraybuffer";
  readonly readyState = 1;
  private readonly messageListeners: Array<(event: { data: unknown }) => void> = [];
  private readonly errorListeners: Array<(event: unknown) => void> = [];
  private readonly closeListeners: Array<(event: { code: number; reason: string }) => void> = [];

  constructor(
    readonly url: string,
    onCreate?: (socket: MessageWebSocket) => void,
  ) {
    onCreate?.(this);
  }

  send(_data: Uint8Array | string): void {}

  closed = false;
  closeCalls = 0;

  close(): void {
    this.closeCalls += 1;
    this.closed = true;
  }

  addEventListener(type: "open", listener: () => void): void;
  addEventListener(type: "message", listener: (event: { data: unknown }) => void): void;
  addEventListener(type: "error", listener: (event: unknown) => void): void;
  addEventListener(
    type: "close",
    listener: (event: { code: number; reason: string }) => void,
  ): void;
  addEventListener(type: string, listener: unknown): void {
    if (type === "message") {
      this.messageListeners.push(listener as (event: { data: unknown }) => void);
    } else if (type === "error") {
      this.errorListeners.push(listener as (event: unknown) => void);
    } else if (type === "close") {
      this.closeListeners.push(listener as (event: { code: number; reason: string }) => void);
    }
  }

  emitMessage(data: Uint8Array): void {
    for (const listener of this.messageListeners) listener({ data });
  }

  emitError(event: unknown): void {
    for (const listener of this.errorListeners) listener(event);
  }

  emitClose(event: { code: number; reason: string }): void {
    for (const listener of this.closeListeners) listener(event);
  }
}

/** Records what is sent and never answers: the server's hello comes when a test sends it. */
class SilentRecordingWebSocket extends MessageWebSocket {
  sent: Array<Uint8Array | string> = [];

  constructor(url: string, onCreate?: (socket: SilentRecordingWebSocket) => void) {
    super(url);
    onCreate?.(this);
  }

  override send(data: Uint8Array | string): void {
    this.sent.push(data);
  }
}

class RecordingWebSocket extends MessageWebSocket {
  sent: Array<Uint8Array | string> = [];

  constructor(url: string, onCreate?: (socket: RecordingWebSocket) => void) {
    super(url);
    onCreate?.(this);
  }

  override send(data: Uint8Array | string): void {
    this.sent.push(data);
    if (data instanceof Uint8Array && isWireHello(decodeWebSocketFrameBatch(data)[0]!)) {
      this.emitMessage(encodeWebSocketFrameBatch([encodeServerHello(RecordingWebSocket.epoch++)]));
    }
  }

  private static epoch = 1n;
}

describe("a core's early frames, as a relay sees them", () => {
  // `wire-early-accept-v1`: `Accepted` is `08`; `Progress` is `09`, its
  // stage, then `waited_ms` (`0901b817`: CoreBusy at 3000 ms).
  const accepted = Uint8Array.of(8);
  const progress = Uint8Array.of(0x09, 0x01, 0xb8, 0x17);

  it("tells a message of early frames from the core's hello or refusal", () => {
    expect(isEarlyCoreMessage(encodeWebSocketFrameBatch([accepted]))).toBe(true);
    expect(isEarlyCoreMessage(encodeWebSocketFrameBatch([accepted, progress]))).toBe(true);
    expect(isEarlyCoreMessage(encodeWebSocketFrameBatch([progress]))).toBe(true);
    // A batch that carries the hello is the core's answer, early frames or not.
    const hello = encodeWireClientHello();
    expect(isEarlyCoreMessage(encodeWebSocketFrameBatch([hello]))).toBe(false);
    expect(isEarlyCoreMessage(encodeWebSocketFrameBatch([progress, hello]))).toBe(false);
    // An `Accepted` tag with a body isn't one; nor is anything unreadable.
    expect(isEarlyCoreMessage(encodeWebSocketFrameBatch([Uint8Array.of(8, 0)]))).toBe(false);
    expect(isEarlyCoreMessage(Uint8Array.of(0xff))).toBe(false);
  });
});

describe("planned re-authentication", () => {
  it("is only the backend's marked auth_failed/after_resume error, not the core's session mismatches", () => {
    const planned = {
      code: "auth_failed",
      retry: "after_resume",
      message: `${REAUTHENTICATE_WIRE_MESSAGE_PREFIX} the session reached the expiry authenticate gave it`,
    };
    expect(isReauthenticateWireError(planned)).toBe(true);
    expect(
      isReauthenticateWireError({
        ...planned,
        message: "session id does not match this connection",
      }),
    ).toBe(false);
    expect(isReauthenticateWireError({ ...planned, retry: "after_auth" })).toBe(false);
    expect(isReauthenticateWireError({ ...planned, code: "internal" })).toBe(false);
  });
});
