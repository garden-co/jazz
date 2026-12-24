import { fetchFor, inProcessWebSocketFor } from "../in-process-transport.js";
import { httpStreamFallbackWebSocket } from "./http-stream-socket.js";
import { Utf8Decoder } from "../utf8.js";
import { httpUrlToWs } from "../url.js";
import { mapAuthReason } from "../auth-state.js";
import type { AuthFailureReason } from "../auth-state.js";
import {
  canonicalAuthorSubject,
  isUsableSubject,
  parseCanonicalAuthorSubject,
} from "../author-id.js";
import { parseJwtPayload, policyClaimsFromJwtPayload } from "../client-session.js";
import { PostcardReader, PostcardWriter } from "./native-codec.js";
import {
  SESSION_RENEWAL_HEADER,
  SESSION_RENEWAL_PRELUDE_FIELD,
  decodeRenewSoonFrame,
  encodeRenewFrame,
  isRenewSoonFrame,
  renewalUrlFor,
  sessionRefreshLockName,
} from "./session-renewal-wire.js";

export type WebSocketFrameHandler = (frame: Uint8Array) => void;
export type WebSocketErrorHandler = (error: WireError) => void;
export type WebSocketTerminalHandler = (error: WireError) => void;

export type WireError = {
  code: string;
  retry: string;
  message: string;
  /**
   * Why, when the server named it (`WireErrorReason` in
   * `crates/jazz/layers/protocol/src/wire.rs`): `expired`, `missing`,
   * `invalid`, `disabled`, `revoked` or `reauthenticate`. Absent from an
   * older server, whose message is read instead.
   */
  reason?: string;
};

/** A valid structured server error received before wire negotiation completed. */
class PreHelloWireError extends Error {
  readonly wireError: WireError;

  constructor(wireError: WireError) {
    super(`websocket ${wireError.code} before server hello: ${wireError.message}`);
    this.name = "PreHelloWireError";
    this.wireError = wireError;
  }
}

/**
 * Whether a server error asks this client to reconnect with backoff.
 *
 * `later` alone is not enough: an authentication or malformed-frame error can
 * carry it too, and retrying those cannot succeed. Only the server's transient
 * overload and bootstrap signals end the link without ending the client.
 */
export function isReconnectLaterWireError(error: WireError): boolean {
  return error.retry === "later" && (error.code === "not_ready" || error.code === "backpressure");
}

/** How the app's backend starts the message of a planned re-authentication. */
export const REAUTHENTICATE_WIRE_MESSAGE_PREFIX = "reauthenticate:";

/**
 * Whether the server ended an admitted session because the expiry its app's
 * auth gave it is near, asking the client to connect again so the app's
 * `authenticate` decides with the client's current credential. It is an
 * `auth_failed` error with `after_resume` retry whose message starts with
 * {@link REAUTHENTICATE_WIRE_MESSAGE_PREFIX}: the core sends the same code
 * and retry for other refusals (a session that no longer matches), which
 * stay refusals. A client that doesn't know it treats it as a refused
 * credential and asks its backend again.
 */
export function isReauthenticateWireError(error: WireError): boolean {
  if (error.code !== "auth_failed") return false;
  // A reason this client knows decides; one from a newer server does not.
  if (error.reason !== undefined && !error.reason.startsWith("unknown:")) {
    return error.reason === "reauthenticate";
  }
  return (
    error.retry === "after_resume" && error.message.startsWith(REAUTHENTICATE_WIRE_MESSAGE_PREFIX)
  );
}

/**
 * Whether the carrier itself ended the link because the socket went away:
 * closed, failed, or silent past {@link HEARTBEAT_SILENCE_MS}. These are
 * network outages, which a client retries however long they last.
 */
export function isSocketDropWireError(error: WireError): boolean {
  return (
    error.retry === "later" &&
    (error.code === "websocket_closed" ||
      error.code === "websocket_error" ||
      error.code === "websocket_silent" ||
      error.code === "core_busy")
  );
}

const KNOWN_WIRE_ERROR_CODES = new Set([
  "unsupported_protocol_version",
  "unsupported_feature",
  "malformed_frame",
  "auth_failed",
  "backpressure",
  "internal",
  "not_ready",
]);
const KNOWN_WIRE_RETRIES = new Set(["never", "after_auth", "after_resume", "later"]);

/** How an upstream link treats a connection's end (`LinkFailure` in Rust). */
export type WireLinkFailureKind =
  | "network"
  | "refused"
  | "serverNotReady"
  | "authRejected"
  | "fatal"
  | "reauthenticate";

/**
 * How a link classifies the `error` a connection ended with, for hosts that
 * cannot call the Rust link (the thin client). Rust decides this
 * (`LinkFailure::from_wire_error`); this copy is held to the same table
 * (`crates/jazz/layers/db/fixtures/link_wire_failure_v1.json`). Decided by
 * `code`, never by `retry` alone: a malformed frame or a refused credential
 * can carry `later`. A code or retry this client does not know came from a
 * newer server: a refusal, retried, never a stop.
 */
export function classifyWireLinkFailure(error: WireError, admitted: boolean): WireLinkFailureKind {
  if (isSocketDropWireError(error)) return "network";
  if (isLocalProtocolWireError(error)) return "fatal";
  // A code or retry from a newer server, even on `auth_failed`: native
  // clients cannot decode it at all and retry it, so every host does.
  if (!KNOWN_WIRE_ERROR_CODES.has(error.code) || !KNOWN_WIRE_RETRIES.has(error.retry)) {
    return "refused";
  }
  if (error.code === "auth_failed") {
    return isReauthenticateWireError(error) ? "reauthenticate" : "authRejected";
  }
  // `internal` with `later`: a runtime that cannot serve the session now.
  if (isReconnectLaterWireError(error) || (error.code === "internal" && error.retry === "later")) {
    if (admitted) return "network";
    return error.code === "not_ready" ? "serverNotReady" : "refused";
  }
  return "fatal";
}

/**
 * Whether the carrier itself ended the link for good: it could not handle
 * what the server sent (`protocol_error`), or its socket ended in a way it
 * does not retry (a `websocket_*` code without `later`). These are the
 * carrier's codes, not a server's, so the link never sees them as unknown
 * server codes: they stop the link.
 */
export function isLocalProtocolWireError(error: WireError): boolean {
  if (error.code === "protocol_error") return true;
  return (
    (error.code === "websocket_closed" ||
      error.code === "websocket_error" ||
      error.code === "websocket_silent" ||
      error.code === "core_busy") &&
    !isSocketDropWireError(error)
  );
}

export type WebSocketNegotiation = {
  protocolVersion: number;
  features: number;
  authority?: { node: Uint8Array; epoch: bigint };
};

export type WebSocketCarrierOptions = {
  endpointUrl: string;
  peerIdentity: Uint8Array;
  /** Features supported by the native runtime that will receive this link. */
  features?: number;
  authJson?: string;
  /** Requested only by the durable, scope-admitted browser relay host. */
  requestedLink?: "scope_isolated_client_relay";
  onFrame: WebSocketFrameHandler;
  onError?: WebSocketErrorHandler;
  onTerminal?: WebSocketTerminalHandler;
  WebSocket?: WebSocketConstructor;
  /** @internal Tests shorten {@link HANDSHAKE_TIMEOUT_MS}. */
  handshakeTimeoutMs?: number;
  /** @internal Tests shorten {@link CORE_BUSY_TIMEOUT_MS}. */
  coreBusyTimeoutMs?: number;
  /**
   * Hears the first frame a core sends (`Accepted`, or whatever comes first
   * from one that sends nothing early), and each `Progress` after it.
   */
  onCoreFrame?: (frame: "accepted" | "progress" | "hello") => void;
};

export type WebSocketConstructor = new (url: string) => BrowserWebSocket;

export type BrowserWebSocket = {
  binaryType: "arraybuffer" | "blob";
  readonly readyState: number;
  send(data: Uint8Array | string): void;
  close(): void;
  addEventListener(type: "open", listener: () => void): void;
  addEventListener(type: "message", listener: (event: { data: unknown }) => void): void;
  addEventListener(type: "error", listener: (event: unknown) => void): void;
  addEventListener(
    type: "close",
    listener: (event: { code: number; reason: string }) => void,
  ): void;
};

/**
 * A socket that does work of its own before it connects to the server, such
 * as `vercel()`'s socket, which first wakes the core and only then knows
 * where to connect. It emits `connecting` each time it starts a connection
 * to the server, and `waking` when it stops one that never opened to do that
 * work again. The handshake timeout bounds the server's silence, so it runs
 * only while a connection is under way: the work before has its own deadline
 * and ends in an error of its own (#6294).
 */
export type DeferredConnectWebSocket = BrowserWebSocket & {
  readonly defersConnect: true;
  addEventListener(type: "connecting" | "waking", listener: () => void): void;
};

function defersConnect(socket: BrowserWebSocket): socket is DeferredConnectWebSocket {
  return (socket as Partial<DeferredConnectWebSocket>).defersConnect === true;
}

/**
 * The sole Jazz wire-protocol version. This is distinct from independently
 * versioned v1 storage, catalogue, and binding formats.
 */
export const WIRE_PROTOCOL_VERSION = 6;
export const MIN_WIRE_PROTOCOL_VERSION = WIRE_PROTOCOL_VERSION;
export const MAX_WIRE_PROTOCOL_VERSION = WIRE_PROTOCOL_VERSION;
export const FEATURE_PAYLOAD_ZSTD = 1 << 4;
const FEATURE_AUTHORIZATION_SCOPE_VIEWS = 1 << 7;
const FEATURE_AUXILIARY_CHUNKS = 1 << 8;
/**
 * `FEATURE_HEARTBEAT` in `crates/jazz/layers/protocol/src/wire.rs`: the server
 * sends a `Heartbeat` frame on its keepalive cadence (20 s). The WebSocket API
 * shows neither pings nor partial messages, so this is how a carrier tells a
 * link that went silently dead (a half-open TCP connection, a stalled proxy)
 * from a quiet one. Every carrier asks for it; it never reaches the runtime
 * above.
 */
export const FEATURE_HEARTBEAT = 1 << 11;
/**
 * How long a heartbeat link may stay silent before the carrier gives it up.
 * A message arrives whole, and a heartbeat queues behind the message being
 * sent, so this also bounds the slowest link a full 2 MiB message survives:
 * about 18 KB/s. A link slower than that is treated as gone.
 */
export const HEARTBEAT_SILENCE_MS = 120_000;
/**
 * `FEATURE_TYPED_ERROR_REASON` in `crates/jazz/layers/protocol/src/wire.rs`:
 * a client that offers it is told why a server refused its credential at the
 * end of the `Error` frame's body, instead of only in the message. Every carrier
 * offers it; the server never does, so it never reaches the runtime above.
 */
export const FEATURE_TYPED_ERROR_REASON = 1 << 14;
/**
 * How long a connection may take from opening the socket to the server's
 * hello. An attempt nobody answers (a proxy holding the upgrade for a
 * backend that is down, packets dropped on the way) otherwise never ends,
 * and the link, which reports an outage only when an attempt fails, would
 * read "connecting" for as long as it hangs (#5225). A server that is still
 * starting answers at once (`not_ready`), so this only bounds silence.
 */
export const HANDSHAKE_TIMEOUT_MS = 10_000;
/**
 * `FEATURE_EARLY_ACCEPT` in `crates/jazz/layers/protocol/src/wire.rs`
 * (encoding `wire-early-accept-v1`): the client reads `Accepted` and
 * `Progress` frames ahead of the server's hello. A core that has it answers
 * every connection with `Accepted` before any store-dependent work, so a
 * connection that got that frame reached the core however slow it is after.
 * Offered in every `Hello`, never returned by a server; a core that predates
 * it ignores the bit and sends nothing early.
 */
export const FEATURE_EARLY_ACCEPT = 1 << 20;
const WIRE_FRAME_ACCEPTED = 8;
const WIRE_FRAME_PROGRESS = 9;
/**
 * Whether a message from the core (one frame batch) holds only the early
 * frames it sends ahead of its hello (`Accepted`, `Progress`). Whoever
 * relays a core's messages and acts on "the core answered" (a backend that
 * tells its client when to renew, say) waits for the first message that
 * isn't one: the hello, or a refusal. Anything unreadable counts as not
 * early, as before this feature.
 */
export function isEarlyCoreMessage(message: Uint8Array): boolean {
  let frames: Uint8Array[];
  try {
    frames = decodeWebSocketFrameBatch(message);
  } catch {
    return false;
  }
  return frames.every(
    (frame) =>
      (frame[0] === WIRE_FRAME_ACCEPTED && frame.byteLength === 1) ||
      frame[0] === WIRE_FRAME_PROGRESS,
  );
}
/**
 * How long a core that accepted a connection may take to send its hello
 * while it reports progress. {@link HANDSHAKE_TIMEOUT_MS} bounds only how
 * long a core may take to answer at all; a core that answered and is busy
 * with its store (a cold query waiting on storage) is waited for up to this,
 * then reported as `core_busy`, never as unanswering.
 */
export const CORE_BUSY_TIMEOUT_MS = 120_000;
/** A silence past the limit is confirmed after this long, so that messages
 * a frozen page or a long task held back are delivered before it counts. */
const HEARTBEAT_CONFIRM_MS = 1_000;
/**
 * A timer that fires this much later than it was due saw this process
 * suspended, not the server: a serverless function frozen between requests
 * (Vercel, Lambda), a laptop asleep. Time a process spends suspended says
 * nothing about the server, so the carrier's deadlines don't count it.
 */
const SUSPEND_TOLERANCE_MS = 500;

/**
 * Whether this timer fired late because the process was suspended. A hidden
 * browser tab's timers are throttled, by up to a minute: lateness there says
 * nothing, and the carrier keeps its ordinary deadlines.
 */
function lateFromSuspension(lateMs: number): boolean {
  if (lateMs <= SUSPEND_TOLERANCE_MS) return false;
  const page = (globalThis as { document?: { visibilityState?: string } }).document;
  return page?.visibilityState !== "hidden";
}
/**
 * How long a heartbeat link may have been silent across a suspension. The
 * server sends a heartbeat every 20 s, and the operating system keeps
 * receiving them while the process is suspended, so a live link has one
 * waiting when the process resumes. Past this, and with nothing arriving in
 * the confirmation window, the link died while the process was suspended
 * (a proxy or NAT dropped it without a close) and is given up at once,
 * instead of after the full {@link HEARTBEAT_SILENCE_MS}.
 */
export const SUSPENDED_SILENCE_MS = 30_000;
/** How often a heartbeat link checks for a suspension, at most. */
const SILENCE_CHECK_MS = 10_000;
const WIRE_FRAME_HEARTBEAT = 7;
/**
 * `FEATURE_SERIALIZABLE_BRANCH_READS` in `crates/jazz/layers/protocol/src/wire.rs`:
 * the server validates a serializable transaction's reads through a branch
 * view at commit. Without it, the core refuses to commit such a transaction
 * upstream rather than have it validated against the wrong rows (jazz#5806).
 */
export const FEATURE_SERIALIZABLE_BRANCH_READS = 1 << 12;
/**
 * `FEATURE_TEXT_AFFIX_PREDICATES` in `crates/jazz/layers/protocol/src/wire.rs`:
 * the server decodes the text prefix/suffix query predicates. Without it, the
 * core refuses a read or commit using them rather than send what an older
 * server cannot decode (and would drop the link over).
 */
export const FEATURE_TEXT_AFFIX_PREDICATES = 1 << 13;
/**
 * `FEATURE_SPECIALISED_INDEXES` in `crates/jazz/layers/protocol/src/wire.rs`:
 * the peer understands SPEC 20 schemas (vector and point columns, index
 * declarations) and answers index searches (SPEC 20.4). Without it, the
 * core keeps searches local, refuses them at `Remote` tier, and sends no
 * schema version that uses them.
 */
export const FEATURE_SPECIALISED_INDEXES = 1 << 25;
/**
 * `FEATURE_ENCRYPTION_STAGE` in `crates/jazz/layers/protocol/src/wire.rs`:
 * the server tells the client its encryption stage (`encryption.classicalKeys`)
 * after `Welcome` and on each change. Without it, a client reads its core as
 * `"accept"`, so it never seals post-quantum only and never moves its account
 * to a post-quantum key.
 */
const FEATURE_ENCRYPTION_STAGE = 1 << 18;
export const CLIENT_WIRE_FEATURES =
  FEATURE_PAYLOAD_ZSTD |
  FEATURE_AUTHORIZATION_SCOPE_VIEWS |
  FEATURE_AUXILIARY_CHUNKS |
  FEATURE_SERIALIZABLE_BRANCH_READS |
  FEATURE_TEXT_AFFIX_PREDICATES |
  FEATURE_SPECIALISED_INDEXES |
  FEATURE_ENCRYPTION_STAGE;

// The server route accepts WebSocket messages up to one MiB. Reserve enough
// postcard framing bytes that a burst of otherwise-valid wire frames remains
// a valid WebSocket message.
const MAX_WEBSOCKET_BATCH_BYTES = 1 << 20;
const POSTCARD_FRAME_LENGTH_RESERVE = 5;
const POSTCARD_BATCH_LENGTH_RESERVE = 5;
// Keep these fixed protocol limits aligned with jazz::protocol_limits. The
// browser implementation cannot import the Rust core, so this boundary spells
// them out beside the matching postcard carrier decoder.
const MAX_WIRE_FRAME_BYTES = 2 * 1024 * 1024;
const MAX_WIRE_BATCH_FRAMES = 4_096;

export function webSocketUrl(serverUrl: string, appId: string): string {
  return httpUrlToWs(serverUrl, appId);
}

export function encodeWebSocketFrameBatch(frames: readonly Uint8Array[]): Uint8Array {
  assertWebSocketFrameBatch(frames);
  const writer = new PostcardWriter();
  writer.vec((itemWriter, index) => itemWriter.bytes(frames[index]!), frames.length);
  const batch = writer.finish();
  if (batch.byteLength > MAX_WIRE_FRAME_BYTES) {
    throw new Error(
      `websocket frame batch exceeds maximum length of ${MAX_WIRE_FRAME_BYTES} bytes`,
    );
  }
  return batch;
}

export function decodeWebSocketFrameBatch(batch: Uint8Array): Uint8Array[] {
  if (batch.byteLength > MAX_WIRE_FRAME_BYTES) {
    throw new Error(
      `websocket frame batch exceeds maximum length of ${MAX_WIRE_FRAME_BYTES} bytes`,
    );
  }
  const reader = new PostcardReader(batch);
  const count = reader.u64();
  if (count === 0 || count > MAX_WIRE_BATCH_FRAMES) {
    throw new Error(`websocket frame batch exceeds frame-count limit of ${MAX_WIRE_BATCH_FRAMES}`);
  }

  // Do not use `readVec`: its Array.from({ length }) allocates against the
  // untrusted count before a protocol adapter can apply this carrier limit.
  const frames: Uint8Array[] = [];
  for (let index = 0; index < count; index += 1) {
    frames.push(reader.bytesAtMost(MAX_WIRE_FRAME_BYTES, "websocket frame"));
  }
  assertReaderDone(reader, "websocket frame batch");
  return frames;
}

function assertWebSocketFrameBatch(frames: readonly Uint8Array[]): void {
  if (frames.length === 0 || frames.length > MAX_WIRE_BATCH_FRAMES) {
    throw new Error(`websocket frame batch exceeds frame-count limit of ${MAX_WIRE_BATCH_FRAMES}`);
  }
  for (const frame of frames) {
    if (frame.byteLength > MAX_WIRE_FRAME_BYTES) {
      throw new Error(`websocket frame exceeds maximum length of ${MAX_WIRE_FRAME_BYTES} bytes`);
    }
  }
}

export function encodeWireClientHello(features = CLIENT_WIRE_FEATURES): Uint8Array {
  assertWireFeatures(features, "client wire features");
  const writer = new PostcardWriter();
  writer.u64(0); // WireFrame::Hello
  writer.u64(MIN_WIRE_PROTOCOL_VERSION); // min_protocol_version
  writer.u64(MAX_WIRE_PROTOCOL_VERSION); // max_protocol_version
  writer.u64(features);
  writer.u64(0); // WirePeerRole::Client
  // A client is not an authority. The server still binds its authenticated
  // identity and a fresh server epoch, which the client uses to validate
  // current-row receipts without asserting an authority of its own.
  writer.none(); // WireHello::authority
  return writer.finish();
}

/**
 * A server's frames are told apart by their first byte, as the Rust client
 * does (`CorpusReader::Client` in `crates/jazz/layers/db/src/sync.rs`): 0 is
 * a `Hello`, 1 an `Error`, anything else a sync message or a part of one
 * split across frames. A part starts with a marker byte (0xFF, or 0xFE for
 * the last) and then arbitrary message bytes, so it must not be read as a
 * postcard tag: `0xFE 0x00` reads as a non-minimal varint.
 */
const WIRE_HELLO_TAG = 0;
const WIRE_ERROR_TAG = 1;

/**
 * Classify a `Hello`. Only the tag and version range are shared across wire
 * versions; the rest of the body is read exactly when the range is this
 * version's, and a foreign-version Hello is left to `decodeServerHello` to
 * report as a version mismatch (SPEC 8 §8.1.1).
 */
export function isWireHello(frame: Uint8Array): boolean {
  if (frame[0] !== WIRE_HELLO_TAG) return false;
  const reader = new PostcardReader(frame);
  reader.u64();
  const { min, max } = readWireHelloVersionRange(reader);
  if (min === WIRE_PROTOCOL_VERSION && max === WIRE_PROTOCOL_VERSION) {
    readWireHelloBodyAfterRangeExact(reader);
  }
  return true;
}

export function isWireError(frame: Uint8Array): boolean {
  if (frame[0] !== WIRE_ERROR_TAG) return false;
  decodeWireError(frame);
  return true;
}

/**
 * Decode an `Error` frame. To a client that offered
 * `FEATURE_TYPED_ERROR_REASON`, a server may end its body with the refusal's
 * reason (`wire-error-reason-v1`); the message is length-prefixed, so it is
 * read when bytes remain.
 */
export function decodeWireError(frame: Uint8Array): WireError {
  const reader = new PostcardReader(frame);
  const tag = reader.u64();
  if (tag !== WIRE_ERROR_TAG) throw new Error(`expected WireFrame::Error, got tag ${tag}`);
  const error: WireError = {
    code: wireErrorCodeName(reader.u64()),
    retry: wireRetryName(reader.u64()),
    message: reader.string(),
  };
  if (!reader.done()) error.reason = wireErrorReasonName(reader.u64());
  assertReaderDone(reader, "WireFrame::Error");
  return error;
}

/**
 * Why the server refused this client's credential. A server that named its
 * reason is taken at its word; an older one's message is read, as before.
 */
export function wireAuthFailureReason(error: WireError): AuthFailureReason | null {
  if (error.code !== "auth_failed") return null;
  if (error.reason === "reauthenticate") return "invalid";
  const named = error.reason !== undefined && !error.reason.startsWith("unknown:");
  return mapAuthReason(named ? error.reason! : error.message);
}

export class WebSocketCarrier {
  readonly url: string;
  private readonly socket: BrowserWebSocket;
  private readonly onFrame: WebSocketFrameHandler;
  private readonly onError?: WebSocketErrorHandler;
  private readonly onTerminal?: WebSocketTerminalHandler;
  private readonly localFeatures: number;
  private readonly opened: Promise<WebSocketNegotiation>;
  private resolveNegotiation!: (value: WebSocketNegotiation) => void;
  private rejectNegotiation!: (reason: unknown) => void;
  private negotiated = false;
  /** The features the server's `Hello` negotiated, once it arrived. */
  private negotiatedFeatures: number | undefined;
  /** Whether the prelude and Hello went out, after which frames may follow. */
  private helloSent = false;
  /** Frames sent ahead before the Hello went out, oldest first (`sendAhead`). */
  private ahead: (readonly Uint8Array[])[] = [];
  private closing = false;
  private terminated = false;
  private lastInbound = performance.now();
  /** Messages received whose handling hasn't finished yet. */
  private handlingMessages = 0;
  /**
   * A socket's error and close that came while messages were still being
   * handled, reported once the last of them is: the HTTP stream hands a
   * backend's last message and its close over in one read, and a refusal
   * (`auth_failed`, say after `jazz.revokeUser`) read after the close would
   * count as a dropped connection, retried for good. With no message being
   * handled, they are reported at once, from the event itself.
   */
  private afterMessages: Array<() => void> = [];
  private silenceTimer: ReturnType<typeof setTimeout> | undefined;
  private handshakeTimer: ReturnType<typeof setTimeout> | undefined;
  private coreBusyTimer: ReturnType<typeof setTimeout> | undefined;
  private readonly coreBusyTimeoutMs: number;
  private readonly onCoreFrame: WebSocketCarrierOptions["onCoreFrame"];
  /** What the core said it waits on, from its last `Progress`. */
  private coreWaitedMs = 0;
  /**
   * A `RenewSoon` the backend sent ahead of the core's hello, applied once
   * the hello arrives (see `handleMessage`), with when it came.
   */
  private renewSoonBeforeHello: { session: string; renewInMs: number; at: number } | undefined;
  /** Whether the socket opened (DNS, TCP, TLS and the upgrade done). */
  private socketOpened = false;
  /** When the current handshake window started. */
  private handshakeStartedAt = 0;
  /** How long this process was suspended during the current handshake window. */
  private handshakeSuspendedMs = 0;
  /** Whether the silence watch saw a suspension the link hasn't been heard from since. */
  private silenceAfterSuspend = false;
  /** Where to renew this session in place, when it rides on the app's cookie. */
  private readonly renewalUrl: string | null;
  private renewalTimer: ReturnType<typeof setTimeout> | undefined;

  constructor(options: WebSocketCarrierOptions) {
    this.url = options.endpointUrl;
    const WebSocketCtor =
      options.WebSocket ?? inProcessWebSocketFor(this.url) ?? defaultWebSocketConstructor(this.url);
    this.onFrame = options.onFrame;
    this.onError = options.onError;
    this.onTerminal = options.onTerminal;
    this.localFeatures =
      (options.features ?? CLIENT_WIRE_FEATURES) |
      FEATURE_HEARTBEAT |
      FEATURE_TYPED_ERROR_REASON |
      FEATURE_EARLY_ACCEPT;
    this.coreBusyTimeoutMs = options.coreBusyTimeoutMs ?? CORE_BUSY_TIMEOUT_MS;
    this.onCoreFrame = options.onCoreFrame;
    this.renewalUrl = isCookieSessionAuth(options.authJson) ? renewalUrlFor(this.url) : null;
    assertWireFeatures(this.localFeatures, "client wire features");
    this.socket = new WebSocketCtor(this.url);
    this.socket.binaryType = "arraybuffer";
    const handshakeTimeoutMs = options.handshakeTimeoutMs ?? HANDSHAKE_TIMEOUT_MS;
    if (defersConnect(this.socket)) {
      this.socket.addEventListener("connecting", () => this.watchHandshake(handshakeTimeoutMs));
      this.socket.addEventListener("waking", () => {
        clearTimeout(this.handshakeTimer);
        clearTimeout(this.coreBusyTimer);
        this.coreBusyTimer = undefined;
      });
    } else {
      this.watchHandshake(handshakeTimeoutMs);
    }
    this.opened = new Promise<WebSocketNegotiation>((resolve, reject) => {
      this.resolveNegotiation = resolve;
      this.rejectNegotiation = reject;
    });
    void waitForOpen(this.socket).then(
      () => {
        this.socketOpened = true;
        if (this.closing) return;
        this.socket.send(
          encodeWebSocketPrelude(
            options.authJson ?? "{}",
            options.peerIdentity,
            options.requestedLink,
            this.renewalUrl !== null,
          ),
        );
        this.socket.send(encodeWebSocketFrameBatch([encodeWireClientHello(this.localFeatures)]));
        this.helloSent = true;
        for (const frames of this.ahead.splice(0)) this.write(frames);
      },
      (error) => {
        this.reportTerminal({
          code: "websocket_error",
          retry: "later",
          message: error instanceof Error ? error.message : String(error),
        });
        this.close();
      },
    );
    const reportAfterMessages = (run: () => void) => {
      if (this.handlingMessages === 0) run();
      else this.afterMessages.push(run);
    };
    this.socket.addEventListener("message", (event) => {
      this.lastInbound = performance.now();
      this.silenceAfterSuspend = false;
      this.handlingMessages += 1;
      void this.handleMessage(event.data)
        .catch((error) => {
          this.reportTerminal(
            {
              code: "protocol_error",
              retry: "never",
              message: error instanceof Error ? error.message : String(error),
            },
            undefined,
            false,
          );
          this.close();
        })
        .finally(() => {
          this.handlingMessages -= 1;
          if (this.handlingMessages > 0) return;
          for (const run of this.afterMessages.splice(0)) run();
        });
    });
    this.socket.addEventListener("error", (event) =>
      reportAfterMessages(() =>
        this.reportTerminal({
          code: "websocket_error",
          retry: "later",
          // A native socket's error event says nothing; the HTTP stream and a
          // backend client's failed upgrade hand an Error that does.
          message: event instanceof Error ? event.message : "websocket transport error",
        }),
      ),
    );
    this.socket.addEventListener("close", (event) => {
      const close = websocketCloseDetails(event);
      reportAfterMessages(() =>
        this.reportTerminal({
          code: "websocket_closed",
          retry: "later",
          message: `websocket closed (code=${close.code ?? "unknown"}, reason=${close.reason ?? "none"})`,
        }),
      );
    });
  }

  async send(frame: Uint8Array): Promise<void> {
    await this.sendBatch([frame]);
  }

  async sendBatch(frames: readonly Uint8Array[]): Promise<void> {
    await this.ready();
    this.write(frames);
  }

  /**
   * Send `frames` right behind this connection's `Hello`, without waiting
   * for the server's: the server reads nothing past a client's `Hello`
   * until it admitted the connection and said hello itself, then reads on
   * in order, and a connection it refuses never reads them (SPEC §8.1.2).
   * Frames sent ahead go out in the order of the calls, also once
   * negotiated (a `sendBatch` waiting for the server's `Hello` may go out
   * after them). On a connection that closes before its `Hello` went out,
   * they are dropped.
   */
  sendAhead(frames: readonly Uint8Array[]): void {
    if (this.closing || this.terminated) return;
    if (this.helloSent) this.write(frames);
    else this.ahead.push(frames);
  }

  /** Write `frames` to the socket, in as few batches as the limits allow. */
  private write(frames: readonly Uint8Array[]): void {
    let batch: Uint8Array[] = [];
    let batchBytes = POSTCARD_BATCH_LENGTH_RESERVE;
    for (const frame of frames) {
      const frameBytes = frame.byteLength + POSTCARD_FRAME_LENGTH_RESERVE;
      if (
        batch.length > 0 &&
        (batch.length >= MAX_WIRE_BATCH_FRAMES ||
          batchBytes + frameBytes > MAX_WEBSOCKET_BATCH_BYTES)
      ) {
        this.socket.send(encodeWebSocketFrameBatch(batch));
        batch = [];
        batchBytes = POSTCARD_BATCH_LENGTH_RESERVE;
      }
      batch.push(frame);
      batchBytes += frameBytes;
    }
    if (batch.length > 0) {
      this.socket.send(encodeWebSocketFrameBatch(batch));
    }
  }

  ready(): Promise<WebSocketNegotiation> {
    return this.opened;
  }

  get hasNegotiated(): boolean {
    return this.negotiated;
  }

  /** The negotiated features, as `ready()` resolves with them, from the
   * moment the server's `Hello` is read; `undefined` before. */
  get features(): number | undefined {
    return this.negotiatedFeatures;
  }

  close(): void {
    if (this.closing) return;
    this.closing = true;
    this.ahead = [];
    clearTimeout(this.silenceTimer);
    clearTimeout(this.handshakeTimer);
    clearTimeout(this.coreBusyTimer);
    clearTimeout(this.renewalTimer);
    this.reportTerminal(
      {
        code: "websocket_closed",
        retry: "never",
        message: "websocket closed before server hello",
      },
      new Error("websocket closed before server hello"),
      false,
      false,
    );
    try {
      this.socket.close();
    } catch {
      // Node's undici WebSocket can throw while already closing; intentional
      // shutdown should not be reported as a transport failure.
    }
  }

  private reportTerminal(
    error: WireError,
    negotiationError = new Error(error.message),
    notifyError = true,
    notifyTerminal = true,
  ): void {
    if (this.terminated) return;
    this.terminated = true;
    clearTimeout(this.silenceTimer);
    clearTimeout(this.handshakeTimer);
    clearTimeout(this.coreBusyTimer);
    clearTimeout(this.renewalTimer);
    this.rejectNegotiation(negotiationError);
    if (notifyError) this.onError?.(error);
    if (notifyTerminal) this.onTerminal?.(error);
  }

  /**
   * Give the attempt up when the server has not said hello within
   * `timeoutMs`, as a dropped socket (`websocket_silent`), so the link
   * retries and, past its reporting window, publishes the outage. The
   * timeout is confirmed a moment later, so a hello that a frozen page held
   * back is delivered before it counts. Starting it again (a socket that
   * defers its connection starts another) restarts the window.
   */
  private watchHandshake(timeoutMs: number): void {
    clearTimeout(this.handshakeTimer);
    clearTimeout(this.coreBusyTimer);
    this.coreBusyTimer = undefined;
    if (this.negotiated || this.terminated) return;
    this.handshakeStartedAt = performance.now();
    this.handshakeSuspendedMs = 0;
    this.awakeTimer(
      timeoutMs,
      (timer) => (this.handshakeTimer = timer),
      (suspendedMs) => (this.handshakeSuspendedMs += suspendedMs),
      () => {
        if (this.negotiated || this.terminated) return;
        this.reportTerminal({
          code: "websocket_silent",
          retry: "later",
          message: this.handshakeTimeoutMessage(timeoutMs),
        });
        this.close();
      },
    );
  }

  /**
   * Run `fire` once `ms` have passed and then a confirmation window of
   * {@link HEARTBEAT_CONFIRM_MS} the process was awake for throughout. A
   * timer that fires late saw the process suspended: it waits for another
   * confirmation, so that the socket events the suspension held back (an
   * `open`, the server's hello, a close) are delivered first. A Node process
   * runs expired timers before it reads its sockets, so a confirmation armed
   * just before a suspension would otherwise fire first on resume, and give
   * up a connection whose answer is already waiting (a serverless function
   * frozen between short requests).
   */
  private awakeTimer(
    ms: number,
    keep: (timer: ReturnType<typeof setTimeout>) => void,
    onSuspended: (suspendedMs: number) => void,
    fire: () => void,
  ): void {
    let due = performance.now() + ms;
    let confirming = false;
    const check = () => {
      const now = performance.now();
      const late = now - due;
      const suspended = lateFromSuspension(late);
      if (suspended) onSuspended(late);
      if (!confirming || suspended) {
        confirming = true;
        due = now + HEARTBEAT_CONFIRM_MS;
        keep(setTimeout(check, HEARTBEAT_CONFIRM_MS));
        return;
      }
      fire();
    };
    keep(setTimeout(check, ms));
  }

  /** Why an attempt timed out: the step it was stuck in, and any suspension. */
  private handshakeTimeoutMessage(timeoutMs: number): string {
    const step = this.socketOpened
      ? "the socket opened, but the server sent no hello"
      : "the socket never opened: DNS, TCP, TLS or the upgrade didn't finish";
    const elapsed = performance.now() - this.handshakeStartedAt;
    const suspended =
      this.handshakeSuspendedMs >= 1_000
        ? `; this process was suspended for ${Math.round(this.handshakeSuspendedMs / 1000)} s of ${Math.round(elapsed / 1000)} s`
        : "";
    return `the server did not answer the connection within ${Math.round(timeoutMs / 1000)} s (${step}${suspended})`;
  }

  /**
   * Renew this session in place at the time the backend named: one ordinary
   * request to the backend (where its auth may refresh the cookie), whose
   * answer carries a ticket sent back over this socket. A renewal that
   * fails does nothing: the backend then ends the session at its expiry
   * and this client connects again, as without renewal.
   */
  private scheduleRenewal({ session, renewInMs }: { session: string; renewInMs: number }): void {
    clearTimeout(this.renewalTimer);
    const url = this.renewalUrl;
    if (!url) return;
    this.renewalTimer = setTimeout(
      () => {
        this.renewalTimer = undefined;
        if (this.closing || this.terminated) return;
        void requestSessionRenewal(url, session)
          .then((ticket) => {
            if (!ticket || this.closing || this.terminated) return;
            return this.send(encodeRenewFrame(ticket));
          })
          .catch(() => {});
      },
      Math.min(renewInMs, 2 ** 31 - 1),
    );
  }

  /** Give the link up once the server has sent nothing, not even a
   * heartbeat, for {@link HEARTBEAT_SILENCE_MS}. Checked against the time
   * of the last message, so a timer the browser throttled judges the
   * silence it actually saw; a silence past the limit is confirmed a moment
   * later, after any messages a frozen page held back were delivered. */
  private watchSilence(confirming = false, due = performance.now()): void {
    clearTimeout(this.silenceTimer);
    if (this.closing || this.terminated) return;
    const now = performance.now();
    // A check that comes late saw this process suspended. A live link has a
    // heartbeat waiting by then, so a shorter silence gives it away.
    const suspended = lateFromSuspension(now - due);
    if (suspended) this.silenceAfterSuspend = true;
    const limit = this.silenceAfterSuspend ? SUSPENDED_SILENCE_MS : HEARTBEAT_SILENCE_MS;
    const silentFor = now - this.lastInbound;
    if (silentFor >= limit && (!confirming || suspended)) {
      this.silenceTimer = setTimeout(
        () => this.watchSilence(true, now + HEARTBEAT_CONFIRM_MS),
        HEARTBEAT_CONFIRM_MS,
      );
      return;
    }
    if (silentFor >= limit) {
      this.reportTerminal({
        code: "websocket_silent",
        retry: "later",
        message: `the server sent nothing for ${Math.round(silentFor / 1000)} s, not even a heartbeat`,
      });
      this.close();
      return;
    }
    const wait = Math.min(SILENCE_CHECK_MS, limit - silentFor);
    this.silenceTimer = setTimeout(() => this.watchSilence(false, now + wait), wait);
  }

  /**
   * The core sent an early frame, so it is reachable: the handshake timer
   * (which measures reachability only) stops, and the wait for its hello is
   * bounded by {@link CORE_BUSY_TIMEOUT_MS} instead, ending as `core_busy`.
   */
  private coreAnswered(frame: "accepted" | "progress"): void {
    this.onCoreFrame?.(frame);
    if (this.negotiated || this.terminated) return;
    clearTimeout(this.handshakeTimer);
    if (this.coreBusyTimer !== undefined) return;
    const timeoutMs = this.coreBusyTimeoutMs;
    // Like the handshake timer, it counts only time this process was awake
    // (a frozen serverless function's suspension isn't the core's delay).
    this.awakeTimer(
      timeoutMs,
      (timer) => (this.coreBusyTimer = timer),
      () => {},
      () => {
        if (this.negotiated || this.terminated) return;
        this.reportTerminal({
          code: "core_busy",
          retry: "later",
          message:
            `the core accepted the connection but stayed busy: no hello within ${Math.round(timeoutMs / 1000)} s` +
            (this.coreWaitedMs > 0
              ? ` (it reported waiting ${Math.round(this.coreWaitedMs / 1000)} s on its store)`
              : ""),
        });
        this.close();
      },
    );
  }

  private async handleMessage(data: unknown): Promise<void> {
    for (const frame of decodeWebSocketFrameBatch(await bytesFromWebSocketMessage(data))) {
      if (this.closing) return;
      if (isWireHello(frame)) {
        if (this.negotiated) continue;
        this.negotiated = true;
        clearTimeout(this.handshakeTimer);
        clearTimeout(this.coreBusyTimer);
        this.onCoreFrame?.("hello");
        const negotiation = decodeServerHello(frame, this.localFeatures);
        if ((negotiation.features & FEATURE_HEARTBEAT) !== 0) this.watchSilence();
        this.negotiatedFeatures =
          negotiation.features &
          ~FEATURE_HEARTBEAT &
          ~FEATURE_TYPED_ERROR_REASON &
          ~FEATURE_EARLY_ACCEPT;
        this.resolveNegotiation({ ...negotiation, features: this.negotiatedFeatures });
        const early = this.renewSoonBeforeHello;
        if (early) {
          this.renewSoonBeforeHello = undefined;
          this.scheduleRenewal({
            session: early.session,
            renewInMs: Math.max(0, early.renewInMs - (performance.now() - early.at)),
          });
        }
        continue;
      }
      if (this.negotiated && frame.byteLength === 1 && frame[0] === WIRE_FRAME_HEARTBEAT) {
        continue;
      }
      // The backend's word on when to renew this session in place: only ever
      // sent to a carrier that asked for it, and never handed to the core.
      if (this.renewalUrl && isRenewSoonFrame(frame)) {
        if (this.negotiated) {
          this.scheduleRenewal(decodeRenewSoonFrame(frame));
        } else {
          // A backend that predates early frames tells its client to renew
          // right behind the core's first message, which a new core makes
          // `Accepted`: held for the hello, not a protocol error.
          this.renewSoonBeforeHello = { ...decodeRenewSoonFrame(frame), at: performance.now() };
        }
        continue;
      }
      if (!this.negotiated && frame[0] === WIRE_FRAME_ACCEPTED && frame.byteLength === 1) {
        this.coreAnswered("accepted");
        continue;
      }
      if (!this.negotiated && frame[0] === WIRE_FRAME_PROGRESS) {
        this.coreWaitedMs = decodeProgressWaitedMs(frame);
        this.coreAnswered("progress");
        continue;
      }
      if (!this.negotiated) {
        if (isWireError(frame)) {
          const error = decodeWireError(frame);
          if (wireAuthFailureReason(error)) {
            this.reportTerminal(
              error,
              new Error(`websocket authentication failed before server hello: ${error.message}`),
            );
            this.close();
            return;
          }
          this.reportTerminal(error, new PreHelloWireError(error));
          this.close();
          return;
        }
        this.reportTerminal(
          {
            code: "protocol_error",
            retry: "never",
            message: "websocket received semantic frame before server hello",
          },
          undefined,
          false,
        );
        this.close();
        return;
      }
      if (isWireError(frame)) {
        const error = decodeWireError(frame);
        if (isReconnectLaterWireError(error)) {
          this.reportTerminal(error);
          this.close();
          return;
        }
        this.onError?.(error);
        continue;
      }
      this.onFrame(frame);
    }
  }
}

/** The `waited_ms` of a `Progress` frame (`wire-early-accept-v1`): tag 9, stage, `waited_ms`. */
function decodeProgressWaitedMs(frame: Uint8Array): number {
  const reader = new PostcardReader(frame);
  reader.u64(); // WireFrame::Progress
  reader.u64(); // stage: a tag this client doesn't know is busy too
  return Number(reader.u64());
}

function decodeServerHello(
  frame: Uint8Array,
  localFeatures = CLIENT_WIRE_FEATURES,
): WebSocketNegotiation {
  const reader = new PostcardReader(frame);
  if (reader.u64() !== 0) throw new Error("expected WireFrame::Hello");
  // The version range comes first in every wire version; the rest of the
  // body is version-scoped, so check the range before reading it.
  const { min, max } = readWireHelloVersionRange(reader);
  if (min !== WIRE_PROTOCOL_VERSION || max !== WIRE_PROTOCOL_VERSION) {
    throw new Error(
      `server must advertise exactly wire protocol ${WIRE_PROTOCOL_VERSION}, got ${min}..=${max}`,
    );
  }
  const { features, role, authority } = readWireHelloBodyAfterRangeExact(reader);
  const unsupportedFeatures = features & ~BigInt(localFeatures);
  if (unsupportedFeatures !== 0n) {
    throw new Error(
      `server accepted unsupported wire features 0x${unsupportedFeatures.toString(16)}`,
    );
  }
  if (role !== 1) throw new Error("expected WirePeerRole::Core server hello");
  return { protocolVersion: WIRE_PROTOCOL_VERSION, features: Number(features), authority };
}

function assertWireFeatures(features: number, label: string): void {
  if (!Number.isSafeInteger(features) || features < 0 || features > 0xffff_ffff) {
    throw new Error(`${label} must be an unsigned 32-bit integer, got ${features}`);
  }
}

function readWireHelloVersionRange(reader: PostcardReader): { min: number; max: number } {
  return { min: reader.u64(), max: reader.u64() };
}

function readWireHelloBodyAfterRangeExact(reader: PostcardReader): {
  features: bigint;
  role: number;
  authority?: { node: Uint8Array; epoch: bigint };
} {
  const features = reader.u64BigInt();
  const role = reader.u64();
  const authority = reader.option((value) => {
    const node = value.bytes();
    if (node.byteLength !== 16) {
      throw new Error(`WireHello.authority.node must be exactly 16 bytes, got ${node.byteLength}`);
    }
    return { node, epoch: value.u64BigInt() };
  });
  assertReaderDone(reader, "WireFrame::Hello");
  return { features, role, authority };
}

function assertReaderDone(reader: PostcardReader, payload: string): void {
  if (!reader.done()) throw new Error(`${payload} has trailing postcard bytes`);
}

function websocketCloseDetails(event: unknown): { code?: number; reason?: string } {
  if (!event || typeof event !== "object") return {};
  const close = event as { code?: unknown; reason?: unknown };
  return {
    code: typeof close.code === "number" ? close.code : undefined,
    reason: typeof close.reason === "string" ? close.reason : undefined,
  };
}

export function encodeWebSocketPrelude(
  authJson: string,
  peerIdentity: Uint8Array,
  requestedLink?: "scope_isolated_client_relay",
  renewal = false,
): string {
  const auth = JSON.parse(authJson) as Record<string, unknown>;
  const peerAuthor = new Utf8Decoder().decode(peerIdentity);
  const sub = authSub(auth) ?? canonicalAuthorSubjectPart(peerAuthor) ?? peerAuthor;
  return JSON.stringify({
    peer_identity: peerAuthor,
    ...auth,
    auth: { ...auth, sub },
    sub,
    ...(requestedLink ? { requested_link: requestedLink } : {}),
    // A core ignores unknown top-level fields; an app backend that renews
    // sessions in place takes this out before the core sees the prelude.
    ...(renewal ? { [SESSION_RENEWAL_PRELUDE_FIELD]: 1 } : {}),
  });
}

/**
 * Whether `authJson` is a browser's sync session on the app's cookie: it
 * states a backend session and no credential of its own, so the app's
 * backend decides who it is from the request's cookies.
 */
function isCookieSessionAuth(authJson: string | undefined): boolean {
  if (!authJson) return false;
  try {
    const auth = JSON.parse(authJson) as Record<string, unknown>;
    return (
      auth.backend_session != null &&
      auth.jwt_token == null &&
      auth.admin_secret == null &&
      auth.backend_secret == null
    );
  } catch {
    return false;
  }
}

/**
 * How long a renewal may hold the other windows back, at most: a request
 * that hangs longer (a frozen page) lets them ask. Its own request is never
 * aborted, so a rotated cookie the backend already set still lands.
 */
const SESSION_RENEWAL_TURN_MS = 30_000;

async function requestSessionRenewal(url: string, session: string): Promise<string | null> {
  return oneWindowAtATime(sessionRefreshLockName(url), () => renewalRequest(url, session));
}

/**
 * Run `request` while holding a Web Lock named `name`, so the windows (and
 * workers) of one browser renew one after another: each request carries the
 * cookie the one before it refreshed, and a single-use refresh token is
 * spent once. Held for at most {@link SESSION_RENEWAL_TURN_MS}; without
 * Web Locks, it just runs.
 */
async function oneWindowAtATime<T>(name: string, request: () => Promise<T>): Promise<T> {
  const locks = (globalThis.navigator as { locks?: LockManager } | undefined)?.locks;
  if (!locks) return request();
  let started: Promise<T> | undefined;
  const run = () => (started ??= request());
  try {
    await locks.request(name, () => {
      let turn: ReturnType<typeof setTimeout> | undefined;
      return Promise.race([
        run().catch(() => undefined),
        new Promise<void>((done) => {
          turn = setTimeout(done, SESSION_RENEWAL_TURN_MS);
        }),
      ]).finally(() => clearTimeout(turn));
    });
  } catch {
    // Locks unavailable here after all (an opaque origin): ask anyway.
  }
  return run();
}

async function renewalRequest(url: string, session: string): Promise<string | null> {
  try {
    const response = await fetchFor(url)(url, {
      method: "POST",
      credentials: "same-origin",
      redirect: "error",
      headers: { [SESSION_RENEWAL_HEADER]: session },
    });
    if (!response.ok) return null;
    const answer = (await response.json()) as { renewal?: unknown };
    return typeof answer.renewal === "string" ? answer.renewal : null;
  } catch {
    return null;
  }
}

/** Project only policy metadata after the server has admitted this credential.
 * This does not authenticate a JWT or grant a different native identity.
 */
export function policyClaimsForAdmittedWebSocket(authJson: string): Record<string, unknown> {
  const auth = JSON.parse(authJson) as Record<string, unknown>;
  if (auth.admin_secret) return {};
  if (typeof auth.backend_secret === "string") {
    const session = auth.backend_session;
    const claims =
      session && typeof session === "object" ? (session as { claims?: unknown }).claims : undefined;
    return claims && typeof claims === "object" && !Array.isArray(claims)
      ? (claims as Record<string, unknown>)
      : {};
  }
  if (typeof auth.jwt_token !== "string") return {};
  const payload = parseJwtPayload(auth.jwt_token);
  if (!payload) return {};
  if (payload.iss === "urn:jazz:local-first" || payload.iss === "urn:jazz:anonymous") {
    const { jazz_pub_key: _proof, ...claims } = payload;
    return policyClaimsFromJwtPayload(claims);
  }
  return policyClaimsFromJwtPayload(payload);
}

/**
 * Pick the logical author asserted by a client WebSocket connection.
 *
 * `peerIdentity` on a native runtime is the verified logical author that
 * opened its raw-core storage handle. A WebSocket still derives the assertion
 * from the credential's full issuer and subject pair. An account-bound runtime
 * retains its account only when that pair matches; the server independently
 * verifies the registry assignment.
 *
 * An admin credential is the sessionless SYSTEM authority. Other credentials
 * without a usable session subject retain the caller's transport identity and
 * cannot accidentally fall back to the historical bare-sub wire representation.
 */
export function peerIdentityForWebSocketAuth(
  authJson: string,
  fallbackIdentity: Uint8Array,
): Uint8Array {
  const auth = JSON.parse(authJson) as Record<string, unknown>;
  // Admin and credential-only backend connections are trusted SYSTEM serving
  // authorities. Their raw-core backend opens already use this identity, and
  // the WebSocket prelude must agree: otherwise the server attaches remote query
  // coverage as the adapter's incidental local fallback author and evaluates
  // row policies for that author. Admin admission is always sessionless; a
  // backend session remains an explicit end-user serving subject and is handled
  // by `canonicalAuthorForWebSocketAuth`.
  if (
    typeof auth.admin_secret === "string" ||
    (typeof auth.backend_secret === "string" && !hasUsableBackendSession(auth))
  ) {
    return new TextEncoder().encode(canonicalAuthorSubject("urn:jazz:system", "system"));
  }
  const canonical = canonicalAuthorForWebSocketAuth(auth);
  let existing: ReturnType<typeof parseCanonicalAuthorSubject> = null;
  try {
    existing = parseCanonicalAuthorSubject(
      new Utf8Decoder({ fatal: true }).decode(fallbackIdentity),
    );
  } catch {
    // Non-author transport identities have no account association to preserve.
  }
  if (existing?.account_id && canonical) {
    const credential = parseCanonicalAuthorSubject(canonical)!;
    if (
      credential.issuer !== existing.issuer ||
      credential.user_id !== existing.user_id ||
      (credential.account_id !== undefined && credential.account_id !== existing.account_id)
    ) {
      throw new Error("WebSocket credential must match the context account identity");
    }
    return fallbackIdentity;
  }
  return canonical ? new TextEncoder().encode(canonical) : fallbackIdentity;
}

/**
 * Normalize credentials at the native transport boundary. A backend open is
 * SYSTEM unless it deliberately supplies a backend session; an incidental
 * bearer token would otherwise make the server select Session admission while
 * the local raw-core database remains SYSTEM.
 */
export function normalizeBackendWebSocketAuth(authJson: string): string {
  const auth = JSON.parse(authJson) as Record<string, unknown>;
  if (
    typeof auth.backend_secret === "string" &&
    !auth.admin_secret &&
    !hasUsableBackendSession(auth)
  ) {
    delete auth.jwt_token;
  }
  return JSON.stringify(auth);
}

function hasUsableBackendSession(auth: Record<string, unknown>): boolean {
  const session = auth.backend_session as { issuer?: unknown; user_id?: unknown } | null;
  return (
    session !== null &&
    typeof session === "object" &&
    !Array.isArray(session) &&
    typeof session.issuer === "string" &&
    typeof session.user_id === "string" &&
    isUsableSubject(session.issuer) &&
    isUsableSubject(session.user_id)
  );
}

/**
 * Whether a credential names the principal it connects as (a user, or the
 * system for admin and backend secrets). Without one, the connection uses the
 * store's own identity (see `peerIdentityForWebSocketAuth`).
 */
export function webSocketAuthNamesPrincipal(authJson: string): boolean {
  const auth = JSON.parse(authJson) as Record<string, unknown>;
  return (
    typeof auth.admin_secret === "string" ||
    typeof auth.backend_secret === "string" ||
    canonicalAuthorForWebSocketAuth(auth) !== null
  );
}

function canonicalAuthorForWebSocketAuth(auth: Record<string, unknown>): string | null {
  // Admin admission is intentionally sessionless and takes precedence over
  // every other field in the server route. Do not let an incidental (or
  // attacker-controlled) bearer payload change its peer identity/cap bucket.
  if (typeof auth.admin_secret === "string") return null;

  // `backend_session` is only accepted by the server together with a valid
  // backend secret. It carries the same public Session wire fields as a
  // server-side impersonation request, so it uses the same canonical author.
  // It also has the server's highest session-authentication precedence.
  if (typeof auth.backend_secret === "string" && hasUsableBackendSession(auth)) {
    const session = auth.backend_session as {
      issuer: string;
      user_id: string;
      account_id?: string;
    };
    return canonicalAuthorSubject(session.issuer, session.user_id, session.account_id);
  }

  if (typeof auth.jwt_token === "string") {
    const payload = parseJwtPayload(auth.jwt_token);
    const issuer = typeof payload?.iss === "string" ? payload.iss : undefined;
    const subject = payload?.sub;
    if (
      typeof issuer === "string" &&
      typeof subject === "string" &&
      isUsableSubject(issuer) &&
      isUsableSubject(subject)
    ) {
      return canonicalAuthorSubject(issuer, subject);
    }
  }

  return null;
}

function canonicalAuthorSubjectPart(author: string): string | null {
  return parseCanonicalAuthorSubject(author)?.user_id ?? null;
}

async function bytesFromWebSocketMessage(data: unknown): Promise<Uint8Array> {
  if (data instanceof ArrayBuffer) return new Uint8Array(data);
  if (ArrayBuffer.isView(data)) {
    return new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
  }
  if (typeof Blob !== "undefined" && data instanceof Blob) {
    return new Uint8Array(await data.arrayBuffer());
  }
  throw new Error(`expected binary websocket message, got ${typeof data}`);
}

/** Same-origin endpoints fall back to the HTTP stream transport when the host
 * can't upgrade WebSockets (see `http-stream-socket.ts`). */
function defaultWebSocketConstructor(url: string): WebSocketConstructor {
  const native = browserWebSocketConstructor();
  return isSameOriginEndpoint(url) ? httpStreamFallbackWebSocket(native) : native;
}

function isSameOriginEndpoint(url: string): boolean {
  const location = (globalThis as { location?: { host?: string } }).location;
  if (!location?.host) return false;
  try {
    return new URL(url).host === location.host;
  } catch {
    return false;
  }
}

function browserWebSocketConstructor(): WebSocketConstructor {
  const candidate = (globalThis as { WebSocket?: WebSocketConstructor }).WebSocket;
  if (!candidate) {
    throw new Error("browser WebSocket is not available");
  }
  return candidate;
}

function wireErrorCodeName(tag: number): string {
  switch (tag) {
    case 0:
      return "unsupported_protocol_version";
    case 1:
      return "unsupported_feature";
    case 2:
      return "malformed_frame";
    case 3:
      return "auth_failed";
    case 4:
      return "backpressure";
    case 5:
      return "internal";
    case 6:
      return "not_ready";
    default:
      // A code from a newer server: still the server's refusal, which the
      // link retries rather than a frame it failed to read.
      return `unknown:${tag}`;
  }
}

/** `WireErrorReason` tags (encoding `wire-error-reason-v1`). Append-only. */
const WIRE_ERROR_REASON_TAGS = {
  expired: 0,
  missing: 1,
  invalid: 2,
  disabled: 3,
  revoked: 4,
  reauthenticate: 5,
  post_quantum_required: 6,
} as const;
export type WireErrorReasonName = keyof typeof WIRE_ERROR_REASON_TAGS;

/**
 * The features a client's `Hello` offered, from the websocket message that
 * carries it; null when the message is not a lone `Hello`. A backend that
 * relays a client (`createJazz`) reads this to answer the client in the
 * encoding it reads.
 */
export function clientHelloFeatures(message: Uint8Array): number | null {
  try {
    const frames = decodeWebSocketFrameBatch(message);
    if (frames.length !== 1 || frames[0]![0] !== WIRE_HELLO_TAG) return null;
    const reader = new PostcardReader(frames[0]!);
    reader.u64(); // WireFrame::Hello
    reader.u64(); // min_protocol_version
    reader.u64(); // max_protocol_version
    return reader.u64();
  } catch {
    return null;
  }
}

/**
 * A websocket message refusing a client's credential (`auth_failed`), naming
 * `reason` when the client's `Hello` offered `FEATURE_TYPED_ERROR_REASON`
 * (`wire-error-reason-v1`) and as the plain `Error` every client reads
 * otherwise. `clientFeatures` undefined: the client's `Hello` has not been
 * seen, so the plain one.
 */
export function encodeAuthFailedBatch(
  retry: "never" | "after_resume",
  message: string,
  reason: WireErrorReasonName,
  clientFeatures: number | undefined,
): Uint8Array {
  const frame = new PostcardWriter();
  frame.u64(WIRE_ERROR_TAG);
  frame.u64(3); // WireErrorCode::AuthFailed
  frame.u64(retry === "never" ? 0 : 2);
  frame.string(message);
  if (clientFeatures !== undefined && (clientFeatures & FEATURE_TYPED_ERROR_REASON) !== 0) {
    frame.u64(WIRE_ERROR_REASON_TAGS[reason]);
  }
  return encodeWebSocketFrameBatch([frame.finish()]);
}

/** `WireErrorReason` (encoding `wire-error-reason-v1`). */
function wireErrorReasonName(tag: number): string {
  switch (tag) {
    case 0:
      return "expired";
    case 1:
      return "missing";
    case 2:
      return "invalid";
    case 3:
      return "disabled";
    case 4:
      return "revoked";
    case 5:
      return "reauthenticate";
    case 6:
      return "post_quantum_required";
    default:
      // A reason from a newer server: still a refusal, read from its message.
      return `unknown:${tag}`;
  }
}

function wireRetryName(tag: number): string {
  switch (tag) {
    case 0:
      return "never";
    case 1:
      return "after_auth";
    case 2:
      return "after_resume";
    case 3:
      return "later";
    default:
      return `unknown:${tag}`;
  }
}

function waitForOpen(socket: BrowserWebSocket): Promise<void> {
  if (socket.readyState === 1) return Promise.resolve();
  return new Promise((resolve, reject) => {
    let settled = false;
    const settle = (callback: () => void): void => {
      if (settled) return;
      settled = true;
      callback();
    };
    socket.addEventListener("open", () => settle(resolve));
    socket.addEventListener("error", (event) => settle(() => reject(event)));
    socket.addEventListener("close", () =>
      settle(() => reject(new Error("websocket closed before open"))),
    );
  });
}

function authSub(auth: Record<string, unknown>): string | null {
  const directSub = auth.sub;
  if (typeof directSub === "string" && isUsableSubject(directSub)) return directSub;
  const jwtToken = auth.jwt_token;
  if (typeof jwtToken === "string") {
    const jwtSub = jwtSubject(jwtToken);
    if (jwtSub) return jwtSub;
  }
  const session = auth.backend_session;
  if (session && typeof session === "object") {
    const userId = (session as { user_id?: unknown }).user_id;
    if (typeof userId === "string" && isUsableSubject(userId)) return userId;
  }
  return null;
}

function jwtSubject(jwtToken: string): string | null {
  const parts = jwtToken.split(".");
  if (parts.length < 2) return null;
  try {
    const payload = JSON.parse(base64UrlDecode(parts[1]!)) as { sub?: unknown };
    return typeof payload.sub === "string" && isUsableSubject(payload.sub) ? payload.sub : null;
  } catch {
    return null;
  }
}

function base64UrlDecode(value: string): string {
  const normalized = value.replace(/-/g, "+").replace(/_/g, "/");
  const padded = normalized.padEnd(Math.ceil(normalized.length / 4) * 4, "=");
  if (typeof atob === "function") return atob(padded);
  return Buffer.from(padded, "base64").toString("binary");
}
