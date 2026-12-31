/**
 * Thin client frames (SPEC 8.14): `WireFrame::ThinRequest` and
 * `WireFrame::ThinResponse`, in the postcard layout of
 * `crates/jazz/layers/protocol/src/thin.rs`.
 */
import { PostcardReader, PostcardWriter } from "../runtime/native-runtime/native-codec.js";

/** Thin reads run on the server, which applies m.require before sending results. */
export const FEATURE_NULL_DEFAULTS = 1 << 24;
/** `FEATURE_THIN_RESULTS` in `crates/jazz/layers/protocol/src/wire.rs`. */
export const FEATURE_THIN_RESULTS = 1 << 10;
/** `FEATURE_THIN_VIEW_PARTIAL_UPDATES`: the server serves
 * `updateLargeValuesWithOptions` (partial-value updates through a branch view). */
export const FEATURE_THIN_VIEW_PARTIAL_UPDATES = 1 << 16;

/** `MAX_THIN_MESSAGE_BYTES` in `crates/jazz/layers/protocol/src/thin.rs`:
 * the most one thin request or response may take, split into parts. */
export const MAX_THIN_MESSAGE_BYTES = 32 * 1024 * 1024;
/** `MAX_WHOLE_THIN_FRAME_BYTES`: a wire frame, less the carrier batch's
 * prefixes. */
const MAX_WHOLE_THIN_FRAME_BYTES = 2 * 1024 * 1024 - 16;
const THIN_PART_BYTES = MAX_WHOLE_THIN_FRAME_BYTES - 16;

const WIRE_FRAME_THIN_REQUEST = 4;
const WIRE_FRAME_THIN_PART = 6;
const WIRE_FRAME_THIN_RESPONSE = 5;

/**
 * Options are the JSON objects the native bindings take; transactions are
 * named by their open transaction id text.
 */
export type ThinOp =
  | { type: "schema"; schema: Uint8Array }
  | { type: "subscribe"; query: Uint8Array; options: object }
  | { type: "unsubscribe"; subscription: number }
  | { type: "query"; query: Uint8Array; options: object; transaction?: string }
  | { type: "insert"; table: string; cells: Uint8Array; options: object; transaction?: string }
  | {
      type: "update";
      table: string;
      row: Uint8Array;
      patch: Uint8Array;
      options: object;
      transaction?: string;
    }
  | {
      type: "upsert";
      table: string;
      row: Uint8Array;
      cells: Uint8Array;
      options: object;
      transaction?: string;
    }
  | { type: "delete"; table: string; row: Uint8Array; options: object; transaction?: string }
  | {
      type: "restore";
      table: string;
      row: Uint8Array;
      cells?: Uint8Array;
      options: object;
      transaction?: string;
    }
  | {
      type: "updateLargeValues";
      table: string;
      row: Uint8Array;
      patch: Uint8Array;
      mutations: readonly unknown[];
      updatedAtMs?: number;
      transaction?: string;
    }
  | { type: "begin"; transaction: string; kind: string }
  | { type: "commit"; transaction: string }
  | { type: "rollback"; transaction: string }
  | { type: "captureSnapshot" }
  | {
      type: "beginStream";
      table: string;
      row: Uint8Array;
      cells: Uint8Array;
      column: string;
      mutation: string;
      options: object;
      transaction?: string;
    }
  | { type: "streamChunk"; stream: number; chunk: Uint8Array }
  | { type: "finishStream"; stream: number }
  | { type: "abortStream"; stream: number }
  | {
      /** Sent only over a link that negotiated `FEATURE_THIN_VIEW_PARTIAL_UPDATES`. */
      type: "updateLargeValuesWithOptions";
      table: string;
      row: Uint8Array;
      patch: Uint8Array;
      mutations: readonly unknown[];
      options: object;
      transaction?: string;
    };

export type ThinBody =
  | { type: "ok" }
  | { type: "rows"; rows: Uint8Array; relation: boolean }
  | { type: "event"; delta: Uint8Array; reset: boolean; settled: boolean; tier: string }
  | { type: "closed" }
  | { type: "staged"; row: Uint8Array }
  | { type: "snapshot"; snapshot: Uint8Array }
  | { type: "written"; row: Uint8Array; seq: number }
  | { type: "error"; code: string; message: string }
  | { type: "pastRows"; rows: Uint8Array; relation: boolean; answeredAt: number };

export interface ThinResponse {
  id: number;
  body: ThinBody;
}

const OP_INDEX: Record<ThinOp["type"], number> = {
  schema: 0,
  subscribe: 1,
  unsubscribe: 2,
  query: 3,
  insert: 4,
  update: 5,
  upsert: 6,
  delete: 7,
  restore: 8,
  updateLargeValues: 9,
  begin: 10,
  commit: 11,
  rollback: 12,
  captureSnapshot: 13,
  beginStream: 14,
  streamChunk: 15,
  finishStream: 16,
  abortStream: 17,
  updateLargeValuesWithOptions: 18,
};

const encoder = new TextEncoder();

/** JSON with byte arrays as arrays of numbers, as the native bindings read them. */
function json(value: unknown): Uint8Array {
  return encoder.encode(
    JSON.stringify(value, (_key, inner: unknown) =>
      inner instanceof Uint8Array ? Array.from(inner) : inner,
    ),
  );
}

declare const admitted: unique symbol;

/**
 * A request the thin client's encrypted-column guard admitted
 * (`thin/encrypted-guard.ts`), the only place one is made: it holds no
 * plaintext of an end-to-end encrypted column. The thin runtime sends only
 * these, through {@link encodeAdmittedThinRequest}.
 */
export type ThinRequest = ThinOp & { readonly [admitted]: true };

/** {@link encodeThinRequest} for a request the guard admitted. */
export function encodeAdmittedThinRequest(id: number, request: ThinRequest): Uint8Array {
  return encodeThinRequest(id, request);
}

/**
 * Encode any thin request, for fixtures and relays that carry requests
 * already made. The thin runtime sends through
 * {@link encodeAdmittedThinRequest} instead.
 */
export function encodeThinRequest(id: number, op: ThinOp): Uint8Array {
  const writer = new PostcardWriter();
  writer.u64(WIRE_FRAME_THIN_REQUEST);
  writer.u64(id);
  writer.u64(OP_INDEX[op.type]);
  switch (op.type) {
    case "schema":
      writer.bytes(op.schema);
      break;
    case "subscribe":
      writer.bytes(op.query);
      writer.bytes(json(op.options));
      break;
    case "unsubscribe":
      writer.u64(op.subscription);
      break;
    case "query":
      writer.bytes(op.query);
      writer.bytes(json(op.options));
      transaction(writer, op.transaction);
      break;
    case "insert":
      writer.string(op.table);
      writer.bytes(op.cells);
      writer.bytes(json(op.options));
      transaction(writer, op.transaction);
      break;
    case "update":
      writer.string(op.table);
      writer.bytes(rowId(op.row), false);
      writer.bytes(op.patch);
      writer.bytes(json(op.options));
      transaction(writer, op.transaction);
      break;
    case "upsert":
      writer.string(op.table);
      writer.bytes(rowId(op.row), false);
      writer.bytes(op.cells);
      writer.bytes(json(op.options));
      transaction(writer, op.transaction);
      break;
    case "delete":
      writer.string(op.table);
      writer.bytes(rowId(op.row), false);
      writer.bytes(json(op.options));
      transaction(writer, op.transaction);
      break;
    case "restore": {
      writer.string(op.table);
      writer.bytes(rowId(op.row), false);
      const cells = op.cells;
      if (cells) writer.some((inner) => inner.bytes(cells));
      else writer.none();
      writer.bytes(json(op.options));
      transaction(writer, op.transaction);
      break;
    }
    case "updateLargeValues": {
      writer.string(op.table);
      writer.bytes(rowId(op.row), false);
      writer.bytes(op.patch);
      writer.bytes(json(op.mutations));
      const updatedAtMs = op.updatedAtMs;
      if (updatedAtMs === undefined) writer.none();
      else writer.some((inner) => inner.u64(updatedAtMs));
      transaction(writer, op.transaction);
      break;
    }
    case "begin":
      writer.string(op.transaction);
      writer.string(op.kind);
      break;
    case "commit":
    case "rollback":
      writer.string(op.transaction);
      break;
    case "captureSnapshot":
      break;
    case "beginStream":
      writer.string(op.table);
      writer.bytes(rowId(op.row), false);
      writer.bytes(op.cells);
      writer.string(op.column);
      writer.string(op.mutation);
      writer.bytes(json(op.options));
      transaction(writer, op.transaction);
      break;
    case "streamChunk":
      writer.u64(op.stream);
      writer.bytes(op.chunk);
      break;
    case "finishStream":
    case "abortStream":
      writer.u64(op.stream);
      break;
    case "updateLargeValuesWithOptions":
      writer.string(op.table);
      writer.bytes(rowId(op.row), false);
      writer.bytes(op.patch);
      writer.bytes(json(op.mutations));
      writer.bytes(json(op.options));
      transaction(writer, op.transaction);
      break;
  }
  return writer.finish();
}

/**
 * An encoded thin frame as the wire frames that carry it (`thin_wire_frames`
 * in `thin.rs`): itself when it fits one, else its `WireFrame::ThinPart`s,
 * sent back to back. Null past {@link MAX_THIN_MESSAGE_BYTES}.
 */
export function thinWireFrames(frame: Uint8Array): Uint8Array[] | null {
  if (frame.byteLength <= MAX_WHOLE_THIN_FRAME_BYTES) return [frame];
  if (frame.byteLength > MAX_THIN_MESSAGE_BYTES) return null;
  const parts: Uint8Array[] = [];
  const varint = (header: number[], value: number) => {
    for (let rest = value; ; rest >>>= 7) {
      if (rest < 0x80) {
        header.push(rest);
        return;
      }
      header.push((rest & 0x7f) | 0x80);
    }
  };
  for (let offset = 0; offset < frame.byteLength; offset += THIN_PART_BYTES) {
    const bytes = frame.subarray(offset, offset + THIN_PART_BYTES);
    // Tag, the whole frame's length, then the bytes' length, as varints:
    // written by hand, as the generic writer goes byte by byte.
    const header = [WIRE_FRAME_THIN_PART];
    varint(header, frame.byteLength);
    varint(header, bytes.byteLength);
    const part = new Uint8Array(header.length + bytes.byteLength);
    part.set(header);
    part.set(bytes, header.length);
    parts.push(part);
  }
  return parts;
}

/**
 * Joins `WireFrame::ThinPart`s back into the frame they carry
 * (`ThinAssembler` in `thin.rs`), refusing as it does a part that does not
 * make its frame.
 */
export class ThinAssembler {
  private joined: Uint8Array | undefined;
  private length = 0;

  /** Whether `frame` is a part, for {@link push}. */
  static isPart(frame: Uint8Array): boolean {
    return frame[0] === WIRE_FRAME_THIN_PART;
  }

  /** Whether a split frame is part way through. */
  get joining(): boolean {
    return this.joined !== undefined;
  }

  /** The joined frame once it has all its bytes, else undefined. Throws,
   * dropping what was joined, for a malformed part. */
  push(part: Uint8Array): Uint8Array | undefined {
    try {
      return this.join(part);
    } catch (error) {
      this.reset();
      throw error;
    }
  }

  private join(part: Uint8Array): Uint8Array | undefined {
    const reader = new PostcardReader(part);
    if (reader.u64() !== WIRE_FRAME_THIN_PART) throw new Error("expected WireFrame::ThinPart");
    const total = reader.u64();
    const bytes = reader.bytesAtMost(MAX_WHOLE_THIN_FRAME_BYTES, "thin part");
    if (!reader.done()) throw new Error("a thin part has bytes after it");
    if (total <= MAX_WHOLE_THIN_FRAME_BYTES || total > MAX_THIN_MESSAGE_BYTES) {
      throw new Error(`a split thin frame of ${total} bytes is out of bounds`);
    }
    if (this.joined !== undefined && total !== this.joined.byteLength) {
      throw new Error("a part of another thin frame arrived inside a split one");
    }
    const joined = (this.joined ??= new Uint8Array(total));
    const end = this.length + bytes.byteLength;
    // Every part but the last is full.
    if (
      bytes.byteLength === 0 ||
      end > total ||
      (end < total && bytes.byteLength !== THIN_PART_BYTES)
    ) {
      throw new Error("a thin part does not fit its frame");
    }
    joined.set(bytes, this.length);
    this.length += bytes.byteLength;
    if (this.length < total) return undefined;
    this.reset();
    return joined;
  }

  /** Drop a split frame part way through, as a new connection does. */
  reset(): void {
    this.joined = undefined;
    this.length = 0;
  }
}

/** Whether `frame` is a `WireFrame::ThinResponse`, by its postcard tag. */
export function isThinResponse(frame: Uint8Array): boolean {
  return frame[0] === WIRE_FRAME_THIN_RESPONSE;
}

export function decodeThinResponse(frame: Uint8Array): ThinResponse {
  const reader = new PostcardReader(frame);
  const tag = reader.u64();
  if (tag !== WIRE_FRAME_THIN_RESPONSE) {
    throw new Error(`expected WireFrame::ThinResponse, got tag ${tag}`);
  }
  const id = reader.u64();
  const variant = reader.u64();
  let body: ThinBody;
  switch (variant) {
    case 0:
      body = { type: "ok" };
      break;
    case 1:
      body = { type: "rows", rows: reader.bytes(), relation: reader.bool() };
      break;
    case 2:
      body = {
        type: "event",
        delta: reader.bytes(),
        reset: reader.bool(),
        settled: reader.bool(),
        tier: reader.string(),
      };
      break;
    case 3:
      body = { type: "closed" };
      break;
    case 4:
      body = { type: "staged", row: reader.bytes(false) };
      break;
    case 5:
      body = { type: "snapshot", snapshot: reader.bytes() };
      break;
    case 6:
      body = { type: "written", row: reader.bytes(false), seq: reader.u64() };
      break;
    case 7:
      body = { type: "error", code: reader.string(), message: reader.string() };
      break;
    case 8:
      body = {
        type: "pastRows",
        rows: reader.bytes(),
        relation: reader.bool(),
        answeredAt: reader.u64(),
      };
      break;
    default:
      throw new Error(`unknown thin response body ${variant}`);
  }
  if (!reader.done()) throw new Error("trailing bytes after thin response");
  return { id, body };
}

function rowId(row: Uint8Array): Uint8Array {
  if (row.byteLength !== 16) throw new Error("a row id is 16 bytes");
  return row;
}

function transaction(writer: PostcardWriter, id: string | undefined): void {
  if (id === undefined) writer.none();
  else writer.some((inner) => inner.string(id));
}
