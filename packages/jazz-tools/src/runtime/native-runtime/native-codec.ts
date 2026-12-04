import { Utf8Decoder } from "../utf8.js";
import { parseUuidBytes } from "../hex.js";
import {
  type NativeRowBatch,
  type NativeRelationSubscriptionSnapshot,
  type NativeRemovedRow,
  type DescriptorField,
  readNativeRowBatch,
  readNativeRelationSubscriptionSnapshot,
  readNativeRemovedRow,
  readNativeSubscriptionDelta,
  writeValueType,
} from "./native-row-codec.js";
import { parseCanonicalAuthorSubject } from "../author-id.js";
import { exactSignedI64 } from "./exact-integer.js";
import { runtimeSchemaJsonReplacer } from "../../drivers/schema-wire.js";
import { encodeRelationQueryPostcard, type RelExpr } from "../../ir.js";
import type { ClientMigrations } from "../client-migrations.js";

const fatalUtf8Decoder = new Utf8Decoder({ fatal: true });

export {
  createRecord,
  decodeRecordBytes,
  fieldIndex,
  nativeRowDescriptorPublicName,
  readNativeRowBatch,
  readNativeRelationSubscriptionSnapshot,
  readNativeRemovedRow,
  readNativeSubscriptionDelta,
  readDescriptor,
  readNativeRowDescriptor,
  readValueType,
  writeDescriptor,
  writeNativeRowDescriptor,
  writeValueType,
} from "./native-row-codec.js";
export type {
  NativeRelationSubscriptionSnapshot,
  NativeRemovedRow,
  NativeRow,
  NativeRowBatch,
  NativeRowDescriptorField,
  NativeSplice,
  NativeSubscriptionDelta,
  DescriptorField,
  ValueType,
} from "./native-row-codec.js";

/** A self-signed proof may derive a Jazz-owned client author only at DB open. */
export type NativeSelfSignedClientProof = {
  token: string;
  /** What the token is for: its audience (a browser's endpoint scope, or an app id). */
  appId: string;
  claimedAuthor: string;
  /**
   * The app id the claimed author's account was founded under, where that
   * isn't `appId` (a browser that learned its app's id). Left out for one
   * founded under `appId`.
   */
  founding?: string;
};

// The proof-bearing native open ABI is the only authority that may derive a
// first-party reserved author. Its ordinary config field is still decoded by
// the untrusted ingress first, so it must carry a harmless external placeholder
// rather than the verified local-first/anonymous identity supplied by the
// proof. The runtime keeps the real author separately for peer attribution.
const SELF_SIGNED_OPEN_CONFIG_AUTHOR = new TextEncoder().encode(
  '["https://jazz.invalid","self-signed-open"]',
);

/** Choose the untrusted config author for a native database open. */
export function authorForNativeOpenConfig(
  author: Uint8Array,
  selfSignedClientProof?: NativeSelfSignedClientProof,
): Uint8Array {
  return selfSignedClientProof ? SELF_SIGNED_OPEN_CONFIG_AUTHOR : author;
}

export function tableSchema(tableName: string, descriptor: DescriptorField[]): Uint8Array {
  const writer = new PostcardWriter();
  writer.vec((table) => {
    table.string(tableName);
    table.vec((column, index) => {
      const columnSpec = descriptor[index];
      column.string(columnSpec.name ?? "");
      writeValueType(column, columnSpec.valueType);
      column.none();
      column.none();
    }, descriptor.length);
    table.map(0);
    table.none();
    table.none();
    table.none();
    table.none();
    table.none();
    table.set(0);
    table.map(0);
  }, 1);
  writer.none();
  writer.none();
  return writer.finish();
}

export function openConfig(
  node: Uint8Array,
  author: Uint8Array,
  sourceId?: number,
  historyComplete = false,
  initialSyncFlushEvery?: number,
  selfSignedClientProof?: NativeSelfSignedClientProof,
  migrations?: ClientMigrations,
  systemNode?: Uint8Array,
): Uint8Array {
  const writer = new PostcardWriter();
  writer.bytes(node);
  writer.string(canonicalOpenAuthor(authorForNativeOpenConfig(author, selfSignedClientProof)));
  if (sourceId == null) {
    writer.none();
  } else {
    writer.some((value) => value.u64(sourceId));
  }
  writer.bool(historyComplete);
  if (initialSyncFlushEvery == null) {
    writer.none();
  } else {
    writer.some((value) => value.u64(initialSyncFlushEvery));
  }
  // The app's versions and migrations, as JSON the binding lowers into the
  // lenses its store opens along (SPEC 10.7).
  if (migrations == null) {
    writer.none();
  } else {
    writer.some((value) => value.bytes(clientMigrationsBytes(migrations)));
  }
  // The node SYSTEM provenance names, when a backend's runtime node is drawn
  // fresh per open but its subject stays stable.
  if (systemNode == null) {
    writer.none();
  } else {
    writer.some((value) => value.bytes(systemNode));
  }
  return writer.finish();
}

/** Core open configuration uses the shared portable author representation. */
function canonicalOpenAuthor(author: Uint8Array): string {
  try {
    const canonical = fatalUtf8Decoder.decode(author);
    if (parseCanonicalAuthorSubject(canonical)) return canonical;
  } catch {
    // Fall through to the consistent public-boundary diagnostic.
  }
  throw new Error("native open config author must be a canonical UTF-8 author identity");
}

export function queryFromTable(table: string): Uint8Array {
  return queryWithPredicates(table, []);
}

export type QueryLiteral =
  | { type: "U64"; value: bigint }
  | { type: "Boolean"; value: boolean }
  | { type: "Integer"; value: number }
  | { type: "BigInt"; value: bigint }
  | { type: "Double"; value: number }
  | { type: "Timestamp"; value: number }
  | { type: "Text"; value: string }
  | { type: "Uuid"; value: string }
  | { type: "Bytea"; value: Uint8Array }
  | { type: "Array"; value: QueryLiteral[] }
  | { type: "Nullable"; value: QueryLiteral | null };

export type QueryPredicate =
  | {
      op: "All" | "Any";
      predicates: QueryPredicate[];
    }
  | {
      op: "Not";
      predicate: QueryPredicate;
    }
  | {
      column: string;
      op: QueryPredicateOp;
      value: QueryLiteral;
    }
  | {
      column: string;
      op: "In";
      values: QueryLiteral[];
    }
  | {
      column: string;
      op: "Contains" | "StartsWith" | "EndsWith";
      value: QueryLiteral;
    }
  | {
      column: string;
      op: "IsNull";
    }
  | {
      column: string;
      op: "IsNotNull";
    };

export type QueryPredicateOp = "Eq" | "Ne" | "Gt" | "Gte" | "Lt" | "Lte";
export type QueryOrder = {
  column: string;
  direction: "Asc" | "Desc";
};
export type QueryArraySubqueryRequirement =
  | "Optional"
  | "AtLeastOne"
  | "MatchCorrelationCardinality";
export type QueryArraySubquery = {
  columnName: string;
  table: string;
  innerColumn: string;
  outerColumn: string;
  filters?: QueryPredicate[];
  select?: string[];
  orderBy?: QueryOrder[];
  limit?: number | null;
  offset?: number;
  requirement?: QueryArraySubqueryRequirement;
  nestedArrays?: QueryArraySubquery[];
};

/** A selected column read only in part (Rust `PartialSelect`, SPEC 19.12). */
export type QueryPartialSelect =
  | {
      column: string;
      kind: "bytes" | "text_utf16" | "text_utf8";
      from: number;
      to: number;
    }
  | { column: string; kind: "json_pointer"; at: string };

export type QueryOptions = {
  limit?: number;
  offset?: number;
  orderBy?: QueryOrder[];
  select?: string[];
  arraySubqueries?: QueryArraySubquery[];
  /** Relation expression carried in Query.relation by the public IR adapter. */
  relation?: unknown;
  /** Selected columns the engine reads only in part. */
  partial?: QueryPartialSelect[];
};

export function queryWithPredicates(
  table: string,
  predicates: QueryPredicate[],
  options: number | QueryOptions = {},
): Uint8Array {
  const queryOptions = typeof options === "number" ? { limit: options } : options;
  const {
    limit,
    offset = 0,
    orderBy = [],
    select,
    arraySubqueries = [],
    relation,
    partial = [],
  } = queryOptions;
  if (limit != null) validateQueryBound("query limit", limit);
  validateQueryBound("query offset", offset);
  const writer = new PostcardWriter();
  writer.string(table);
  writer.vec((filter, index) => {
    const predicate = predicates[index]!;
    writePredicate(filter, predicate);
  }, predicates.length);
  writer.vec(() => undefined, 0);
  // Query.flat_join follows joins in the postcard struct layout. The public
  // runtime does not lower flat joins yet, so encode the absent option.
  writer.none();
  writer.vec(() => undefined, 0);
  writer.vec(() => undefined, 0);
  writer.vec(() => undefined, 0);
  writer.vec(() => undefined, 0);
  writer.vec((subquery, index) => {
    writeArraySubquery(subquery, arraySubqueries[index]!);
  }, arraySubqueries.length);
  if (select == null) {
    writer.none();
  } else {
    writer.some((selectWriter) => {
      selectWriter.vec((columnWriter, index) => {
        columnWriter.string(select[index]!);
      }, select.length);
    });
  }
  writer.vec((order, index) => {
    const term = orderBy[index]!;
    order.string(term.column);
    order.u64(term.direction === "Asc" ? 0 : 1);
  }, orderBy.length);
  writer.none();
  if (limit == null) {
    writer.none();
  } else {
    writer.some((valueWriter) => valueWriter.u64(limit));
  }
  writer.u64(offset);
  // Query.relation is an explicit final Option in the Rust postcard envelope.
  if (relation == null) writer.none();
  else
    writer.some((relationWriter) =>
      relationWriter.bytes(encodeRelationQueryPostcard(relation as RelExpr), false),
    );
  writePartialSelects(writer, partial);
  return writer.finish();
}

function writePartialSelects(writer: PostcardWriter, partial: QueryPartialSelect[]): void {
  writer.vec((entry, index) => {
    const selected = partial[index]!;
    entry.string(selected.column);
    if (selected.kind === "json_pointer") {
      entry.u64(3);
      entry.string(selected.at);
      return;
    }
    validateQueryBound(`partial selection ${selected.column} start`, selected.from);
    validateQueryBound(`partial selection ${selected.column} end`, selected.to);
    entry.u64(selected.kind === "bytes" ? 0 : selected.kind === "text_utf16" ? 1 : 2);
    entry.u64(selected.from);
    entry.u64(selected.to);
  }, partial.length);
}

function writeArraySubquery(writer: PostcardWriter, subquery: QueryArraySubquery): void {
  const {
    filters = [],
    select,
    orderBy = [],
    limit = null,
    offset = 0,
    requirement = "Optional",
    nestedArrays = [],
  } = subquery;
  if (limit != null) validateQueryBound(`array subquery ${subquery.columnName} limit`, limit);
  validateQueryBound(`array subquery ${subquery.columnName} offset`, offset);
  writer.string(subquery.columnName);
  writer.string(subquery.table);
  writer.string(subquery.innerColumn);
  writer.string(subquery.outerColumn);
  writer.vec((filter, index) => {
    writePredicate(filter, filters[index]!);
  }, filters.length);
  if (select == null) {
    writer.none();
  } else {
    writer.some((selectWriter) => {
      selectWriter.vec((columnWriter, index) => {
        columnWriter.string(select[index]!);
      }, select.length);
    });
  }
  writer.vec((order, index) => {
    const term = orderBy[index]!;
    order.string(term.column);
    order.u64(term.direction === "Asc" ? 0 : 1);
  }, orderBy.length);
  if (limit == null) {
    writer.none();
  } else {
    writer.some((valueWriter) => valueWriter.u64(limit));
  }
  writer.u64(offset);
  writer.u64(arraySubqueryRequirementTag(requirement));
  writer.vec((nested, index) => {
    writeArraySubquery(nested, nestedArrays[index]!);
  }, nestedArrays.length);
  // Include builders take no partial selections yet.
  writePartialSelects(writer, []);
}

function validateQueryBound(label: string, value: number): void {
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new Error(`${label} must be a non-negative safe integer`);
  }
}

function arraySubqueryRequirementTag(requirement: QueryArraySubqueryRequirement): number {
  switch (requirement) {
    case "Optional":
      return 0;
    case "AtLeastOne":
      return 1;
    case "MatchCorrelationCardinality":
      return 2;
  }
}

function writePredicate(writer: PostcardWriter, predicate: QueryPredicate): void {
  if (predicate.op === "All" || predicate.op === "Any") {
    writer.u64(predicate.op === "All" ? 0 : 1);
    writer.vec(
      (predicateWriter, index) => writePredicate(predicateWriter, predicate.predicates[index]!),
      predicate.predicates.length,
    );
    return;
  }
  if (predicate.op === "Not") {
    writer.u64(2); // Predicate::Not
    writePredicate(writer, predicate.predicate);
    return;
  }
  if (predicate.op === "In") {
    writer.u64(5); // Predicate::In
    writeColumnOperand(writer, predicate.column);
    writer.vec((valueWriter, index) => {
      valueWriter.u64(3); // Operand::Literal
      writeRecordValue(valueWriter, predicate.values[index]!);
    }, predicate.values.length);
    return;
  }
  if (predicate.op === "Contains") {
    writer.u64(10); // Predicate::Contains
    writeColumnOperand(writer, predicate.column);
    writeLiteralOperand(writer, predicate.value);
    return;
  }
  if (predicate.op === "StartsWith" || predicate.op === "EndsWith") {
    // Appended after IsNull (12); only for a link that negotiated
    // FEATURE_TEXT_AFFIX_PREDICATES.
    writer.u64(predicate.op === "StartsWith" ? 13 : 14);
    writeColumnOperand(writer, predicate.column);
    writeLiteralOperand(writer, predicate.value);
    return;
  }
  // Predicate tag 11 was the removed payload-enum match; the core's numbering is unchanged.
  if (predicate.op === "IsNull" || predicate.op === "IsNotNull") {
    if (predicate.op === "IsNotNull") {
      writer.u64(2); // Predicate::Not
    }
    writer.u64(12); // Predicate::IsNull
    writeColumnOperand(writer, predicate.column);
    return;
  }
  if (isQueryPredicateCmp(predicate)) {
    writePredicateCmpLiteral(writer, predicate.column, predicate.op, predicate.value);
    return;
  }
  throw new Error(`unsupported query predicate ${JSON.stringify(predicate)}`);
}

function isQueryPredicateCmp(
  predicate: QueryPredicate,
): predicate is Extract<QueryPredicate, { op: QueryPredicateOp }> {
  return (
    predicate.op === "Eq" ||
    predicate.op === "Ne" ||
    predicate.op === "Gt" ||
    predicate.op === "Gte" ||
    predicate.op === "Lt" ||
    predicate.op === "Lte"
  );
}

function writePredicateCmpLiteral(
  writer: PostcardWriter,
  column: string,
  op: QueryPredicateOp,
  value: QueryLiteral,
): void {
  writer.u64(predicateOpTag(op));
  writeColumnOperand(writer, column);
  writeLiteralOperand(writer, value);
}

function writeColumnOperand(writer: PostcardWriter, column: string): void {
  writer.u64(0); // Operand::Column
  writer.string(column);
}

function writeLiteralOperand(writer: PostcardWriter, value: QueryLiteral): void {
  writer.u64(3); // Operand::Literal
  writeRecordValue(writer, value);
}

function predicateOpTag(op: QueryPredicateOp): number {
  switch (op) {
    case "Eq":
      return 3; // Predicate::Eq
    case "Ne":
      return 4; // Predicate::Ne
    case "Gt":
      return 6; // Predicate::Gt
    case "Gte":
      return 7; // Predicate::Gte
    case "Lt":
      return 8; // Predicate::Lt
    case "Lte":
      return 9; // Predicate::Lte
  }
}

function writeRecordValue(writer: PostcardWriter, value: QueryLiteral): void {
  if (value.type === "U64") {
    if (value.value < 0n || value.value > (1n << 64n) - 1n) {
      throw new Error("U64 value must be an unsigned 64-bit integer");
    }
    writer.u64(3); // jazz::records::Value::U64
    writer.u64(value.value);
    return;
  }

  if (value.type === "Nullable") {
    writer.u64(13); // jazz::records::Value::Nullable
    if (value.value == null) {
      writer.none();
    } else {
      writer.some((inner) => writeRecordValue(inner, value.value!));
    }
    return;
  }
  if (value.type === "Boolean") {
    writer.u64(5); // jazz::records::Value::Bool
    writer.bool(value.value);
    return;
  }
  if (value.type === "Integer") {
    if (
      !Number.isSafeInteger(value.value) ||
      value.value < -0x80000000 ||
      value.value > 0x7fffffff
    ) {
      throw new Error("Integer value must be a signed 32-bit integer");
    }
    writer.u64(15); // jazz::records::Value::I32
    writer.i64(value.value);
    return;
  }
  if (value.type === "BigInt") {
    if (value.value < -(1n << 63n) || value.value > (1n << 63n) - 1n) {
      throw new Error("BigInt value must be a signed 64-bit integer");
    }
    writer.u64(14); // jazz::records::Value::I64
    writer.i64(value.value);
    return;
  }
  if (value.type === "Timestamp") {
    if (!Number.isSafeInteger(value.value) || value.value < 0) {
      throw new Error(`${value.type} value must be a non-negative safe integer`);
    }
    writer.u64(3); // jazz::records::Value::U64
    writer.u64(value.value);
    return;
  }
  if (value.type === "Double") {
    if (!Number.isFinite(value.value)) {
      throw new Error("Double value must be finite");
    }
    writer.u64(4); // jazz::records::Value::F64
    writer.f64Le(value.value);
    return;
  }
  if (value.type === "Uuid") {
    writer.u64(9); // jazz::records::Value::Uuid
    const bytes = parseUuidBytes(value.value);
    if (!bytes) throw new Error(`invalid uuid ${value.value}`);
    writer.bytes(bytes);
    return;
  }
  if (value.type === "Bytea") {
    writer.u64(7); // jazz::records::Value::Bytes
    writer.bytes(value.value);
    return;
  }
  if (value.type === "Array") {
    writer.u64(12); // jazz::records::Value::Array
    writer.vec((item, index) => writeRecordValue(item, value.value[index]!), value.value.length);
    return;
  }
  writer.u64(6); // jazz::records::Value::String
  writer.string(value.value);
}

export function rowCount(batches: NativeRowBatch[]): number {
  return batches.reduce((sum, batch) => sum + batch.rows.length, 0);
}

/** Byte strings at least this long are copied whole, not byte by byte. */
const POSTCARD_WHOLE_BYTES = 64;

export class PostcardWriter {
  /** Single bytes written since the last part. */
  private chunks: number[] = [];
  /** What was written before `chunks`, in order. */
  private parts: Uint8Array[] = [];
  private partsBytes = 0;

  finish(): Uint8Array {
    if (this.parts.length === 0) return Uint8Array.from(this.chunks);
    this.flushChunks();
    const out = new Uint8Array(this.partsBytes);
    let offset = 0;
    for (const part of this.parts) {
      out.set(part, offset);
      offset += part.byteLength;
    }
    return out;
  }

  private flushChunks(): void {
    if (this.chunks.length === 0) return;
    this.pushPart(Uint8Array.from(this.chunks));
    this.chunks = [];
  }

  private pushPart(part: Uint8Array): void {
    this.parts.push(part);
    this.partsBytes += part.byteLength;
  }

  u64(value: number | bigint): void {
    if (typeof value === "bigint") {
      if (value < 0n || value > 0xffff_ffff_ffff_ffffn) {
        throw new Error(`u64 out of range: ${value}`);
      }
      this.u64Big(value);
      return;
    }
    if (!Number.isSafeInteger(value) || value < 0) {
      throw new Error(`u64 must be a non-negative safe integer, got ${value}`);
    }
    let remaining = value;
    do {
      let byte = remaining & 0x7f;
      remaining = Math.floor(remaining / 128);
      if (remaining !== 0) byte |= 0x80;
      this.chunks.push(byte);
    } while (remaining !== 0);
  }

  i64(value: bigint | number): void {
    const bigintValue = exactSignedI64(value, "i64");
    const encoded = bigintValue < 0n ? (-bigintValue << 1n) - 1n : bigintValue << 1n;
    this.u64Big(encoded);
  }

  private u64Big(value: bigint): void {
    let remaining = value;
    do {
      let byte = Number(remaining & 0x7fn);
      remaining >>= 7n;
      if (remaining !== 0n) byte |= 0x80;
      this.chunks.push(byte);
    } while (remaining !== 0n);
  }

  u32Le(value: number): void {
    if (!Number.isInteger(value) || value < 0 || value > 0xffff_ffff) {
      throw new Error(`u32Le must be an unsigned 32-bit integer, got ${value}`);
    }
    this.chunks.push(
      value & 0xff,
      (value >>> 8) & 0xff,
      (value >>> 16) & 0xff,
      (value >>> 24) & 0xff,
    );
  }

  f64Le(value: number): void {
    const bytes = new Uint8Array(8);
    new DataView(bytes.buffer).setFloat64(0, value, true);
    this.bytes(bytes, false);
  }

  bool(value: boolean): void {
    this.chunks.push(value ? 1 : 0);
  }

  string(value: string): void {
    this.bytes(utf8(value));
  }

  bytes(value: Uint8Array, withLength = true): void {
    if (withLength) this.u64(value.length);
    if (value.length < POSTCARD_WHOLE_BYTES) {
      // An indexed loop: Hermes runs `for...of` over a typed array through the iterator protocol.
      const chunks = this.chunks;
      for (let index = 0; index < value.length; index += 1) chunks.push(value[index]);
      return;
    }
    // A large value (a large-value leaf, a frame in a batch) is copied
    // whole: pushing it byte by byte took ~80 ms per MB. `new Uint8Array`
    // copies even a Node Buffer, whose slice() would share its memory.
    this.flushChunks();
    this.pushPart(new Uint8Array(value));
  }

  vec(writeItem: (writer: PostcardWriter, index: number) => void, length: number): void {
    this.u64(length);
    for (let index = 0; index < length; index += 1) {
      writeItem(this, index);
    }
  }

  map(length: number): void {
    this.u64(length);
  }

  set(length: number): void {
    this.u64(length);
  }

  none(): void {
    this.chunks.push(0);
  }

  some(writeValue: (writer: PostcardWriter) => void): void {
    this.chunks.push(1);
    writeValue(this);
  }

  enumUnit(index: number): void {
    this.u64(index);
  }
}

export class PostcardReader {
  private offset = 0;

  constructor(private readonly bytesValue: Uint8Array) {}

  u64(): number {
    // Up to 7 bytes (49 bits) fit a Number exactly, so the common case reads without BigInt;
    // anything longer takes the canonical path. Same refusals as that path: eof, and a
    // last byte of 0 after the first (not minimally encoded).
    const bytes = this.bytesValue;
    let offset = this.offset;
    let result = 0;
    let scale = 1;
    for (let byteIndex = 0; byteIndex < 7; byteIndex += 1) {
      if (offset >= bytes.length) throw new Error("postcard eof");
      const byte = bytes[offset++];
      result += (byte & 0x7f) * scale;
      if ((byte & 0x80) === 0) {
        if (byteIndex !== 0 && byte === 0) {
          throw new Error("postcard u64 is not minimally encoded");
        }
        this.offset = offset;
        return result;
      }
      scale *= 128;
    }
    const value = this.readCanonicalU64();
    if (value > BigInt(Number.MAX_SAFE_INTEGER)) {
      throw new Error(`postcard u64 exceeds Number.MAX_SAFE_INTEGER: ${value}`);
    }
    return Number(value);
  }

  u64BigInt(): bigint {
    return this.readCanonicalU64();
  }

  i64(): bigint {
    const result = this.readCanonicalU64();
    return (result & 1n) === 0n ? result >> 1n : -((result + 1n) >> 1n);
  }

  private readCanonicalU64(): bigint {
    let result = 0n;
    for (let byteIndex = 0; byteIndex < 10; byteIndex += 1) {
      const byte = this.readByte();
      const payload = BigInt(byte & 0x7f);
      if (byteIndex === 9 && payload > 1n) throw new Error("postcard u64 overflow");

      result |= payload << BigInt(byteIndex * 7);
      if ((byte & 0x80) === 0) {
        if (byteIndex !== 0 && result < 1n << BigInt(byteIndex * 7)) {
          throw new Error("postcard u64 is not minimally encoded");
        }
        return result;
      }
    }
    throw new Error("postcard u64 overflow");
  }

  string(): string {
    return fatalUtf8Decoder.decode(this.bytes());
  }

  bool(): boolean {
    const tag = this.readByte();
    if (tag === 0) return false;
    if (tag === 1) return true;
    throw new Error(`invalid bool tag ${tag}`);
  }

  f64Le(): number {
    const bytes = this.bytesOfLength(8);
    return new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).getFloat64(0, true);
  }

  bytes(withLength = true): Uint8Array {
    const length = withLength ? this.u64() : 16;
    return this.bytesOfLength(length);
  }

  /**
   * Read a postcard byte string only after admitting its declared length.
   *
   * Protocol adapters use this before retaining attacker-controlled byte
   * strings. `bytesOfLength` also verifies that the admitted length remains
   * within the physical carrier.
   */
  bytesAtMost(maxLength: number, label: string): Uint8Array {
    const length = this.u64();
    if (length > maxLength) {
      throw new Error(`${label} exceeds maximum length of ${maxLength} bytes`);
    }
    return this.bytesOfLength(length);
  }

  private bytesOfLength(length: number): Uint8Array {
    const end = this.offset + length;
    if (end > this.bytesValue.length) throw new Error("postcard bytes overflow");
    const value = this.bytesValue.subarray(this.offset, end);
    this.offset = end;
    return value;
  }

  option<T>(readValue: (reader: PostcardReader) => T): T | undefined {
    const tag = this.readByte();
    if (tag === 0) return undefined;
    if (tag !== 1) throw new Error(`invalid option tag ${tag}`);
    return readValue(this);
  }

  readVec<T>(readItem: (reader: PostcardReader) => T): T[] {
    const length = this.u64();
    return Array.from({ length }, () => readItem(this));
  }

  done(): boolean {
    return this.offset === this.bytesValue.length;
  }

  private readByte(): number {
    if (this.offset >= this.bytesValue.length) throw new Error("postcard eof");
    return this.bytesValue[this.offset++];
  }
}

export function assertBytes(value: unknown, label: string): Uint8Array {
  if (value instanceof Uint8Array) {
    return value;
  }
  if (value instanceof ArrayBuffer) {
    return new Uint8Array(value);
  }
  if (ArrayBuffer.isView(value)) {
    return new Uint8Array(
      value.buffer.slice(value.byteOffset, value.byteOffset + value.byteLength),
    );
  }
  if (
    Array.isArray(value) &&
    value.every((byte) => Number.isInteger(byte) && byte >= 0 && byte <= 255)
  ) {
    return Uint8Array.from(value);
  }
  throw new Error(`expected ${label} to be bytes`);
}

/** An app's migrations as the bindings take them (JSON). */
export function clientMigrationsBytes(migrations: ClientMigrations): Uint8Array {
  return utf8(JSON.stringify(migrations, runtimeSchemaJsonReplacer));
}

export function utf8(value: string): Uint8Array {
  return new TextEncoder().encode(value);
}
