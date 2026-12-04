/**
 * Shared TS value and FFI boundary types used by the Jazz runtimes.
 *
 * `Value` is the logical runtime-facing value shape used throughout the TS client.
 * `FFIValue` names that same shape when values are crossing into a specific runtime
 * adapter or native binding. These are naming aliases only; runtime adapters can
 * translate them at transport boundaries without forcing client-side copies.
 */

import type { UnreadableRow } from "../encryption/unreadable.js";

export type Value =
  | { type: "Integer"; value: number }
  | { type: "BigInt"; value: bigint | number }
  | { type: "Double"; value: number }
  | { type: "Boolean"; value: boolean }
  | { type: "Text"; value: string }
  | { type: "Timestamp"; value: number }
  | { type: "Uuid"; value: string }
  | { type: "Bytea"; value: Uint8Array }
  | { type: "Array"; value: Value[] }
  | {
      type: "Row";
      value: { id?: string; values: Value[]; valuesByColumn?: Map<string, Value> };
    }
  | { type: "Null" };

export type InsertValues = Record<string, Value>;
export type FFIValue = Value;
export type FFIRecord = InsertValues;

export interface WasmRow {
  id: string;
  values: Value[];
  valuesByColumn?: Map<string, Value>;
}

export type FFIRow = WasmRow;

/**
 * Terminal byte strings as a binding hands them over: NAPI and WASM pass one
 * `Uint8Array` each; React Native's JSON carrier yields number arrays.
 */
export type NativeTerminalBytes = Uint8Array | number[];
export type NativeTerminalPathSegment = { Collection: string } | { Key: NativeTerminalBytes };
export type NativeTerminalEdit =
  | { Insert: { index: number; key: NativeTerminalBytes; value: NativeTerminalBytes } }
  | { Update: { key: NativeTerminalBytes; value: NativeTerminalBytes } }
  | { Remove: { key: NativeTerminalBytes } }
  | { Move: { key: NativeTerminalBytes; index: number } };
export interface NativeTerminalOperation {
  rootLayoutId?: string;
  rootDescriptor?: number[];
  root_key: NativeTerminalBytes;
  path: NativeTerminalPathSegment[];
  edit: NativeTerminalEdit;
}

/** Logical terminal-tree path consumed by the TypeScript materializer. */
export type RuntimeTerminalPathSegment = { Collection: number } | { Key: number[] };
export type RuntimeTerminalEdit =
  | { Insert: { index: number; key: number[]; row: WasmRow } }
  | { Update: { key: number[]; row: WasmRow } }
  | { Remove: { key: number[] } }
  | { Move: { key: number[]; index: number } };
export interface RuntimeTerminalOperation {
  root_key: number[];
  path: RuntimeTerminalPathSegment[];
  edit: RuntimeTerminalEdit;
}

export interface RuntimeSubscriptionAddedRow {
  sourceId: string;
  occurrenceKey: Uint8Array;
  index: number;
  row: WasmRow;
}

/**
 * One sequential edit of a large value: UTF-16 units and a string for TEXT,
 * bytes for BYTEA. Each splice's offsets are in the value the earlier ones produced.
 */
export type RuntimeValueSplice =
  | { at: number; delete: number; insert: string }
  | { at: number; delete: number; insert: Uint8Array };

export interface RuntimeSubscriptionUpdatedRow {
  sourceId: string;
  occurrenceKey: Uint8Array;
  index: number;
  row?: WasmRow;
  /** Splices from the row's previous value, per column that opted in and could compute them. */
  splices?: Record<string, RuntimeValueSplice[]>;
}

export interface RuntimeSubscriptionRemovedRow {
  sourceId: string;
  occurrenceKey: Uint8Array;
  index: number;
}

/** Structured root changes published by a runtime adapter to the TS facade. */
export interface RuntimeSubscriptionDelta {
  reset?: boolean;
  /**
   * On a reset: `"backlog"` when it replaces deltas the subscriber fell too
   * far behind to be told one by one (its backlog passed `backlogRows`).
   */
  reason?: "backlog";
  added: RuntimeSubscriptionAddedRow[];
  removed: RuntimeSubscriptionRemovedRow[];
  updated: RuntimeSubscriptionUpdatedRow[];
  terminalOperations?: RuntimeTerminalOperation[];
  /**
   * The rows the result leaves out because this device could not decrypt
   * them, replacing the list a delta last gave: set on a reset, and on a
   * delta when the list changed. Absent: unchanged (on a reset: none).
   */
  unreadable?: readonly UnreadableRow[];
}

export type ColumnType =
  | { type: "Integer" }
  | { type: "BigInt" }
  | { type: "Double" }
  | { type: "Boolean" }
  | { type: "Text" }
  | { type: "Json"; schema?: Record<string, unknown> }
  | { type: "Enum"; variants: string[] }
  | { type: "Timestamp" }
  | { type: "Uuid" }
  | { type: "Bytea" }
  | { type: "Array"; element: ColumnType }
  | { type: "Row"; columns: ColumnDescriptor[] }
  /**
   * `dimensions` binary32 values (SPEC 20.1), carried in `Value` as `Bytea`
   * holding their `f32le/1` bytes; `Float32Array` at the JS edge.
   */
  | { type: "Vector"; dimensions: number }
  /**
   * A WGS84 point (SPEC 20.1), carried in `Value` as `Bytea` holding its 16
   * `point-f64le/1` bytes; `[lng, lat]` (GeoJSON order) at the JS edge.
   */
  | { type: "Point" };

export type ColumnMergeStrategy = "Counter" | "GSet" | "Text" | "Markdown" | "Html";

export interface ColumnDescriptor {
  name: string;
  column_type: ColumnType;
  nullable: boolean;
  /** Physical current-row carriers may omit this wildcard field. */
  sparse?: boolean;
  default?: Value;
  references?: string;
  merge_strategy?: ColumnMergeStrategy;
}

export type PolicyOperation = "Select" | "Insert" | "Update" | "Delete";
export type PolicyCmpOp = "Eq" | "Ne" | "Lt" | "Le" | "Gt" | "Ge";

export type PolicyValue =
  | { type: "Literal"; value: Value }
  | { type: "SessionRef"; path: string[] };

export type PolicyLiteralValue = Value;

export type PolicyExpr =
  | { type: "Cmp"; column: string; op: PolicyCmpOp; value: PolicyValue }
  | { type: "SessionCmp"; path: string[]; op: PolicyCmpOp; value: PolicyLiteralValue }
  | { type: "IsNull"; column: string }
  | { type: "SessionIsNull"; path: string[] }
  | { type: "IsNotNull"; column: string }
  | { type: "SessionIsNotNull"; path: string[] }
  | { type: "Contains"; column: string; value: PolicyValue }
  | { type: "SessionContains"; path: string[]; value: PolicyLiteralValue }
  | { type: "In"; column: string; session_path: string[] }
  | { type: "InList"; column: string; values: PolicyValue[] }
  | { type: "SessionInList"; path: string[]; values: PolicyLiteralValue[] }
  | { type: "Exists"; table: string; condition: PolicyExpr }
  | { type: "ExistsRel"; rel: unknown }
  | { type: "Inherits"; operation: PolicyOperation; via_column: string; max_depth?: number }
  | {
      type: "InheritsReferencing";
      operation: PolicyOperation;
      source_table: string;
      via_column: string;
      max_depth?: number;
    }
  | { type: "And"; exprs: PolicyExpr[] }
  | { type: "Or"; exprs: PolicyExpr[] }
  | { type: "Not"; expr: PolicyExpr }
  | { type: "True" }
  | { type: "False" };

export interface OperationPolicy {
  using?: PolicyExpr;
  with_check?: PolicyExpr;
}

export interface TablePolicies {
  select?: OperationPolicy;
  insert?: OperationPolicy;
  update?: OperationPolicy;
  delete?: OperationPolicy;
}

export interface TableSchema {
  /** Authoring metadata; excluded from storage schema identity. */
  relations?: import("../relationships.js").Relationships;
  columns: ColumnDescriptor[];
  indexed_columns?: string[];
  composite_indexes?: string[][];
  policies?: TablePolicies;
  /** Ordinary immutable columns that form this table's branch key. */
  branchBy?: string[];
  /** `"latest"` keeps only each row's latest version; absent keeps full history. */
  history?: "latest";
  /**
   * Text, vector and geo indexes (SPEC 20.1), as the engine serializes
   * them; declared in `jazz.app.json` only.
   */
  specialised_indexes?: SpecialisedIndex[];
}

/** One specialised index of a table (SPEC 20.1), in the engine's JSON. */
export interface SpecialisedIndex {
  name: string;
  kind:
    | { text: { fields: Record<string, number>; analyzer: string; prefix?: boolean } }
    | { vector: { column: string; metric: "cosine" | "l2" | "dot"; ann?: "exact" } }
    | { geo: { lat: string; lng: string } };
  /** Not maintained on clients (SPEC 20.9). */
  server_only?: boolean;
}

export type Schema = Record<string, TableSchema>;

export type WasmSchema = Schema;

// ============================================================================
// Storage Driver Interface
// ============================================================================

/**
 * Interface for storage backend implementations.
 *
 * - `persistent`: local persistence enabled (SQLite on IndexedDB in the browser, a SQLite file in the backend)
 * - `memory`: non-persistent in-memory runtime only
 */
export type StorageDriver =
  | {
      type: "persistent";
      /** Browser IndexedDB namespace when persistence is enabled (default: appId). */
      dbName?: string;
    }
  | {
      type: "memory";
    };
