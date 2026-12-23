// Schema type definitions

export type ScalarSqlType =
  | "TEXT"
  | "BOOLEAN"
  | "INTEGER"
  | "BIGINT"
  | "REAL"
  | "TIMESTAMP"
  | "UUID"
  | "BYTEA";

type JsonPrimitive = string | number | boolean | null;
export type JsonValue = JsonPrimitive | { [key: string]: JsonValue } | JsonValue[];
/** A JSON Schema object (draft-07 or later). */
export type JsonSchema = { readonly [keyword: string]: unknown };

export interface EnumSqlType {
  kind: "ENUM";
  /** The established zero-payload scalar enum form. */
  variants?: readonly string[];
  /** Payload-bearing cases. This form is deliberately distinct from variants. */
  cases?: readonly EnumCaseSqlType[];
}
export interface EnumCaseSqlType {
  name: string;
  fields: Column[];
}
export interface ArraySqlType {
  kind: "ARRAY";
  element: SqlType;
}
export interface JsonSqlType<Output = JsonValue> {
  kind: "JSON";
  schema?: JsonSchema;
  /**
   * Phantom field for compile-time output inference.
   * This property is never populated at runtime.
   */
  __output?: Output;
}
export type SqlType = ScalarSqlType | ArraySqlType | EnumSqlType | JsonSqlType<unknown>;
/**
 * How concurrent writes to a column combine. `counter` sums integer changes,
 * `g-set` unions arrays, and `text`, `markdown` and `html` merge concurrent
 * edits to a string three-way (markdown and HTML syntax is never split).
 */
export type ColumnMergeStrategy = "counter" | "g-set" | "text" | "markdown" | "html";
export type ColumnMergeStrategyName = ColumnMergeStrategy | "lww";

type TSTypeFromScalarSqlType<T extends ScalarSqlType> = T extends "TEXT"
  ? string
  : T extends "BOOLEAN"
    ? boolean
    : T extends "INTEGER"
      ? number
      : T extends "BIGINT"
        ? bigint
        : T extends "REAL"
          ? number
          : T extends "TIMESTAMP"
            ? Date
            : T extends "UUID"
              ? string
              : T extends "BYTEA"
                ? Uint8Array
                : never;

export type TSTypeFromSqlType<T extends SqlType> = SqlTypeValue<T, false>;

/** Write inputs may omit nullable/defaulted payload fields; reads are materialized. */
export type TSInitFromSqlType<T extends SqlType> = SqlTypeValue<T, true>;

type SqlTypeValue<T extends SqlType, Init extends boolean> = T extends ScalarSqlType
  ? TSTypeFromScalarSqlType<T>
  : T extends ArraySqlType
    ? SqlTypeValue<T["element"], Init>[]
    : T extends EnumSqlType
      ? T["variants"] extends readonly string[]
        ? T["variants"][number]
        : T["cases"] extends readonly EnumCaseSqlType[]
          ? EnumValueFromCases<T["cases"], Init>
          : never
      : T extends JsonSqlType<infer Output>
        ? Output
        : never;

export interface Column {
  name: string;
  sqlType: SqlType;
  nullable: boolean;
  default?: unknown;
  references?: string; // Target table name for foreign key
  mergeStrategy?: ColumnMergeStrategy;
  /** Local authoring metadata; never emitted into the structural schema. */
  allowExternalProvenanceName?: true;
}

type EnumCaseFieldValue<Field extends Column, Init extends boolean> =
  | SqlTypeValue<Field["sqlType"], Init>
  | (Field["nullable"] extends true ? null : never);

type EnumCaseFieldIsOptional<Field extends Column> = Field["nullable"] extends true
  ? true
  : Field extends { __jazzHasDefault: true }
    ? true
    : false;

type EnumCasePayload<Fields extends readonly Column[], Init extends boolean> = Init extends false
  ? { [Field in Fields[number] as Field["name"]]: EnumCaseFieldValue<Field, false> }
  : {
      [
        Field in Fields[number] as EnumCaseFieldIsOptional<Field> extends true
          ? never
          : Field["name"]
      ]: EnumCaseFieldValue<Field, true>;
    } & {
      [
        Field in Fields[number] as EnumCaseFieldIsOptional<Field> extends true
          ? Field["name"]
          : never
      ]?: EnumCaseFieldValue<Field, true>;
    };

type EnumValueFromCases<Cases extends readonly EnumCaseSqlType[], Init extends boolean = false> = {
  [Case in Cases[number] as Case["name"]]: { type: Case["name"] } & EnumCasePayload<
    Case["fields"],
    Init
  >;
}[Cases[number]["name"]];

// Migration operation types
export interface AddOp<TSqlType extends SqlType = SqlType, TDefault = unknown> {
  _type: "add";
  sqlType: TSqlType;
  default: TDefault;
}

export interface DropOp<TSqlType extends SqlType = SqlType, TBackwardsDefault = unknown> {
  _type: "drop";
  sqlType: TSqlType;
  backwardsDefault: TBackwardsDefault;
}

/** An optional column becomes required; its nulls read as `default`. */
export interface RequireOp<TDefault = unknown, TOldName extends string | undefined = undefined> {
  _type: "require";
  default: TDefault;
  from: TOldName;
}

/** A required column becomes optional; the older schema reads its nulls as `backwardsDefault`. */
export interface MakeOptionalOp<
  TBackwardsDefault = unknown,
  TOldName extends string | undefined = undefined,
> {
  _type: "makeOptional";
  backwardsDefault: TBackwardsDefault;
  from: TOldName;
}

export interface RenameOp<TOldName extends string = string> {
  _type: "rename";
  oldName: TOldName;
}

export interface RenameTableFromOp<TOldName extends string = string> {
  _type: "renameTable";
  oldName: TOldName;
}
