import type { CleanedWhere } from "better-auth/adapters";
import type { QueryBuilder, TableProxy } from "../runtime/db.js";
import type { WasmSchema } from "../drivers/types.js";
import {
  getSupportedWhereOperatorsForSchemaColumn,
  type WhereOperator,
} from "../where-operators.js";
import type { JazzSortBy, JazzWhereEntry } from "./types.js";

export function assertNativeJoinsDisabled(join?: unknown): void {
  if (join && Object.keys(join).length > 0) {
    throw new Error(
      "Jazz adapter does not support native joins. Leave Better Auth experimental joins disabled.",
    );
  }
}

/**
 * Thrown when Better Auth asks for a `where` shape the Jazz engine cannot
 * answer at a cost proportional to the rows it touches. The adapter refuses
 * it rather than loading the whole table and filtering in JavaScript.
 *
 * Detect it by `code`, which is stable.
 */
export class UnsupportedBetterAuthQueryError extends Error {
  override readonly name = "UnsupportedBetterAuthQueryError";
  readonly code = "unsupported_better_auth_query";

  constructor(table: string, pattern: string) {
    super(
      `Reading "${table}" with ${pattern} is not supported by the Jazz Better Auth adapter yet`,
    );
  }
}

/**
 * A Better Auth `where`, read the way Better Auth's SQL adapters (Kysely,
 * Drizzle, Prisma) read it: every `AND` clause holds, and when there are `OR`
 * clauses, at least one of them does.
 */
export interface BetterAuthQueryPlan {
  and: CleanedWhere[];
  or: CleanedWhere[];
}

function describeCondition(condition: CleanedWhere): string {
  return `"${condition.operator}" on "${condition.field}"`;
}

/** The Jazz `where` operator for a Better Auth one. */
export function jazzWhereOperator(operator: CleanedWhere["operator"]): string {
  switch (operator) {
    case "not_in":
      return "notIn";
    case "starts_with":
      return "startsWith";
    case "ends_with":
      return "endsWith";
    default:
      return operator;
  }
}

/**
 * Splits `where` into its `AND` and `OR` clauses, or throws
 * {@link UnsupportedBetterAuthQueryError} for shapes the engine does not
 * support (operators a column does not support, `null` comparisons the
 * engine refuses, case-insensitive string matches).
 */
export function planBetterAuthQuery(
  table: string,
  tableSchema: WasmSchema[string],
  where: CleanedWhere[] = [],
): BetterAuthQueryPlan {
  const columnByName = new Map(tableSchema.columns.map((column) => [column.name, column] as const));
  const plan: BetterAuthQueryPlan = { and: [], or: [] };

  for (const condition of where) {
    const values = Array.isArray(condition.value) ? condition.value : [condition.value];
    if (condition.mode === "insensitive" && values.some((value) => typeof value === "string")) {
      throw new UnsupportedBetterAuthQueryError(
        table,
        `case-insensitive ${describeCondition(condition)}`,
      );
    }

    const column = columnByName.get(condition.field);
    const supportedOperators = getSupportedWhereOperatorsForSchemaColumn(condition.field, column);
    const jazzOperator = jazzWhereOperator(condition.operator);
    if (!supportedOperators?.includes(jazzOperator as WhereOperator)) {
      throw new UnsupportedBetterAuthQueryError(table, describeCondition(condition));
    }
    if (
      (condition.operator === "starts_with" || condition.operator === "ends_with") &&
      typeof condition.value !== "string"
    ) {
      throw new UnsupportedBetterAuthQueryError(table, describeCondition(condition));
    }

    if (condition.value === null) {
      if (!column?.nullable) {
        throw new UnsupportedBetterAuthQueryError(
          table,
          `a null comparison on non-nullable "${condition.field}"`,
        );
      }
      if (condition.operator === "ne" && column.references) {
        throw new UnsupportedBetterAuthQueryError(
          table,
          `"ne" null on reference "${condition.field}"`,
        );
      }
    }

    (condition.connector === "OR" ? plan.or : plan.and).push(condition);
  }

  return plan;
}

export function createQueryBuilder(
  table: string,
  schema: WasmSchema,
  options: {
    conditions?: JazzWhereEntry[];
    orderBy?: JazzSortBy;
    limit?: number;
    offset?: number;
  } = {},
): QueryBuilder<Record<string, unknown>> &
  TableProxy<Record<string, unknown>, Record<string, unknown>> {
  return {
    _table: table,
    _schema: schema,
    _rowType: undefined as never,
    _initType: undefined as never,
    _build() {
      return JSON.stringify({
        table,
        conditions: options.conditions ?? [],
        includes: {},
        orderBy: options.orderBy ? [[options.orderBy.field, options.orderBy.direction]] : [],
        limit: options.limit,
        offset: options.offset,
      });
    },
  };
}

function isWhereByField(field: string, where: CleanedWhere): boolean {
  return where.field === field && where.operator === "eq" && where.connector === "AND";
}

type SingleStringEqWhere<T extends string> = CleanedWhere & {
  field: T;
  operator: "eq";
  value: string;
  connector: "AND";
};

function isStringEqWhereByField<T extends string>(
  field: T,
  where: CleanedWhere,
): where is SingleStringEqWhere<T> {
  return isWhereByField(field, where) && typeof where.value === "string";
}

export function isWhereBySingleField<T extends string>(
  field: T,
  where: CleanedWhere[] | undefined,
): where is [SingleStringEqWhere<T>] {
  if (where === undefined || where.length !== 1) {
    return false;
  }

  const [cond] = where;
  if (!cond) {
    return false;
  }

  return isStringEqWhereByField(field, cond);
}
