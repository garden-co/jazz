export type JazzSortBy = { field: string; direction: "asc" | "desc" };
export type JazzBuiltCondition = { column: string; op: string; value?: unknown };
/** A condition, or an OR group whose alternatives are condition lists. */
export type JazzWhereEntry = JazzBuiltCondition | { or: JazzWhereEntry[][] };
export type JazzRowRecord = Record<string, unknown> & { id: string };
