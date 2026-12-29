/**
 * The stable code a core Jazz error carries across the native boundary.
 *
 * NAPI, WASM and React Native bindings throw a core error as an `Error` whose
 * `message` is the unchanged Rust display text (for example
 * `"NotObserved: …"`) and whose `code` is the snake_case core `ErrorCode`
 * (for example `"not_observed"`). The Rust `ErrorCode::as_str` table is the
 * single source of these strings.
 *
 * NAPI keeps its historical status name (`"GenericFailure"`) as the `code` of
 * errors that are not core errors, so a present code is not by itself proof
 * that an error came from core: compare against a specific core code.
 */
export type NativeCoreErrorCode =
  | "schema"
  | "query"
  | "write_rejected"
  | "transaction_conflict"
  | "storage"
  | "protocol"
  | "backpressure"
  | "not_observed"
  | "historical_read_requires_server"
  | "unsupported_storage_codecs"
  | "authority_changed"
  | "store_opened_without_migrations"
  // The database (or the runtime the call went through) is closing or
  // closed: the call was refused, or a wait still pending was ended by the
  // close. Writes already made are kept and sync on the next open.
  | "closed";

/** Read the string `code` of a thrown value, or `undefined` when it has none. */
export function nativeErrorCode(error: unknown): string | undefined {
  if (!error || typeof error !== "object") return undefined;
  const code = (error as { code?: unknown }).code;
  return typeof code === "string" ? code : undefined;
}

const NATIVE_CORE_ERROR_CODES: ReadonlySet<string> = new Set<NativeCoreErrorCode>([
  "schema",
  "query",
  "write_rejected",
  "transaction_conflict",
  "storage",
  "protocol",
  "backpressure",
  "not_observed",
  "historical_read_requires_server",
  "unsupported_storage_codecs",
  "authority_changed",
  "store_opened_without_migrations",
  "closed",
]);

/** The core `ErrorCode` a thrown value carries, or `undefined` for any other value. */
export function nativeCoreErrorCode(error: unknown): NativeCoreErrorCode | undefined {
  const code = nativeErrorCode(error);
  return code !== undefined && NATIVE_CORE_ERROR_CODES.has(code)
    ? (code as NativeCoreErrorCode)
    : undefined;
}

/**
 * The error a TypeScript runtime throws for a call it refuses, or a wait it
 * ends, because it closed: code `"closed"`, as a native binding reports a
 * closed database, so callers classify both alike.
 */
export function runtimeClosedError(message: string): Error & { code: "closed" } {
  return Object.assign(new Error(message), { code: "closed" as const });
}

/**
 * The stable reason a core Jazz error carries across the native boundary,
 * finer than its code: the Rust `Reason::as_str` name, set as `error.reason`
 * by WASM, by NAPI promise rejections and by React Native. Synchronous
 * NAPI key refusals also carry their reason and space. Other synchronous
 * NAPI exceptions carry their core code.
 */
export type NativeCoreErrorReason =
  | "authorization_denied"
  | "client_clock_too_far_ahead"
  | "serialization_conflict"
  | "row_already_deleted"
  | "row_already_exists"
  | "row_not_deleted"
  | "missing_required"
  | "branch_move"
  | "missing_chunks"
  | "predecessor_rejected"
  | "write_discarded"
  | "schema_version_not_deployed"
  | "identity_mismatch"
  | "schema_version_unsupported"
  // The write needs a text merge by a merge-function version this server's
  // build doesn't implement (its column is pinned to a newer one).
  | "unsupported_merge_function"
  // End-to-end encryption (builds with the feature): a write, query or strict
  // read needs the key of an encrypted space this device does not hold yet, or
  // writes to a space that has no valid root.
  | "key-pending"
  | "space-pending"
  // A commit that authors an encrypted text column over a link that did not
  // negotiate encrypted text merges (E2EE §5.7).
  | "encrypted-text-merge-unsupported"
  // A strict read of an encrypted text cell whose merge inputs this device
  // does not hold yet (E2EE §4.4, §5.7).
  | "merge-pending"
  // Encrypted text merges: the authority refused a resolution row (E2EE
  // protocol R20).
  | "no-such-pending"
  | "already-resolved"
  | "stale-inputs"
  | "malformed"
  // A text-merge or chunked write built on a version a history truncation
  // removed (`jazz.truncateHistory`): it has no base to merge over.
  | "base_truncated"
  // A write, restore or re-insert of a row `jazz.eraseRows` erased: it is
  // never written again.
  | "row_erased"
  // This client or its relay refused to send a write again and doesn't know
  // whether the server applied it before: read the row before writing again.
  | "outcome_unknown";

/** Every reason this build knows; a test checks it against the engine's `Reason::ALL`. */
export const NATIVE_CORE_ERROR_REASONS: ReadonlySet<string> = new Set<NativeCoreErrorReason>([
  "authorization_denied",
  "client_clock_too_far_ahead",
  "serialization_conflict",
  "row_already_deleted",
  "row_already_exists",
  "row_not_deleted",
  "missing_required",
  "branch_move",
  "missing_chunks",
  "predecessor_rejected",
  "write_discarded",
  "schema_version_not_deployed",
  "identity_mismatch",
  "schema_version_unsupported",
  "unsupported_merge_function",
  "key-pending",
  "space-pending",
  "encrypted-text-merge-unsupported",
  "merge-pending",
  "no-such-pending",
  "already-resolved",
  "stale-inputs",
  "malformed",
  "base_truncated",
  "row_erased",
  "outcome_unknown",
]);

/** The core `Reason` a thrown value carries, or `undefined` when it has none this build knows. */
export function nativeCoreErrorReason(error: unknown): NativeCoreErrorReason | undefined {
  if (!error || typeof error !== "object") return undefined;
  const reason = (error as { reason?: unknown }).reason;
  return typeof reason === "string" && NATIVE_CORE_ERROR_REASONS.has(reason)
    ? (reason as NativeCoreErrorReason)
    : undefined;
}

/**
 * Whether an update failed because this replica does not hold the row. The
 * core gives other `not_observed` failures the same code (a missing space
 * key, a merge whose inputs are pending, catalogue identities not synced
 * yet), and a synchronous NAPI throw carries no reason to tell most of them
 * apart, so this reads the core's own message.
 */
export function isRowNotHeld(error: unknown): boolean {
  if (nativeCoreErrorCode(error) !== "not_observed" || !(error instanceof Error)) return false;
  return (
    /needs the current row, but row \S+ is not loaded locally/.test(error.message) ||
    /(?:large-value cell|the edited row) is not observed/.test(error.message)
  );
}

/**
 * The core's refusal of a session's update or upsert of a row it may not
 * read or that does not exist, as a synchronous write throws it. A caller
 * that decides the same refusal itself (no row came back from the read
 * before an update) throws this, so the two read alike.
 */
export function unreadableTargetError(operation: "Update" | "Upsert", table: string): Error {
  const verb = operation.toUpperCase();
  return Object.assign(
    new Error(
      `${operation} failed: WriteError("authorization_denied: read policy denied ${verb} on table ${table}: the row does not exist or the session may not read it")`,
    ),
    { code: "permission_denied" },
  );
}

/**
 * An update of a row this replica does not hold, while the server has not
 * said whether it exists. Nothing was staged, so trying again cannot write
 * twice.
 */
export function unansweredTargetError(operation: "Update", table: string): Error {
  return Object.assign(
    new Error(
      `${operation} failed: the row in table ${table} isn't loaded on this device, and the server hasn't answered yet. Nothing was saved, so it is safe to try again.`,
    ),
    { code: "row_not_loaded" },
  );
}
