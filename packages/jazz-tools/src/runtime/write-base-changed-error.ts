/** Stable `code` of a {@link WriteBaseChangedError}. */
export const WRITE_BASE_CHANGED_ERROR_CODE = "write_base_changed";

/** A write that was not stored, so the app can offer it again. */
export interface UnstoredWrite {
  readonly table: string;
  readonly id: string;
  /**
   * What the app tried to write, as it passed it. For an encrypted table
   * this is decrypted content: don't log it or send it to an error reporter.
   * It is not enumerable, so `JSON.stringify`, spreading and most reporters
   * leave it out.
   */
  readonly values: Readonly<Record<string, unknown>>;
}

/** `target` with a `values` that serializing and spreading leave out. */
function hideValues<T extends object>(
  target: T,
  values: Readonly<Record<string, unknown>>,
): T & Pick<UnstoredWrite, "values"> {
  return Object.defineProperty(target, "values", {
    value: values,
    enumerable: false,
  }) as T & Pick<UnstoredWrite, "values">;
}

/**
 * A write that had to wait was not stored, because a column that merges
 * (text or a counter, say) no longer holds what it held when the write was
 * made, or could not be read then. It is not stored, so that the author can
 * look at the newer value first.
 *
 * Nothing of the write was stored or sent, so it is safe to read the row and
 * write again. In a transaction, the whole transaction fails.
 *
 * A write waits, for example, behind an earlier write that still has to load
 * its row, or for the key of an encrypted space. Without a `wait()` on the
 * write, `db.onMutationError` receives this as an event with the same `code`
 * and a `write` naming the row and what was to be written.
 */
export class WriteBaseChangedError extends Error implements UnstoredWrite {
  override readonly name = "WriteBaseChangedError";
  readonly code = WRITE_BASE_CHANGED_ERROR_CODE;
  /** See {@link UnstoredWrite.values}: decrypted content, which should not be logged. */
  declare readonly values: Readonly<Record<string, unknown>>;

  constructor(
    operation: "Update" | "Upsert",
    readonly table: string,
    readonly id: string,
    /** The columns that changed, or could not be read. */
    readonly columns: readonly string[],
    values: Readonly<Record<string, unknown>>,
    why: "changed" | "unreadable" = "changed",
  ) {
    const named = columns.map((column) => `\`${column}\``).join(", ");
    super(
      `${operation} of \`${table}\` was not stored: ${named} ` +
        (why === "changed"
          ? "changed while the write was waiting."
          : "could not be read when the write was made.") +
        " Read the row and write again.",
    );
    hideValues(this, values);
  }
}

/** The write `error` says was not stored, for a mutation event. */
export function unstoredWrite(error: unknown): UnstoredWrite | undefined {
  return error instanceof WriteBaseChangedError
    ? hideValues({ table: error.table, id: error.id }, error.values)
    : undefined;
}

/**
 * `event` as Jazz logs it. A copy, as a console can show the properties of an
 * object that are not enumerable: this one doesn't have the written values.
 */
export function loggableMutationEvent<T extends { write?: UnstoredWrite }>(event: T): T {
  return event.write ? { ...event, write: { ...event.write } } : event;
}
