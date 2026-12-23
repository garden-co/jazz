/**
 * Experimental.
 * How many read workers a SQLite core runs beside its store thread, so a
 * slow query holds up neither writes nor other users' reads: a whole
 * number (`0` is none), `"off"` (none, the default) or `"auto"`. The same values as the
 * `JAZZ_READ_WORKERS` environment variable; set here, it wins over the
 * variable.
 *
 * `"auto"` runs one per CPU core, at least 2 and at most 4, where the core
 * watches its memory and closes read workers under pressure (a `vercel()`
 * core, a `jazz-tools server`); a core in your own process (`sqlite()`)
 * has no such watch yet, so there `"auto"` runs one. A number runs that
 * many anywhere.
 */
export type ReadWorkers = number | "auto" | "off";

/** `value` if it is a {@link ReadWorkers} setting (or unset), else throws, naming `store`. */
export function checkReadWorkers(store: string, value: unknown): ReadWorkers | undefined {
  if (value === undefined || value === "auto" || value === "off") return value;
  if (typeof value === "number" && Number.isInteger(value) && value >= 0) return value;
  throw new Error(
    `${store}(): readWorkers must be a whole number of read workers (0 for none), "auto" or "off"; got ${JSON.stringify(value)}`,
  );
}
