/**
 * Reads as of a past time (`asOf`): how a time lowers to the core, and the
 * position a read of the past was answered at, kept beside its rows.
 */

/** Commit positions are hybrid-clock timestamps: ms since this epoch above 10 bits of counter. */
const HLC_EPOCH_MS = 1_735_689_600_000;
const HLC_COUNTER = 1024;

// Bundlers can load more than one copy of jazz-tools in the same process.
const ANSWERED_AT = Symbol.for("jazz-tools.answeredAt");

/** @internal An `asOf` option as Unix ms, refusing anything that names no moment. */
export function asOfMs(asOf: unknown): number {
  const ms = asOf instanceof Date ? asOf.getTime() : asOf;
  if (typeof ms !== "number" || !Number.isFinite(ms) || ms < 0) {
    throw new TypeError("asOf must be a Date or a non-negative number of Unix milliseconds.");
  }
  return Math.floor(ms);
}

/** @internal The wall-clock ms an authority position was handed out at. */
export function positionMs(position: number): number {
  return Math.floor(position / HLC_COUNTER) + HLC_EPOCH_MS;
}

/** @internal Records that `rows`, a read of the past, was answered at `position`. */
export function withAnsweredAt<T extends readonly unknown[]>(
  rows: T,
  position: number | null | undefined,
): T {
  if (typeof position === "number") {
    Object.defineProperty(rows, ANSWERED_AT, { value: position, configurable: true });
  }
  return rows;
}

/** @internal The position a read of the past was answered at, if `rows` is one's result. */
export function answeredAt(rows: readonly unknown[]): number | undefined {
  return (rows as unknown as { [ANSWERED_AT]?: number })[ANSWERED_AT];
}
