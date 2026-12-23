import type { MemberRow } from "./index.js";

/** One added member whose key delivery is left to later (see {@link KeyDeliveryPendingError}). */
export type PendingKeyDelivery = {
  /** The member row the write added. */
  row: MemberRow;
  /** Why the key wasn't delivered now: `"<code>: <message>"`, for example `"database: NotObserved: …: this client is offline"`. */
  reason: string;
};

/**
 * A wait at the global tier for a write that added members to an encrypted
 * space (`members.add(...).wait({ tier: "global" })`, or the wait of a
 * transaction that added them, such as the one creating a space with its
 * members) also waits for the key delivery to each added account. It rejects
 * with this error when a delivery could not be made now: offline, an
 * account without a sealing key yet, an account history this client cannot
 * read, or this device holding no key of the space.
 *
 * The member **was** added: its row reached the server. The delivery stays
 * queued, and this client's runtime, or another member's that holds the
 * key, delivers it later. Don't retry the add.
 */
export class KeyDeliveryPendingError extends Error {
  readonly name = "KeyDeliveryPendingError";
  readonly code = "key-delivery-pending";

  /**
   * What the wait resolves with otherwise: the added member's row for
   * `members.add(...).wait(...)`, or the transaction callback's result for
   * a transaction's wait.
   */
  readonly value: unknown;

  constructor(
    readonly members: PendingKeyDelivery[],
    value?: unknown,
  ) {
    super(
      `The member was added, but the key delivery to ${members.length === 1 ? "it" : `${members.length} of the added members`} ` +
        `is pending (${members[0]?.reason ?? "unknown"}); it stays queued, so don't retry the add`,
    );
    this.value = value;
  }

  /**
   * @internal This error, carrying the wait's `value`, with this error's
   * stack (where the delivery wait rejected).
   */
  withValue(value: unknown): KeyDeliveryPendingError {
    const error = new KeyDeliveryPendingError(this.members, value);
    if (this.stack !== undefined) error.stack = this.stack;
    return error;
  }

  /** The first pending member's row. */
  get row(): MemberRow {
    return this.members[0]!.row;
  }
}
