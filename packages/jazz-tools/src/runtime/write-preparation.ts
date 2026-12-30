/** Serialises preparation and staging, without waiting for write durability. */
export class WritePreparation {
  pending?: Promise<void>;
  private error?: unknown;
  failed = false;
  get failure(): unknown {
    return this.error;
  }
  set failure(error: unknown) {
    this.failed = true;
    this.error = error;
  }
  cancelled = false;
  /** How many operations have succeeded behind or as this queue's head. */
  succeeded = 0;

  constructor(private readonly failClosed = false) {}

  run<T>(operation: () => T | Promise<T>): T | Promise<T> {
    const start = () => {
      if (this.failed) throw this.failure;
      return operation();
    };
    const result = this.pending ? this.pending.then(start) : start();
    if (result instanceof Promise) {
      const tail = result.then(
        () => {
          this.succeeded++;
        },
        (error) => {
          if (this.failClosed) this.failure = error;
        },
      );
      this.pending = tail;
      tail.then(() => {
        if (this.pending === tail) this.pending = undefined;
      });
    }
    return result;
  }

  async drain(): Promise<void> {
    await this.pending;
    if (this.failed) throw this.failure;
  }
}

const owners = new WeakMap<object, WritePreparation>();
export function getOwnerPreparation(
  client: object & { preparationOwner?: () => object },
): WritePreparation | undefined {
  return owners.get(client.preparationOwner?.() ?? client);
}

export function ownerPreparation(
  client: object & { preparationOwner?: () => object },
): WritePreparation {
  const owner = client.preparationOwner?.() ?? client;
  let preparation = owners.get(owner);
  if (!preparation) owners.set(owner, (preparation = new WritePreparation()));
  return preparation;
}

/**
 * A place among the writes that wait on `client`: `started` once those before
 * it ran, and those after it wait until `end` is called.
 */
export interface PreparationTurn {
  readonly started: Promise<void>;
  end(): void;
}

/** How long a stream in a turn may send nothing before those after it stop waiting. */
export const SILENT_STREAM_TURN_MS = 2_000;

/** How long a turn still holds the queue once its client handed over (see {@link limitTurns}). */
const HANDED_OVER_TURN_MS = 2_000;

/** The turns of an owner that started, and whether they are limited. */
interface OwnerTurns {
  readonly started: Set<() => void>;
  limited: boolean;
  /** One reached the limit: those after it don't wait for the same silence. */
  gaveUp: boolean;
}

const turnsOf = new WeakMap<object, OwnerTurns>();

function ownerTurns(client: object & { preparationOwner?: () => object }): OwnerTurns {
  const owner = client.preparationOwner?.() ?? client;
  let turns = turnsOf.get(owner);
  if (!turns) turnsOf.set(owner, (turns = { started: new Set(), limited: false, gaveUp: false }));
  return turns;
}

export function takePreparationTurn(
  client: object & { preparationOwner?: () => object },
): PreparationTurn {
  const turns = ownerTurns(client);
  let timer: ReturnType<typeof setTimeout> | undefined;
  let resolveEnded!: () => void;
  const ended = new Promise<void>((resolve) => (resolveEnded = resolve));
  let over = false;
  const end = () => {
    over = true;
    clearTimeout(timer);
    turns.started.delete(limit);
    resolveEnded();
  };
  const limit = () => {
    if (turns.gaveUp) return end();
    timer ??= setTimeout(() => {
      turns.gaveUp = true;
      for (const other of Array.from(turns.started)) other();
    }, HANDED_OVER_TURN_MS);
  };
  const started = new Promise<void>((start) => {
    void ownerPreparation(client).run(() => {
      start();
      if (!over) {
        turns.started.add(limit);
        if (turns.limited) limit();
      }
      return ended;
    });
  });
  return { started, end };
}

/**
 * `client` handed over to a successor, whose writes and reads wait for its
 * queue. A commit there may never be answered (the connection is gone), so
 * from now on each turn ends by itself a moment after it started: long enough
 * to keep the order while the server answers.
 */
export function limitTurns(client: object & { preparationOwner?: () => object }): void {
  const turns = ownerTurns(client);
  turns.limited = true;
  for (const limit of Array.from(turns.started)) limit();
}

/** Ordinary synchronous operations need no preparation object. */
export function runAfterPreparation<T>(
  client: object & {
    preparationOwner?: () => object;
    retryAfterKey?: <R>(operation: () => R) => R | Promise<R>;
  },
  operation: () => T | Promise<T>,
): T | Promise<T> {
  // A write to an encrypted space waits for its key (see `retryAfterKey`).
  const attempt = client.retryAfterKey
    ? () => client.retryAfterKey!(operation) as T | Promise<T>
    : operation;
  const preparation = getOwnerPreparation(client);
  if (preparation?.pending) return preparation.run(attempt);
  const result = attempt();
  return result instanceof Promise ? ownerPreparation(client).run(() => result) : result;
}
