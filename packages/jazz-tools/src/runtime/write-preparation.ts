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

  constructor(private readonly failClosed = false) {}

  run<T>(operation: () => T | Promise<T>): T | Promise<T> {
    const start = () => {
      if (this.failed) throw this.failure;
      return operation();
    };
    const result = this.pending ? this.pending.then(start) : start();
    if (result instanceof Promise) {
      const tail = result.then(
        () => {},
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

/**
 * `operation` of a transaction: after the transaction's earlier operations
 * (`preparation`) and, among the writes of `client`'s runtime, at the place
 * this call takes now. A transaction whose begin waits in the runtime's
 * queue (a hand-off from the thin client, an encrypted space's key) would
 * otherwise join that queue only once its own preparation reached the
 * operation, behind writes made after it (a write right after `commit()`
 * ran before the commit). Without both waiting, as
 * `preparation.run(() => runAfterPreparation(client, operation))`.
 */
export function runInTransactionOrder<T>(
  preparation: WritePreparation,
  client: object & {
    preparationOwner?: () => object;
    retryAfterKey?: <R>(operation: () => R) => R | Promise<R>;
  },
  operation: () => T | Promise<T>,
): T | Promise<T> {
  const owner = getOwnerPreparation(client);
  if (!preparation.pending || !owner?.pending)
    return preparation.run(() => runAfterPreparation(client, operation));
  // Its place in the runtime's queue, taken now: reached once the writes
  // ahead of it ran, held until the operation ran.
  let reach!: () => void;
  let refuse!: (error: unknown) => void;
  const reached = new Promise<void>((resolve, reject) => {
    reach = resolve;
    refuse = reject;
  });
  let finish!: () => void;
  const finished = new Promise<void>((resolve) => (finish = resolve));
  void Promise.resolve(
    owner.run(() => {
      reach();
      return finished;
    }),
  ).catch(refuse);
  const ran = preparation.run(async () => {
    await reached;
    return client.retryAfterKey ? client.retryAfterKey(operation) : operation();
  });
  void Promise.resolve(ran).then(finish, finish);
  return ran;
}
