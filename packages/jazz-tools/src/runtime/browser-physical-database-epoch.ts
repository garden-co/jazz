/**
 * Origin-wide exclusion for a physical browser persistence root.
 *
 * SharedWorker names deliberately include the deployed worker/WASM asset
 * scope. During a rolling deployment that can leave two differently-named
 * realms alive for the same IndexedDB database. IndexedDB transactions alone
 * cannot tell a newly started realm whether an `active` foreground lease is
 * genuinely abandoned or merely owned by the other realm. A Web Lock does:
 * it is held by the agent that owns the root and is released by the browser
 * when that agent dies.
 *
 * The worker also records the opaque epoch in IndexedDB. The durable token is
 * a fence for clean release and diagnostics; the Web Lock is the liveness
 * proof that permits a successor to replace an epoch left by a crashed realm.
 */

import { toError } from "./util.js";

export class BrowserPhysicalDatabaseBusyError extends Error {
  constructor(readonly databaseName: string) {
    super(
      `IndexedDB database ${databaseName} is active in another Jazz SharedWorker realm; wait for that worker to close before retrying`,
    );
    this.name = "BrowserPhysicalDatabaseBusyError";
  }
}

/** Whether `error` is a {@link BrowserPhysicalDatabaseBusyError}, also one a worker sent to its tab. */
export function isBrowserPhysicalDatabaseBusyError(error: unknown): boolean {
  return error instanceof Error && error.name === "BrowserPhysicalDatabaseBusyError";
}

export type BrowserPhysicalDatabaseEpoch = {
  readonly id: string;
  /** Resolves only once the browser has actually relinquished the Web Lock. */
  release(): Promise<void>;
};

const liveEpochs = new WeakMap<
  BrowserPhysicalDatabaseEpoch,
  {
    databaseName: string;
    active: () => boolean;
    claimed: boolean;
  }
>();

/** Consume the live lock proof once, for one page-store/tree owner. */
export function claimBrowserReclamationOwnership(
  epoch: BrowserPhysicalDatabaseEpoch,
  databaseName: string,
): () => boolean {
  const state = liveEpochs.get(epoch);
  if (!state || state.databaseName !== databaseName || !state.active() || state.claimed) {
    throw new Error("IndexedDB reclamation requires an unclaimed live database Web Lock");
  }
  state.claimed = true;
  return state.active;
}

type WebLock = object;
type LockManagerLike = {
  request<T>(
    name: string,
    options: { mode: "exclusive"; ifAvailable: true },
    callback: (lock: WebLock | null) => Promise<T> | T,
  ): Promise<T>;
};

function physicalDatabaseLockName(databaseName: string): string {
  return `jazz:browser-physical-database:${databaseName}`;
}

/**
 * What tells a worker from those of other deployments: its name is the same in
 * each deployment of a bundled app, only the address of its file differs.
 */
export function browserWorkerIdentity(workerName: string, url: string | undefined): string {
  return url ? `${url} ${workerName}` : workerName;
}

/** A lock the worker holds for as long as it holds a database. */
function databaseWorkerLockName(worker: string): string {
  return `jazz:browser-database-worker:${worker}`;
}

/**
 * Whether a page whose worker's identity begins with `worker` could open the
 * database now, as far as the page can see: no worker holds it, or its own
 * does (another tab of the same build got there first). `inUse` says whether
 * any tab still uses the database although no worker holds it.
 */
export async function canJoinBrowserPhysicalDatabase(
  databaseName: string,
  worker: string,
  inUse?: () => Promise<boolean>,
): Promise<boolean> {
  const locks = (globalThis.navigator as Navigator | undefined)?.locks;
  if (!locks?.query) return true;
  const name = physicalDatabaseLockName(databaseName);
  // A page on its way out or in the back/forward cache gets no answer.
  const answer = await locks.query().catch(() => null);
  if (!answer) return false;
  const held = answer.held ?? [];
  const ownWorker = databaseWorkerLockName(worker);
  if (held.some((lock) => lock.name?.startsWith(ownWorker))) return true;
  if (held.some((lock) => lock.name === name)) return false;
  return !(await inUse?.());
}

/** Acquire the liveness fence for exactly one physical IndexedDB database. */
export async function acquireBrowserPhysicalDatabaseEpoch(
  databaseName: string,
  lockManager: LockManagerLike | undefined = globalThis.navigator?.locks as
    | LockManagerLike
    | undefined,
): Promise<BrowserPhysicalDatabaseEpoch> {
  if (!lockManager) {
    // Failing closed matters more than silently reintroducing a multi-realm
    // foreground-identity alias. SharedWorker persistence already requires
    // a modern browser platform; Web Locks supplies its missing liveness bit.
    throw new Error("Persistent browser storage requires the Web Locks API");
  }

  let resolveEpoch!: (epoch: BrowserPhysicalDatabaseEpoch) => void;
  let rejectEpoch!: (error: Error) => void;
  const epoch = new Promise<BrowserPhysicalDatabaseEpoch>((resolve, reject) => {
    resolveEpoch = resolve;
    rejectEpoch = reject;
  });
  let releaseRequested = false;
  let release!: () => void;
  const released = new Promise<void>((resolve) => {
    release = resolve;
  });
  let resolveLockReleased!: () => void;
  const lockReleased = new Promise<void>((resolve) => {
    resolveLockReleased = resolve;
  });
  const id = crypto.randomUUID();

  void lockManager
    .request(
      physicalDatabaseLockName(databaseName),
      { mode: "exclusive", ifAvailable: true },
      async (lock) => {
        if (!lock) {
          rejectEpoch(new BrowserPhysicalDatabaseBusyError(databaseName));
          return;
        }
        const owner: BrowserPhysicalDatabaseEpoch = {
          id,
          release: () => {
            if (!releaseRequested) {
              releaseRequested = true;
              release();
            }
            return lockReleased;
          },
        };
        liveEpochs.set(owner, { databaseName, active: () => !releaseRequested, claimed: false });
        // Tells this build's other tabs that the holder is their own worker.
        const workerName = (globalThis as { name?: unknown }).name;
        if (typeof workerName === "string" && workerName)
          void lockManager
            .request(
              databaseWorkerLockName(browserWorkerIdentity(workerName, globalThis.location?.href)),
              { mode: "exclusive", ifAvailable: true },
              () => released,
            )
            .catch(() => {});
        resolveEpoch(owner);
        await released;
      },
    )
    .then(
      () => {
        releaseRequested = true;
        resolveLockReleased();
      },
      (error: unknown) => {
        releaseRequested = true;
        resolveLockReleased();
        rejectEpoch(toError(error));
      },
    );
  return await epoch;
}
