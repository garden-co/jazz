/** Stable `code` of a {@link StoreHeldByAnotherTabError}. */
export const STORE_HELD_BY_ANOTHER_TAB_ERROR_CODE = "store_held_by_another_tab";

/**
 * Another tab of this browser holds this account's local store, so this tab
 * cannot open it yet. One store serves one sign-in and one schema at a time:
 *
 * - A guest signs up (or in) in one tab while another tab is still the
 *   guest. The other tab normally follows the sign-up within moments, or
 *   closes.
 * - A deploy changed the app's schema, and another tab runs a build Jazz
 *   can't order against this one (neither's schema history contains the
 *   other's, or one ships none). That tab reloads, or closes. (Builds it can
 *   order don't wait: the newer one takes the store and the older tabs
 *   reload, see `createJazzClient`'s `onNewerBuild`.)
 *
 * - A deploy changed the address of Jazz's worker file (a new Jazz version,
 *   or a build that names every deployment in it), and another tab still runs
 *   the earlier one. With `localFirst: "now"`, `createJazzClient` rejects
 *   with this error after a few seconds: call it again. A session from
 *   `startJazzClient` or a provider shows it (`status: "error"`), and starts
 *   on its own once the other tab lets go; with `recovery: "action"` it
 *   waits for `retry()`, which repeats what the user asked for. With
 *   `"background"`, the default, the session runs on the
 *   thin client meanwhile, with this error in its snapshot's
 *   `localFirstUnavailable.error`.
 *
 * In the first two cases this tab joins on its own once the other tab lets
 * go. Until then its sync status is `connecting`.
 *
 * If the other tab does not let go for a while (it is frozen in the
 * background, or the user keeps the other build open), the
 * status becomes `{ state: "offline", reason: "held-by-another-tab",
 * retrying: true }`, and reads and waits that were waiting for the store
 * fail with this error, so the app can ask the user to close or reload the
 * other tab. The tab keeps trying in the background and joins as soon as
 * the other tab lets go. Writes made in the meantime stay in this tab's
 * memory until it joins: a reload before then loses them.
 *
 * A wait or read that failed with this error stays failed: it doesn't
 * resume when the tab joins. The writes behind a failed `wait()` are not
 * lost; they go to the store once the tab joins. Call `wait()` (or the
 * read) again once the sync status is no longer `held-by-another-tab`.
 * Calling it while the store is still held fails at once with this error.
 * Live queries that read only this tab's own data keep running throughout.
 *
 * `db.deleteClientStorage()` waits for the store the same way, and fails
 * with this error past the same patience; called again once the other tab
 * lets go, it deletes the store.
 *
 * Detect it with {@link isStoreHeldByAnotherTabError}, which checks the
 * stable `code`.
 */
export class StoreHeldByAnotherTabError extends Error {
  override readonly name = "StoreHeldByAnotherTabError";
  readonly code = STORE_HELD_BY_ANOTHER_TAB_ERROR_CODE;

  constructor(
    message = "Another tab holds this account's local store under another sign-in: close or reload that other tab. This tab joins once it lets go; reloading this tab first loses its unsynced writes",
    options?: { cause?: unknown },
  ) {
    super(message, options);
  }
}

/** Whether `error` is a {@link StoreHeldByAnotherTabError}, by its stable `code`. */
export function isStoreHeldByAnotherTabError(
  error: unknown,
): error is Error & { readonly code: typeof STORE_HELD_BY_ANOTHER_TAB_ERROR_CODE } {
  if (!error || typeof error !== "object") return false;
  return (error as { code?: unknown }).code === STORE_HELD_BY_ANOTHER_TAB_ERROR_CODE;
}

/** Whether the store is free, or this build's own worker has it. `inUse` asks for signs of other tabs. */
type IsFree = (inUse?: () => Promise<boolean>) => Promise<boolean>;
const releases = new WeakMap<object, IsFree>();

/** @internal A worker of another build owns the store: `isFree` asks whether it still does. */
export function storeHeldByAnotherWorkerError(
  busy: string,
  isFree: IsFree,
): StoreHeldByAnotherTabError {
  const error = new StoreHeldByAnotherTabError(
    `Another tab runs another deployment of this app and holds this account's local store: close or reload that tab (${busy})`,
  );
  releases.set(error, isFree);
  return error;
}

/** @internal Whether a worker of another build held the store when this start failed. */
export function heldByAnotherWorker(error: unknown): error is StoreHeldByAnotherTabError {
  return typeof error === "object" && error !== null && releases.has(error);
}

/**
 * @internal The start that failed with `error` waits for the tabs too, not
 * only for their worker: WebKit can replace a worker while its tabs stay open,
 * and nothing holds the store for that moment.
 */
export function waitForTabsToo(error: unknown, inUse: () => Promise<boolean>): void {
  if (!heldByAnotherWorker(error)) return;
  const isFree = releases.get(error)!;
  releases.set(error, () => isFree(inUse));
}

const RELEASE_CHECK_MS = 1_000;
const MAX_RELEASE_WAIT_MS = 60_000;

/**
 * @internal Resolves `true` once the worker that held the store let go, or
 * `false` once `stop()` says so. After `refusals` earlier starts that found
 * the store held although it had looked free, it waits longer. It looks from time to time instead of queueing
 * for the worker's lock: a page frozen while it queues would be granted the
 * lock and keep every worker from the store.
 */
export async function otherWorkerReleased(
  error: StoreHeldByAnotherTabError,
  stop: () => boolean,
  refusals = 0,
): Promise<boolean> {
  const isFree = releases.get(error);
  const atLeast =
    refusals > 1 ? Math.min(RELEASE_CHECK_MS * 2 ** refusals, MAX_RELEASE_WAIT_MS) : 0;
  for (let waited = RELEASE_CHECK_MS; isFree && !stop(); waited += RELEASE_CHECK_MS) {
    await new Promise((resolve) => setTimeout(resolve, RELEASE_CHECK_MS));
    if (stop()) return false;
    if (waited >= atLeast && (await isFree())) return true;
  }
  return false;
}

/** @internal Run `start` again each time a worker of another build that held the store let go. */
export async function startOnceReleased<T>(
  start: () => Promise<T>,
  stop: () => boolean,
  onHeld?: (error: StoreHeldByAnotherTabError) => void,
): Promise<T> {
  for (let refusals = 0; ; refusals++) {
    try {
      return await start();
    } catch (error) {
      if (!heldByAnotherWorker(error)) throw error;
      onHeld?.(error);
      if (!(await otherWorkerReleased(error, stop, refusals))) throw error;
    }
  }
}
