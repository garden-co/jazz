import type { BackendAuth } from "./enrollment.js";
import { createListeners, toError } from "../runtime/util.js";
import { AccountAuthError, LINK_NEEDS_GUEST_MESSAGE } from "./registry-client.js";
/** Framework-independent account selection. Credentials live in handles, never snapshots. */
export interface AccountIdentity {
  readonly issuer: string;
  readonly subject: string;
}

declare const accountHandleBrand: unique symbol;
/** Created only by account enrollment helpers; not a serializable credential. */
export interface AccountHandle {
  readonly [accountHandleBrand]: true;
  readonly id: string;
  readonly identity: AccountIdentity;
  /** For a user your backend signed in: the claims its `authenticate` returned at sign-in. */
  readonly claims?: Readonly<Record<string, unknown>>;
}

export type AccountOperation = "loginWithBackend" | "linkWithBackend";
export interface AccountSnapshot {
  readonly account: AccountHandle | undefined;
  readonly pending: AccountOperation | undefined;
  readonly error: Error | undefined;
}

/** @internal Host-owned persistence of actual account-selection transitions. */
export interface AccountSelectionDurability {
  /** Queue this selection before returning; a synchronous failure is retried explicitly. */
  selectionChanged(account: AccountHandle | undefined): void;
  settle(retry: boolean): Promise<void>;
  /**
   * A sign-out of `account` (the selection) begins. A host that keeps the
   * selection records the sign-out now, before the client closes, so one
   * the client can't finish (writes that can't upload yet) still holds
   * across reloads. The selection itself changes only once it finishes.
   */
  signOutRequested?(account: AccountHandle): Promise<void> | void;
}

/** @internal Enrollment boundary implemented by first-party account adapters. */
export interface AccountEnrollment<Auth> {
  createLocalFirst(): AccountHandle;
  restoreLocalFirst?(secret: string): AccountHandle;
  /**
   * Revoke every handle this enrollment issued. `keep` stays valid (its
   * client still uploads a signed-out user's last writes) until the
   * returned release revokes it too.
   */
  logout?(options?: { keep?: AccountHandle }): (() => void) | void;
  /** The Node backend host only: admit this process with the core's backend secret. */
  admitBackend?(auth: BackendAuth): Promise<AccountHandle>;
  loginWithBackend?(): Promise<AccountHandle>;
  /** Link the selected local-first guest to the user the backend names. */
  linkWithBackend?(account: AccountHandle): Promise<AccountHandle>;
}

export class AccountOperationSuperseded extends Error {
  constructor() {
    super("Account selection changed while this operation was pending");
    this.name = "AccountOperationSuperseded";
  }
}

const backendAdmitters = new WeakMap<
  AccountManager<unknown>,
  (auth: BackendAuth) => Promise<AccountHandle>
>();

/**
 * @internal Select the backend account `createJazz` opens its own session
 * with, once when the session starts. Not reachable from the package's
 * exports: no public session or manager can switch to a backend account.
 */
export function admitBackendAccount(
  manager: AccountManager<unknown>,
  auth: BackendAuth,
): Promise<AccountHandle> {
  const admit = backendAdmitters.get(manager);
  if (!admit) return Promise.reject(new Error("Unknown account manager"));
  return admit(auth);
}

/** Shared state machine. Each SSR request must own its own instance. */
export class AccountManager<Auth> {
  private snapshot: AccountSnapshot = Object.freeze({
    account: undefined,
    pending: undefined,
    error: undefined,
  });
  private generation = 0;
  // Pending/error-only publications and retries retain the same selection token.
  private selectionDurabilityAttempt: { error?: Error } = {};
  private listeners = createListeners("Account state observer failed");

  /** @internal Public factories supply the verified enrollment adapter. */
  constructor(
    private readonly enrollment: AccountEnrollment<Auth>,
    initialAccount?: AccountHandle,
    private readonly selectionDurability?: AccountSelectionDurability,
  ) {
    backendAdmitters.set(this as AccountManager<unknown>, async (auth) => {
      if (!this.enrollment.admitBackend)
        throw new Error("Backend accounts are unavailable on this host");
      const generation = ++this.generation;
      const account = await this.enrollment.admitBackend(auth);
      if (generation !== this.generation) throw new AccountOperationSuperseded();
      this.publish({ account, pending: undefined, error: undefined });
      return account;
    });
    if (initialAccount)
      this.snapshot = Object.freeze({
        account: initialAccount,
        pending: undefined,
        error: undefined,
      });
  }

  readonly getSnapshot = (): AccountSnapshot => this.snapshot;
  readonly subscribe = this.listeners.subscribe;

  /** @internal Await host persistence before opening the selected account's client. */
  settleSelection(retry = false): Promise<void> {
    const attempt = this.selectionDurabilityAttempt;
    if (retry && attempt.error) {
      this.queueSelectionPersistence();
      this.listeners.notify();
      if (attempt !== this.selectionDurabilityAttempt)
        return Promise.reject(new AccountOperationSuperseded());
    }
    if (attempt.error) return Promise.reject(attempt.error);
    return this.selectionDurability?.settle(retry) ?? Promise.resolve();
  }

  /** @internal Surface host storage failure without changing the selected account. */
  reportPersistenceError(cause: unknown): void {
    const error = toError(cause);
    this.publish({ ...this.snapshot, error });
  }

  getLoggedIn(): AccountHandle | undefined {
    return this.snapshot.account;
  }

  createLocalFirst(): AccountHandle {
    const account = this.enrollment.createLocalFirst();
    this.generation++;
    this.publish({ account, pending: undefined, error: undefined });
    return account;
  }

  /** Restore a local signing root outside any context, after its ordinary shutdown. */
  restoreLocalFirst(secret: string): AccountHandle {
    if (!this.enrollment.restoreLocalFirst)
      throw new Error("Local account recovery is unavailable");
    const account = this.enrollment.restoreLocalFirst(secret);
    this.generation++;
    this.publish({ account, pending: undefined, error: undefined });
    return account;
  }

  loginWithBackend(): Promise<AccountHandle> {
    return this.run("loginWithBackend", () => {
      if (!this.enrollment.loginWithBackend)
        throw new Error("Backend sign-in is unavailable on this host");
      return this.enrollment.loginWithBackend();
    });
  }

  linkWithBackend(): Promise<AccountHandle> {
    const account = this.snapshot.account;
    return this.run("linkWithBackend", () => {
      if (!account)
        throw new AccountAuthError("device_account_required", undefined, LINK_NEEDS_GUEST_MESSAGE);
      if (!this.enrollment.linkWithBackend)
        throw new Error("Backend sign-in is unavailable on this host");
      return this.enrollment.linkWithBackend(account);
    });
  }

  /** @internal A sign-out of the selected account begins (see `AccountSelectionDurability.signOutRequested`). */
  async requestSignOut(): Promise<void> {
    const account = this.snapshot.account;
    if (account) await this.selectionDurability?.signOutRequested?.(account);
  }

  /**
   * Sign out. With `keep`, that handle's credential outlives the sign-out
   * until the returned release (a `signing-out` session's client still
   * uploads with it); every other handle is revoked now.
   */
  logout(options: { keep?: AccountHandle } = {}): () => void {
    this.generation++;
    const release = this.enrollment.logout?.(options);
    this.publish({ account: undefined, pending: undefined, error: undefined });
    return release ?? (() => {});
  }

  private async run(
    operation: AccountOperation,
    enroll: () => Promise<AccountHandle>,
  ): Promise<AccountHandle> {
    const generation = ++this.generation;
    this.publish({ ...this.snapshot, pending: operation, error: undefined });
    try {
      if (generation !== this.generation) throw new AccountOperationSuperseded();
      const account = await enroll();
      if (generation !== this.generation) throw new AccountOperationSuperseded();
      this.publish({ account, pending: undefined, error: undefined });
      if (generation !== this.generation) throw new AccountOperationSuperseded();
      return account;
    } catch (cause) {
      const error = toError(cause);
      if (generation === this.generation) {
        this.publish({ ...this.snapshot, pending: undefined, error });
      }
      throw error;
    }
  }

  private publish(snapshot: AccountSnapshot): void {
    const previousAccount = this.snapshot.account;
    this.snapshot = Object.freeze(snapshot);
    if (snapshot.account !== previousAccount) {
      this.selectionDurabilityAttempt = {};
      this.queueSelectionPersistence();
    }
    if (this.selectionDurabilityAttempt.error && this.snapshot.error === undefined) {
      this.snapshot = Object.freeze({
        ...this.snapshot,
        error: this.selectionDurabilityAttempt.error,
      });
    }
    this.listeners.notify();
  }

  private queueSelectionPersistence(): void {
    const attempt = this.selectionDurabilityAttempt;
    const previousError = attempt.error;
    try {
      this.selectionDurability?.selectionChanged(this.snapshot.account);
      if (attempt !== this.selectionDurabilityAttempt) return;
      attempt.error = undefined;
      if (previousError && this.snapshot.error === previousError)
        this.snapshot = Object.freeze({ ...this.snapshot, error: undefined });
    } catch (cause) {
      // A re-entrant selection owns its own outcome; an older hook cannot poison it.
      if (attempt !== this.selectionDurabilityAttempt) return;
      attempt.error = toError(cause);
      this.snapshot = Object.freeze({ ...this.snapshot, error: attempt.error });
    }
  }
}
