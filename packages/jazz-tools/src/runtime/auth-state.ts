import type { AuthMode, PublicSession, Session } from "./context.js";
import { resolveClientSessionStateSync, type ClientSessionInput } from "./client-session.js";

/**
 * Why the server refused a session's credential.
 *
 * - `expired`, `missing`, `invalid`: a new credential can fix it. An account
 *   context renews its own token on these.
 * - `disabled`: the app has that auth mode turned off.
 * - `revoked`: the account identity was revoked or reassigned.
 *
 * A new token cannot fix `disabled` or `revoked`.
 */
/**
 * Why the server refused this client's credential. `"update_required"`: the
 * app's server requires something this release can't give, either
 * post-quantum sign-in for this device account or, for an app that
 * encrypts, a client that follows its post-quantum encryption keys; tell
 * the user to update the app.
 */
export type AuthFailureReason =
  | "expired"
  | "missing"
  | "invalid"
  | "disabled"
  | "revoked"
  | "update_required";

/** Whether a new token can fix the refusal, so an app renews it. */
export function isRenewableAuthFailure(reason: AuthFailureReason): boolean {
  return reason !== "disabled" && reason !== "revoked" && reason !== "update_required";
}

/**
 * Whether a refusal ends a wait for the account's verification
 * (`db.encryption.ready()`): every refusal but an expired or missing
 * credential, which the session renews in a moment. An `invalid` one is the
 * server refusing this account as it is (an encrypting core refusing a
 * device account founded under another namespace), which a renewal of the
 * same key doesn't change.
 */
export function endsVerificationWait(reason: AuthFailureReason): boolean {
  return reason !== "expired" && reason !== "missing";
}

const AUTH_FAILURE_REASONS: ReadonlySet<string> = new Set<AuthFailureReason>([
  "expired",
  "missing",
  "invalid",
  "disabled",
  "revoked",
  "update_required",
]);

/**
 * The refusal's reason. A host that already classified it (the native relay
 * forwards Rust's `AuthFailureReason::as_str`) sends the reason itself, used
 * as is. Otherwise, from an older native build or a server's `WireError`,
 * the message is all there is, and its wording is matched as Rust's
 * `AuthFailureReason::from_message` does.
 */
/**
 * The reason for a refusal a native link classified, given with the server's
 * words. Rust's `AuthFailureReason` has no variant for a refused sign-in
 * mechanism and reports it as `"disabled"`; the server's message names it.
 */
export function authFailureReasonOf(reason: string, message?: string | null): AuthFailureReason {
  if (message?.toLowerCase().includes("post_quantum_required")) return "update_required";
  return mapAuthReason(reason);
}

export function mapAuthReason(reason: string): AuthFailureReason {
  if (AUTH_FAILURE_REASONS.has(reason)) return reason as AuthFailureReason;
  const lower = reason.toLowerCase();
  if (lower.includes("post_quantum_required")) return "update_required";
  if (lower.includes("expired")) return "expired";
  if (lower.includes("missing")) return "missing";
  if (lower.includes("disabled")) return "disabled";
  if (lower.includes("revoked")) return "revoked";
  return "invalid";
}

export interface AuthState {
  authMode: AuthMode;
  session: PublicSession | null;
  error?: AuthFailureReason;
}

type AuthStateListener = (state: AuthState) => void;

export interface AuthStateStoreOptions {
  initialState?: AuthState;
  lockAuthenticatedState?: boolean;
}

function authStateEquals(a: AuthState, b: AuthState): boolean {
  if (a.authMode !== b.authMode || a.error !== b.error) return false;
  const as = a.session;
  const bs = b.session;
  if (as === bs) return true;
  if (!as || !bs) return false;
  if (JSON.stringify(as.user) !== JSON.stringify(bs.user) || as.authMode !== bs.authMode) {
    return false;
  }
  return JSON.stringify(as.claims) === JSON.stringify(bs.claims);
}

function deriveAuthMode(input: ClientSessionInput): AuthMode {
  const resolved = resolveClientSessionStateSync(input);
  return resolved.session?.authMode ?? "external";
}

function deriveInitialState(input: ClientSessionInput): AuthState {
  const resolved = resolveClientSessionStateSync(input);
  return {
    authMode: resolved.session?.authMode ?? "external",
    session: resolved.session,
  };
}

export function createAuthStateStore(input: ClientSessionInput, options?: AuthStateStoreOptions) {
  const initialAuthMode = deriveAuthMode(input);
  let currentInput: ClientSessionInput = { ...input };
  let state = options?.initialState ?? deriveInitialState(input);
  const listeners = new Set<AuthStateListener>();

  const emit = () => {
    let failed = false;
    let firstError: unknown;
    for (const listener of listeners) {
      try {
        listener(state);
      } catch (error) {
        if (!failed) {
          failed = true;
          firstError = error;
        }
      }
    }
    // The state is already committed: finish publication before reporting an
    // observer failure, since an identical update will not notify again.
    if (failed) throw firstError;
  };

  const assertSamePrincipal = (nextSession: PublicSession | null): void => {
    const principal = (session: PublicSession | null | undefined) =>
      JSON.stringify(session ? [session.user, session.identity] : null);
    if (principal(state.session) !== principal(nextSession)) {
      throw new Error(
        "Changing auth principal on a live client is not supported. Recreate the Db.",
      );
    }
  };

  const setState = (nextState: AuthState): AuthState => {
    if (authStateEquals(state, nextState)) return state;
    state = nextState;
    emit();
    return state;
  };

  const jwtInput = (jwtToken?: string, trustedReservedSession?: Session): ClientSessionInput => ({
    ...currentInput,
    jwtToken,
    cookieSession: undefined,
    trustedReservedSession,
  });

  const cookieInput = (cookieSession?: Session): ClientSessionInput => ({
    ...currentInput,
    jwtToken: undefined,
    cookieSession,
    trustedReservedSession: undefined,
  });

  /** Resolve `nextInput` and check it keeps the principal, without changing state. */
  const validateInput = (nextInput: ClientSessionInput): boolean => {
    if (options?.lockAuthenticatedState) return false;
    assertSamePrincipal(resolveClientSessionStateSync(nextInput).session);
    return true;
  };

  const applyInput = (nextInput: ClientSessionInput): AuthState => {
    if (options?.lockAuthenticatedState) {
      return state;
    }

    const resolved = resolveClientSessionStateSync(nextInput);
    assertSamePrincipal(resolved.session);
    currentInput = nextInput;
    return setState({ authMode: initialAuthMode, session: resolved.session });
  };

  return {
    getState(): AuthState {
      return state;
    },

    onChange(listener: AuthStateListener): () => void {
      listeners.add(listener);
      listener(state);
      return () => {
        listeners.delete(listener);
      };
    },

    markUnauthenticated(reason: AuthFailureReason): AuthState {
      return setState({ authMode: initialAuthMode, session: state.session, error: reason });
    },

    clearError(): AuthState {
      if (state.error === undefined) return state;
      state = { authMode: state.authMode, session: state.session };
      emit();
      return state;
    },

    /** Validate a prospective token update without changing state or notifying listeners. */
    validateJwtToken(jwtToken?: string, trustedReservedSession?: Session): boolean {
      return validateInput(jwtInput(jwtToken, trustedReservedSession));
    },

    /** Validate a prospective cookie update without changing state or notifying listeners. */
    validateCookieSession(cookieSession?: Session): boolean {
      return validateInput(cookieInput(cookieSession));
    },

    applyJwtToken(jwtToken?: string, trustedReservedSession?: Session): AuthState {
      return applyInput(jwtInput(jwtToken, trustedReservedSession));
    },

    applyCookieSession(cookieSession?: Session): AuthState {
      return applyInput(cookieInput(cookieSession));
    },
  };
}
