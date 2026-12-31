import { describe, expect, it, vi } from "vitest";
import { withAuthorToken } from "../runtime/local-first-sign-in.js";
import { ReactNativeRuntimeSource } from "./runtime-source.js";

vi.mock("jazz-rn/relay", () => ({ installNativeForegroundRuntime: vi.fn() }));
// The app's bearer, as an admitted account config carries it.
vi.mock("../accounts/config-capability.js", async (importOriginal) => ({
  ...(await importOriginal<object>()),
  accountConfigBearer: (config: { bearer?: () => Promise<string> }) => config.bearer,
}));
vi.mock("../runtime/default-runtime-source.js", () => {
  throw new Error("React Native must not load the WASM runtime");
});

/** A source that admitted a backend user's scope, with a client open on it. */
function admittedSource(
  authRejected: string | null,
  bearer = vi.fn(async (): Promise<string> => "bearer-renewed"),
) {
  const capability = new Uint8Array(32).fill(5);
  const refreshAccountSession = vi.fn();
  const reconnectNativeUpstream = vi.fn();
  const source = new ReactNativeRuntimeSource();
  Object.assign(source, {
    ownsAdmission: true,
    admittedCapability: capability,
    foregroundFactory: { refreshAccountSession },
    lifecycleForeground: {
      nativeConnectionStatus: () => ({ authRejected }),
      reconnectNativeUpstream,
    },
  });
  const config = { appId: "app", cookieSession: { claims: {} }, bearer } as never;
  const reconnect = () =>
    (
      source as unknown as { reconnectOwnedUpstream(config: never): Promise<void> }
    ).reconnectOwnedUpstream(config);
  const refresh = (token: string) => source.refreshAccountToken(token);
  return { capability, refreshAccountSession, reconnectNativeUpstream, bearer, reconnect, refresh };
}

describe("React Native reconnect of an admitted backend user", () => {
  it("hands a refused worker the app's current bearer before it reconnects", async () => {
    const source = admittedSource("token expired");
    await source.reconnect();
    expect(source.refreshAccountSession).toHaveBeenCalledExactlyOnceWith(
      source.capability,
      JSON.stringify({ bearer: "bearer-renewed", claims: {} }),
    );
    expect(source.reconnectNativeUpstream).toHaveBeenCalledOnce();
  });

  // Asking the app on every reconnect would hold each one, and a disconnect
  // queued behind it, on the app's bearer.
  it("reconnects a worker that was not refused without waiting on the app", async () => {
    const source = admittedSource(null);
    await source.reconnect();
    expect(source.bearer).not.toHaveBeenCalled();
    expect(source.refreshAccountSession).not.toHaveBeenCalled();
    expect(source.reconnectNativeUpstream).toHaveBeenCalledOnce();
  });

  // The reconnect runs in the shared transport queue: a bearer that never
  // settles (a token refresh hanging offline) must not hold it, or every
  // later disconnect and reconnect, forever.
  it("reconnects with the worker's bearer when the app's never answers", async () => {
    vi.useFakeTimers();
    try {
      const source = admittedSource(
        "token expired",
        vi.fn(() => new Promise<string>(() => {})),
      );
      const reconnected = source.reconnect();
      await vi.advanceTimersByTimeAsync(30_000);
      await reconnected;
      expect(source.refreshAccountSession).not.toHaveBeenCalled();
      expect(source.reconnectNativeUpstream).toHaveBeenCalledOnce();
    } finally {
      vi.useRealTimers();
    }
  });
});

describe("React Native renewal of a device account's token", () => {
  const token = (kind: string) =>
    `e30.${btoa(JSON.stringify({ iss: "urn:jazz:local-first", sub: "00000000-0000-4000-8000-000000000001" }))}.${kind}`;

  // The relay can't check a composite token (#7013), so its Ed25519 twin goes
  // along as the account's proof.
  it("hands the relay a composite token's Ed25519 twin with it", () => {
    const source = admittedSource(null);
    const composite = withAuthorToken(token("composite"), token("ed25519"));
    expect(source.refresh(composite)).toBe(true);
    expect(JSON.parse(source.refreshAccountSession.mock.calls[0]![1])).toMatchObject({
      jwt: composite,
      author_token: token("ed25519"),
    });
  });

  it("sends an Ed25519 token alone, as its own proof", () => {
    const source = admittedSource(null);
    source.refresh(token("alone"));
    const sent = JSON.parse(source.refreshAccountSession.mock.calls[0]![1]);
    expect(sent.jwt).toBe(token("alone"));
    expect(sent).not.toHaveProperty("author_token");
  });
});
