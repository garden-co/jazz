import { beforeEach, expect, it, vi } from "vitest";
import { AccountManager } from "../accounts/state.js";
import { makeFakeAccount } from "../react-core/test-utils.js";
import { openNativeSessionCore } from "./create-jazz-session.js";

const mocks = vi.hoisted(() => ({ accounts: vi.fn(), client: vi.fn() }));
vi.mock("./create-account-manager.js", () => ({ createAccountManager: mocks.accounts }));
vi.mock("./create-jazz-client.js", () => ({ openJazzClient: mocks.client }));

beforeEach(() => vi.resetAllMocks());

it("prepares accounts that publish their composite key, as Expo's and React Native's do", async () => {
  const retained = makeFakeAccount();
  mocks.accounts.mockResolvedValue(
    new AccountManager(
      {
        createLocalFirst: () => retained,
        restoreLocalFirst: () => retained,
        loginWithBackend: async () => retained,
        logout: () => {},
      },
      retained,
    ),
  );
  mocks.client.mockResolvedValue({ shutdown: async () => {} });
  const config = { serverUrl: null, initial: "device" as const };
  await openNativeSessionCore(config);
  expect(mocks.accounts).toHaveBeenCalledExactlyOnceWith(config, {
    encrypts: false,
    publishesKeys: true,
  });
});
