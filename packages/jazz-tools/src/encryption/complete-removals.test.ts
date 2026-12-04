import { expect, expectTypeOf, it } from "vitest";
import {
  Encryption,
  EncryptionError,
  type EncryptionNative,
  type RemovalOutcome,
} from "./index.js";

it("keeps the refusals tried before a failure that ends completeRemovals", async () => {
  // The runtime's rejection when a refusal came before an account read failed.
  const refusal = {
    deviceId: "26b3d51b-3fd3-4d7f-a889-f2fdc5792b1e",
    error: "device-not-active: E2EE operation refused",
  };
  const detail = {
    error: "store: the private store failed: account read failed",
    outcomes: [refusal],
  };
  const native: EncryptionNative = {
    takeEncryptionReports: () => [],
    encryptionState: () => JSON.stringify({ status: "active" }),
    encryptionCall: async (op: string) => {
      expect(op).toBe("completeRemovals");
      throw new Error(`removals: ${JSON.stringify(detail)}`);
    },
  };
  const encryption = new Encryption(native);

  const error = await encryption.devices.completeRemovals().catch((error: unknown) => error);
  expect(error).toBeInstanceOf(EncryptionError);
  if (error instanceof EncryptionError) {
    expectTypeOf(error.outcomes).toEqualTypeOf<readonly RemovalOutcome[] | undefined>();
    // The failure's own code and message, as when it is told alone.
    expect(error.code).toBe("store");
    expect(error.message).toBe("the private store failed: account read failed");
    expect(error.outcomes).toEqual([refusal]);
  }
});

it("leaves outcomes unset on a failure before any request was tried", async () => {
  const native: EncryptionNative = {
    takeEncryptionReports: () => [],
    encryptionState: () => JSON.stringify({ status: "active" }),
    encryptionCall: async () => {
      throw new Error("store: the private store failed: account read failed");
    },
  };
  const error = await new Encryption(native).devices
    .completeRemovals()
    .catch((error: unknown) => error);
  expect(error).toBeInstanceOf(EncryptionError);
  expect((error as EncryptionError).code).toBe("store");
  expect((error as EncryptionError).outcomes).toBeUndefined();
});
