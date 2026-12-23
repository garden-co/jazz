import { expect, it } from "vitest";
import { Encryption, type EncryptionNative } from "./index.js";
import { formatSecret } from "../local-first-auth/secret.js";

// Before the runtime's loop has verified the account, a device account's
// secret is asked first and handed to the loop (`recoveryAtStart`), which
// recovers in the turn that verifies. The caller still waits for the loop's
// verification only until its deadline, and gets the recovery's outcome.

const secret = formatSecret(new Uint8Array(32).fill(7));

function startingDevice(
  answer: (args: Record<string, unknown>) => Promise<string>,
  accountSecret: () => string | undefined = () => secret,
) {
  const calls: { op: string; args: Record<string, unknown> }[] = [];
  const order: string[] = [];
  let status: string | null = null;
  const native = {
    encryptionCall: async (op: string, args: Record<string, unknown>) => {
      calls.push({ op, args });
      order.push(op);
      if (op === "recoveryAtStart") return answer(args);
      if (op === "recoveryWithdraw") return "null";
      throw new Error(`unexpected op ${op}`);
    },
    takeEncryptionReports: () => [],
    encryptionState: () => JSON.stringify({ status }),
  } as unknown as EncryptionNative;
  const encryption = new Encryption(native, {
    accountSecret: () => {
      order.push("accountSecret");
      return accountSecret();
    },
  });
  return { encryption, calls, order, verify: (to: string) => (status = to) };
}

it("hands the account secret to the loop before its first verification", async () => {
  const { encryption, calls, order } = startingDevice(async () =>
    JSON.stringify({ status: "awaiting-approval", restored: "active" }),
  );

  await expect(encryption.ready()).resolves.toBe("active");
  expect(order).toEqual(["accountSecret", "recoveryAtStart"]);
  expect(calls[0]).toEqual({
    op: "recoveryAtStart",
    args: { secret, automatic: true },
  });
});

it("returns the verified status when there was nothing to recover", async () => {
  const { encryption } = startingDevice(async () =>
    JSON.stringify({ status: "awaiting-approval", restored: null }),
  );

  await expect(encryption.ready()).resolves.toBe("awaiting-approval");
});

it("waits for the loop's verification alone when there is no account secret", async () => {
  const { encryption, calls, verify } = startingDevice(
    async () => {
      throw new Error("not asked");
    },
    () => undefined,
  );

  const ready = encryption.ready();
  setTimeout(() => verify("active"), 20);
  await expect(ready).resolves.toBe("active");
  expect(calls).toEqual([]);
});

it("surfaces a failure of the recovery", async () => {
  const { encryption } = startingDevice(async () => {
    throw new Error("protocol: E2EE recovery failed");
  });

  await expect(encryption.ready()).rejects.toMatchObject({
    name: "EncryptionError",
    code: "protocol",
    message: "E2EE recovery failed",
  });
});

it("withdraws the recovery when the loop has not verified by the deadline", async () => {
  const { encryption, calls } = startingDevice(() => new Promise<string>(() => undefined));

  await expect(encryption.ready({ timeoutMs: 50 })).rejects.toMatchObject({
    code: "database",
  });
  await new Promise((resolve) => setTimeout(resolve, 150));
  expect(calls.map((call) => call.op)).toEqual(["recoveryAtStart", "recoveryWithdraw"]);
});

it("waits for the recovery past the deadline once the loop has verified", async () => {
  let answer!: (text: string) => void;
  const { encryption, verify } = startingDevice(
    () => new Promise<string>((resolve) => (answer = resolve)),
  );

  const attempt = encryption.ready({ timeoutMs: 50 }).catch((error) => error);
  verify("awaiting-approval");
  const later = encryption.ready({ timeoutMs: 1_000 });
  await new Promise((resolve) => setTimeout(resolve, 120));
  answer(JSON.stringify({ status: "awaiting-approval", restored: "active" }));
  await expect(later).resolves.toBe("active");
  await attempt;
});
