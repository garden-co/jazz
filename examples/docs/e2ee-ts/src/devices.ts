import type { Db } from "jazz-tools";

// #region e2ee-approve-device-ts
// On the new device: told when it is challenged, then answers and shows the code.
export function answerChallenges(db: Db, show: (code: string) => void) {
  return db.encryption.onChallenge(async () => {
    const code = await db.encryption.devices.answer();
    show(code);
  });
}

// On a trusted device, for a waiting device the user picked from `devices.list()`.
export async function approveWaitingDevice(
  db: Db,
  deviceId: string,
  confirmMatchingCodes: (code: string, signal: AbortSignal) => Promise<boolean>,
  signal: AbortSignal,
) {
  signal.throwIfAborted();
  const session = await db.encryption.devices.challenge(deviceId); // only once
  signal.throwIfAborted();
  let code = await session.code();
  while (code === null) {
    await new Promise((resolve) => setTimeout(resolve, 1500));
    signal.throwIfAborted();
    code = await session.code();
  }
  signal.throwIfAborted();
  const confirmed = await confirmMatchingCodes(code, signal);
  signal.throwIfAborted();
  if (confirmed) await session.approve(code);
}
// #endregion e2ee-approve-device-ts

// #region e2ee-recovery-enable-ts
export async function enableRecovery(
  db: Db,
  accountName: string,
  showToKeep: (phrase: string) => void,
) {
  const result = await db.encryption.recovery.enable({ appName: "My app", accountName });
  if (result.method === "phrase") showToKeep(result.phrase);
}
// #endregion e2ee-recovery-enable-ts

// #region e2ee-recovery-restore-ts
export async function restoreAccount(db: Db, phrase?: string) {
  if (phrase) await db.encryption.recovery.restore(phrase);
  else await db.encryption.recovery.restoreFromPasskey({ appName: "My app" });
}
// #endregion e2ee-recovery-restore-ts

// #region e2ee-recovery-phrase-ts
export async function registerRecoveryPhrase(
  db: Db,
  showUntilSaved: (phrase: string) => Promise<void>,
) {
  const phrase = db.encryption.recovery.create(); // registers nothing
  await showUntilSaved(phrase); // rejects if the user closes it without saving
  await db.encryption.recovery.register(phrase); // on an approved device
}

// After losing every device, on a new one:
export async function restoreFromPhrase(db: Db, phrase: string) {
  await db.encryption.recovery.restore(phrase);
}
// #endregion e2ee-recovery-phrase-ts
