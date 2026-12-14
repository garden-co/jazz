import { RecoveryPhrase } from "jazz-tools/passphrase";
import type { JazzClient, JazzSession } from "jazz-tools/react";

// #region auth-localfirst-react-backup
// `session`: useJazzSession(), or the session from createJazzClient.
export function getRecoveryPhrase(session: Pick<JazzSession<JazzClient>, "exportDeviceKey">) {
  return RecoveryPhrase.fromSecret(session.exportDeviceKey());
}
// #endregion auth-localfirst-react-backup

// #region auth-localfirst-react-restore
export function restoreRecoveryPhrase(
  session: Pick<JazzSession<JazzClient>, "restoreDeviceAccount">,
  userInput: string,
): Promise<void> {
  return session.restoreDeviceAccount(RecoveryPhrase.toSecret(userInput));
}
// #endregion auth-localfirst-react-restore
