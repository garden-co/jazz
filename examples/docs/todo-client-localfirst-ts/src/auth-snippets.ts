import { createJazzClient } from "jazz-tools/client";

// #region auth-localfirst-ts
export async function createDeviceAccountSession() {
  return createJazzClient({
    serverUrl: "/jazz",
    // Start as a device account: a guest, with no sign-in.
    initial: "device",
    // Local data, so the guest works offline from its first visit.
    client: () => import("jazz-tools/local-first"),
  });
}
// #endregion auth-localfirst-ts
