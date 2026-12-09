// The app's backend's /jazz URL as the device reaches it (start it with
// `pnpm backend`), e.g. "http://10.0.2.2:1625/jazz" from the Android emulator
// or "http://localhost:1625/jazz" from the iOS simulator. With null the app
// stays local-first on this device and syncs nowhere.
export const serverUrl: string | null = null;
