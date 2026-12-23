import type { DeliveryOutcome as Backend } from "../backend/index.js";
import type { DeliveryOutcome as Expo } from "../expo/index.js";
import type { DeliveryOutcome as ReactNative } from "../react-native/index.js";
import type { Db } from "../runtime/db.js";

declare const db: Db;

// `deliver()`'s answer is the type each entry point exports.
async function outcomes(): Promise<[Backend, Expo, ReactNative]> {
  const outcome = await db.encryption.keys.deliver();
  const reasons: string[] = outcome.failures.map((failure) => failure.reason);
  void reasons;
  return [outcome, outcome, outcome];
}
void outcomes;
