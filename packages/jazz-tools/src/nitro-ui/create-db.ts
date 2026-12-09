import { Db } from "../runtime/db.js";
import { createAccountDbWithRuntimeSource } from "../accounts/context.js";
import { NativeRuntimeSource } from "../native-host/runtime-source.js";
import type { DbConfig } from "../react-native/create-db.js";
import { importNativeRelay } from "./native-relay.js";

export { Db };
export type { DbConfig };

export async function createDb(config: DbConfig): Promise<Db> {
  return createAccountDbWithRuntimeSource(config, new NativeRuntimeSource(importNativeRelay));
}
