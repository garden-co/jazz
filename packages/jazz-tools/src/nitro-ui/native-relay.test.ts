import { beforeEach, expect, it, vi } from "vitest";
import { NativeRelayVersionMismatchError } from "../react-native/errors.js";
import { importNativeRelay } from "./native-relay.js";

const native = vi.hoisted(() => ({ install: (): unknown => undefined }));
vi.mock("jazz-nitro-ui", () => ({ installNativeForegroundRuntime: () => native.install() }));

beforeEach(() => {
  native.install = () => undefined;
});

it("installs the relay through jazz-nitro-ui", async () => {
  const factory = { open: () => {} };
  native.install = () => factory;
  const relay = await importNativeRelay();
  expect(relay.installNativeForegroundRuntime()).toBe(factory);
});

it("reports a native build from another Jazz version as a version mismatch", async () => {
  const abiMismatch = Object.assign(new Error("Jazz native relay ABI mismatch"), {
    code: "native-relay-abi-mismatch",
    nativeAbi: 2,
    javascriptAbi: { minimum: 3, maximum: 3 },
  });
  native.install = () => {
    throw abiMismatch;
  };
  const relay = await importNativeRelay();
  expect(() => relay.installNativeForegroundRuntime()).toThrow(NativeRelayVersionMismatchError);
});
