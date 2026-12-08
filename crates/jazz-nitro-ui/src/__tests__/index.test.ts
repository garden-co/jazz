import { beforeEach, describe, expect, it, vi } from "vitest";
import { NATIVE_RELAY_ABI_V1 } from "jazz-rn/native-relay-abi";

const FACTORY_GLOBAL = "__jazzNativeForegroundRuntimeV1";

const native = vi.hoisted(() => ({
  relayAvailable: true,
  platformAvailable: true,
  abiVersion: 0,
  install: vi.fn(),
}));

vi.mock("../JazzRelay.nitro", () => ({
  JazzRelay: class {
    constructor() {
      if (!native.relayAvailable) throw new Error("HybridObject JazzRelay is not registered");
    }
    get abiVersion() {
      return native.abiVersion;
    }
    install(platform: unknown) {
      native.install(platform);
    }
  },
}));

vi.mock("../JazzPlatform.nitro", () => ({
  JazzPlatform: class {
    constructor() {
      if (!native.platformAvailable) throw new Error("HybridObject JazzPlatform is not registered");
    }
  },
}));

function installFactoryGlobal(abiVersion: number) {
  Object.defineProperty(globalThis, FACTORY_GLOBAL, {
    configurable: true,
    value: { abiVersion, openAttached: vi.fn() },
  });
}

async function load() {
  vi.resetModules();
  return import("../index");
}

describe("installNativeForegroundRuntime", () => {
  beforeEach(() => {
    native.relayAvailable = true;
    native.platformAvailable = true;
    native.abiVersion = NATIVE_RELAY_ABI_V1;
    native.install.mockReset();
    native.install.mockImplementation(() => installFactoryGlobal(native.abiVersion));
    delete (globalThis as Record<string, unknown>)[FACTORY_GLOBAL];
  });

  it("installs the factory once per runtime, passing the platform object", async () => {
    const relay = await load();
    const first = relay.installNativeForegroundRuntime();
    const second = relay.installNativeForegroundRuntime();
    expect(first.abiVersion).toBe(NATIVE_RELAY_ABI_V1);
    expect(second.abiVersion).toBe(NATIVE_RELAY_ABI_V1);
    expect(native.install).toHaveBeenCalledTimes(1);
    expect(native.install.mock.calls[0]![0]).toBe(relay.jazzPlatform());
  });

  it("names the fix when the module is not in the native build", async () => {
    native.relayAvailable = false;
    const relay = await load();
    expect(() => relay.installNativeForegroundRuntime()).toThrow(
      "add jazz-nitro-ui to the app's dependencies",
    );
    expect(native.install).not.toHaveBeenCalled();
  });

  it("refuses a relay of another ABI before installing anything", async () => {
    native.abiVersion = NATIVE_RELAY_ABI_V1 + 1;
    const relay = await load();
    expect(() => relay.installNativeForegroundRuntime()).toThrow(
      `Jazz native relay ABI ${NATIVE_RELAY_ABI_V1 + 1} is incompatible`,
    );
    expect(native.install).not.toHaveBeenCalled();
  });

  it("refuses the sentinel ABI 0 of a build without the relay artifact", async () => {
    native.abiVersion = 0;
    const relay = await load();
    expect(() => relay.installNativeForegroundRuntime()).toThrow("Jazz native relay ABI 0");
    expect(native.install).not.toHaveBeenCalled();
  });

  it("re-exports the host-neutral codecs", async () => {
    const relay = await load();
    expect(typeof relay.encodeNativeForegroundCommand).toBe("function");
    expect(typeof relay.decodeNativeForegroundResponse).toBe("function");
  });
});
