import assert from "node:assert/strict";
import { beforeEach, describe, it } from "node:test";
import { NATIVE_RELAY_ABI_V1 } from "jazz-rn/native-relay-abi";
import { createEntry } from "../src/entry.ts";

const FACTORY_GLOBAL = "__jazzNativeForegroundRuntimeV1";

const native = {
  relayAvailable: true,
  platformAvailable: true,
  abiVersion: 0,
  installs: [] as unknown[],
};

class FakeRelay {
  constructor() {
    if (!native.relayAvailable) throw new Error("HybridObject JazzRelay is not registered");
  }
  get abiVersion() {
    return native.abiVersion;
  }
  install(platform: unknown) {
    native.installs.push(platform);
    Object.defineProperty(globalThis, FACTORY_GLOBAL, {
      configurable: true,
      value: { abiVersion: native.abiVersion, openAttached: () => {} },
    });
  }
}

class FakePlatform {
  constructor() {
    if (!native.platformAvailable) throw new Error("HybridObject JazzPlatform is not registered");
  }
}

const load = () => createEntry(FakeRelay, FakePlatform);

describe("installNativeForegroundRuntime", () => {
  beforeEach(() => {
    native.relayAvailable = true;
    native.platformAvailable = true;
    native.abiVersion = NATIVE_RELAY_ABI_V1;
    native.installs = [];
    delete (globalThis as Record<string, unknown>)[FACTORY_GLOBAL];
  });

  it("installs the factory once per runtime, passing the platform object", () => {
    const relay = load();
    const first = relay.installNativeForegroundRuntime();
    const second = relay.installNativeForegroundRuntime();
    assert.equal(first.abiVersion, NATIVE_RELAY_ABI_V1);
    assert.equal(second.abiVersion, NATIVE_RELAY_ABI_V1);
    assert.equal(native.installs.length, 1);
    assert.equal(native.installs[0], relay.jazzPlatform());
  });

  it("names the fix when the module is not in the native build", () => {
    native.relayAvailable = false;
    assert.throws(
      () => load().installNativeForegroundRuntime(),
      /add jazz-nitro-ui to the app's dependencies/,
    );
    assert.equal(native.installs.length, 0);
  });

  it("names the fix when the platform services are missing", () => {
    native.platformAvailable = false;
    assert.throws(() => load().jazzPlatform(), /run `nitro-ui prepare`/);
  });

  it("refuses a relay of another ABI before installing anything", () => {
    native.abiVersion = NATIVE_RELAY_ABI_V1 + 1;
    assert.throws(
      () => load().installNativeForegroundRuntime(),
      new RegExp(`Jazz native relay ABI ${NATIVE_RELAY_ABI_V1 + 1} is incompatible`),
    );
    assert.equal(native.installs.length, 0);
  });

  it("refuses the sentinel ABI 0 of a build without the relay artifact", () => {
    native.abiVersion = 0;
    assert.throws(() => load().installNativeForegroundRuntime(), /Jazz native relay ABI 0/);
    assert.equal(native.installs.length, 0);
  });
});
