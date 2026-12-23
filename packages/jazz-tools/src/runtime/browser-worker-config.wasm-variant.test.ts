// A page's broker worker loads the same WASM build as the page, and a worker
// realm hosts one build for life: the build is part of the realm's name.
import { afterEach, describe, expect, it, vi } from "vitest";
import { app as encryptedApp } from "../../tests/fixtures/encrypted/jazz.generated.js";
import { app as plainApp } from "../../tests/typed-app/apps/thin/jazz.generated.js";
import type { DbConfig } from "./db.js";

// The URLs Metro names for each build's binary; null for bundlers that leave
// them to wasm-bindgen.
const bundler = vi.hoisted(() => ({ metro: false }));
vi.mock("./browser-worker-assets.js", async (importOriginal) => ({
  ...(await importOriginal<typeof import("./browser-worker-assets.js")>()),
  bundledWasmUrl: (variant: "full" | "plain" = "full") =>
    bundler.metro
      ? `http://expo.test/assets/${variant === "plain" ? "jazz_wasm_plain_bg" : "jazz_wasm_bg"}.1a2b.wasm`
      : null,
}));

import {
  createBrowserWorkerAssetScope,
  createBrowserWorkerFingerprint,
  resolveBrowserWorkerRuntimeSources,
  resolveBrowserWorkerUrl,
} from "./browser-worker-config.js";
import { createBrowserSharedWorkerBaseName } from "./native-runtime/browser-shared-worker-connection.js";
import { workerRuntimeSourcesFor } from "./wasm-variant.js";

const bundledPage = { node: false, locatesOwnWasm: false };
const plain = { wasmVariant: "plain" as const };

afterEach(() => {
  bundler.metro = false;
});

describe("the WASM build in the worker realm", () => {
  it("hands the worker the plain build for a plain app, and the full one otherwise", () => {
    expect(workerRuntimeSourcesFor({ encryption: { app: plainApp } }, bundledPage)).toEqual(plain);
    expect(
      workerRuntimeSourcesFor({ encryption: { app: encryptedApp } }, bundledPage),
    ).toBeUndefined();
    // An app's own binary is the full build's; the worker keeps the app's sources.
    const named = { baseUrl: "/assets/", wasmVersion: "v1" };
    expect(
      workerRuntimeSourcesFor(
        { encryption: { app: plainApp }, runtimeSources: named },
        bundledPage,
      ),
    ).toBe(named);
  });

  it("names realms of the two builds differently, and full-build realms as before", () => {
    const full = createBrowserWorkerAssetScope(undefined);
    expect(JSON.parse(full)).not.toHaveProperty("wasmVariant");
    expect(JSON.parse(createBrowserWorkerAssetScope(plain))).toMatchObject({
      wasmVariant: "plain",
    });
    expect(createBrowserSharedWorkerBaseName(plain, "app-db")).not.toBe(
      createBrowserSharedWorkerBaseName(undefined, "app-db"),
    );
  });

  it("puts the build in the worker fingerprint", () => {
    const config = { appId: "variant-app" } as DbConfig;
    expect(
      createBrowserWorkerFingerprint({ ...config, runtimeSources: plain }, "app-db", "schema"),
    ).not.toBe(createBrowserWorkerFingerprint(config, "app-db", "schema"));
  });

  it("hands a Metro worker the URL of its own build's binary", () => {
    bundler.metro = true;
    expect(resolveBrowserWorkerRuntimeSources(plain)).toEqual({
      wasmVariant: "plain",
      wasmUrl: "http://expo.test/assets/jazz_wasm_plain_bg.1a2b.wasm",
    });
    expect(resolveBrowserWorkerRuntimeSources(undefined)).toEqual({
      wasmUrl: "http://expo.test/assets/jazz_wasm_bg.1a2b.wasm",
    });
    // The bundler's URL needs no wasmVersion, for either build.
    expect(() =>
      resolveBrowserWorkerRuntimeSources({
        ...plain,
        wasmUrl: "http://expo.test/assets/jazz_wasm_plain_bg.1a2b.wasm",
      }),
    ).not.toThrow();
  });

  it("starts the one worker, which carries both builds' glue, for either build", () => {
    expect(resolveBrowserWorkerUrl(plain)).toBe(resolveBrowserWorkerUrl(undefined));
    expect(resolveBrowserWorkerUrl(plain)).toMatch(/\/worker\/jazz-broker-worker\.js$/);
  });
});
