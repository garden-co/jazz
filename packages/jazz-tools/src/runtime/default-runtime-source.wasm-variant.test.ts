// The tab's runtime source loads the build the schema calls for: the plain
// one for an app that declares no encryption, the full one otherwise.
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { app as encryptedApp } from "../../tests/fixtures/encrypted/jazz.generated.js";
import { app as plainApp } from "../../tests/typed-app/apps/thin/jazz.generated.js";
import type { DbConfig } from "./db.js";

const { loadWasmModule } = vi.hoisted(() => ({ loadWasmModule: vi.fn() }));
vi.mock("./wasm-loader.js", () => ({ loadWasmModule }));

beforeEach(() => {
  loadWasmModule.mockReset().mockResolvedValue({});
  // A browser page whose bundler resolves the glue's own binary URL.
  vi.stubGlobal("process", { ...process, versions: {} });
});

afterEach(() => vi.unstubAllGlobals());

async function loadedGlue(config: Partial<DbConfig>) {
  const { DefaultRuntimeSource } = await import("./default-runtime-source.js");
  await new DefaultRuntimeSource()
    .load({ appId: "variant-app", accountId: "alice", ...config } as DbConfig)
    .catch(() => {
      // The stub module has no encryption runtime; only the load matters here.
    });
  expect(loadWasmModule).toHaveBeenCalledTimes(1);
  return loadWasmModule.mock.calls[0]![1];
}

describe("DefaultRuntimeSource picks the WASM build", () => {
  it("loads the plain build for an app that declares no encryption", async () => {
    const { plainWasmGlue } = await import("./wasm-glue-plain.js");
    expect(await loadedGlue({ encryption: { app: plainApp } as DbConfig["encryption"] })).toBe(
      plainWasmGlue,
    );
  });

  it("loads the full build for an app that declares encryption", async () => {
    expect(
      await loadedGlue({ encryption: { app: encryptedApp } as DbConfig["encryption"] }),
    ).toBeUndefined();
  });

  it("loads the full build for an app that names its own binary", async () => {
    expect(
      await loadedGlue({
        encryption: { app: plainApp } as DbConfig["encryption"],
        runtimeSources: { baseUrl: "/assets/" },
      }),
    ).toBeUndefined();
  });
});
