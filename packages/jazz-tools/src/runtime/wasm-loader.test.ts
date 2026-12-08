import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const { initialize, initializePlain, assertCompatible, setJsonSchemaValidator } = vi.hoisted(
  () => ({
    initialize: vi.fn(),
    initializePlain: vi.fn(),
    assertCompatible: vi.fn(),
    setJsonSchemaValidator: vi.fn(),
  }),
);

vi.mock("jazz-wasm", () => ({ default: initialize, setJsonSchemaValidator }));
vi.mock("jazz-wasm/plain", () => ({ default: initializePlain, setJsonSchemaValidator }));
vi.mock("./native-artifact-compatibility.js", () => ({
  assertNativeArtifactCompatibility: assertCompatible,
}));

const wasmBinary = new Uint8Array([0, 0x61, 0x73, 0x6d, 1, 0, 0, 0]);
const runtime = { baseUrl: "/assets/jazz/", wasmVersion: "test-build" };
let loadWasmModule: typeof import("./wasm-loader.js").loadWasmModule;
let fetchWasm: ReturnType<typeof vi.fn<typeof fetch>>;

beforeEach(async () => {
  vi.resetModules();
  initialize.mockReset().mockResolvedValue(undefined);
  initializePlain.mockReset().mockResolvedValue(undefined);
  assertCompatible.mockReset();
  setJsonSchemaValidator.mockReset();
  ({ loadWasmModule } = await import("./wasm-loader.js"));
  vi.stubGlobal("process", { ...process, versions: {} });
  vi.stubGlobal("location", { href: "https://example.com/app/" });
  fetchWasm = vi.fn<typeof fetch>().mockImplementation(async () => new Response(wasmBinary));
  vi.stubGlobal("fetch", fetchWasm);
});

afterEach(() => {
  vi.unstubAllGlobals();
  vi.unstubAllEnvs();
});

describe("browser WASM URL initialization", () => {
  it("shares one fetch and initialization across concurrent and later callers", async () => {
    const [first, second] = await Promise.all([loadWasmModule(runtime), loadWasmModule(runtime)]);
    const third = await loadWasmModule(runtime);

    expect(first).toBe(second);
    expect(third).toBe(first);
    expect(fetchWasm).toHaveBeenCalledTimes(1);
    expect(initialize).toHaveBeenCalledTimes(1);
    expect(initialize).toHaveBeenCalledWith({ module_or_path: wasmBinary });
    expect(assertCompatible).toHaveBeenCalledTimes(3);
    // The browser build has no Rust JSON Schema validator; the loader supplies one.
    expect(setJsonSchemaValidator).toHaveBeenCalledWith(expect.any(Function));
  });

  it("deduplicates equivalent resolved URLs", async () => {
    await loadWasmModule(runtime);
    await loadWasmModule({
      wasmUrl: "https://example.com/assets/jazz/jazz_wasm_bg.wasm",
      wasmVersion: runtime.wasmVersion,
    });
    expect(fetchWasm).toHaveBeenCalledTimes(1);
  });

  it("still loads changed URLs and versions", async () => {
    await loadWasmModule(runtime);
    await loadWasmModule({ ...runtime, wasmVersion: "next-build" });
    await loadWasmModule({ ...runtime, baseUrl: "/other-assets/" });
    expect(fetchWasm).toHaveBeenCalledTimes(3);
    expect(initialize).toHaveBeenCalledTimes(3);
  });

  it.each(["network", "http", "html", "initialization"])(
    "retries after a %s failure, including an already queued caller",
    async (failure) => {
      if (failure === "network") fetchWasm.mockRejectedValueOnce(new Error("Network unavailable"));
      if (failure === "http") fetchWasm.mockResolvedValueOnce(new Response(null, { status: 503 }));
      if (failure === "html") fetchWasm.mockResolvedValueOnce(new Response("<!doctype html>"));
      if (failure === "initialization") initialize.mockRejectedValueOnce(new Error("Init failed"));

      const first = loadWasmModule(runtime);
      const retry = loadWasmModule(runtime);
      await expect(first).rejects.toThrow();
      await expect(retry).resolves.toBeDefined();
      await loadWasmModule(runtime);
      expect(fetchWasm).toHaveBeenCalledTimes(2);
      expect(initialize).toHaveBeenCalledTimes(failure === "initialization" ? 2 : 1);
    },
  );

  it("downloads again once, within the same load, when the browser fails the download", async () => {
    // Chromium's error when it fails one of a page's and its worker's
    // concurrent downloads of a binary too large for its HTTP cache entry.
    fetchWasm.mockRejectedValueOnce(new TypeError("Failed to fetch"));

    await expect(loadWasmModule(runtime)).resolves.toBeDefined();
    expect(fetchWasm).toHaveBeenCalledTimes(2);
    expect(initialize).toHaveBeenCalledTimes(1);
  });

  it("fails the load when the second download fails too", async () => {
    fetchWasm
      .mockRejectedValueOnce(new TypeError("Failed to fetch"))
      .mockRejectedValueOnce(new TypeError("Failed to fetch again"));

    await expect(loadWasmModule(runtime)).rejects.toThrow("Failed to fetch again");
    expect(fetchWasm).toHaveBeenCalledTimes(2);
    expect(initialize).not.toHaveBeenCalled();
  });

  it("still validates artifact compatibility on a cache hit", async () => {
    await loadWasmModule(runtime);
    assertCompatible.mockImplementationOnce(() => {
      throw new Error("Incompatible artifact");
    });
    await expect(loadWasmModule(runtime)).rejects.toThrow("Incompatible artifact");
    expect(fetchWasm).toHaveBeenCalledTimes(1);
  });
});

describe("browser WASM streaming compilation", () => {
  afterEach(() => vi.restoreAllMocks());
  const wasmResponse = (body: BodyInit, contentType: string) =>
    new Response(body, { headers: { "content-type": contentType } });

  it.each(["application/wasm"])(
    "compiles a %s response while it downloads",
    async (contentType) => {
      const compileStreaming = vi.spyOn(WebAssembly, "compileStreaming");
      fetchWasm.mockResolvedValueOnce(wasmResponse(wasmBinary, contentType));

      await loadWasmModule(runtime);

      expect(compileStreaming).toHaveBeenCalledTimes(1);
      const [{ module_or_path }] = initialize.mock.calls[0]!;
      expect(module_or_path).toBeInstanceOf(WebAssembly.Module);
    },
  );

  it.each(["application/octet-stream", "application/wasm; charset=binary", "Application/WASM", ""])(
    "buffers and validates a response served as %j",
    async (contentType) => {
      const compileStreaming = vi.spyOn(WebAssembly, "compileStreaming");
      fetchWasm.mockResolvedValueOnce(wasmResponse(wasmBinary, contentType));

      await loadWasmModule(runtime);

      expect(compileStreaming).not.toHaveBeenCalled();
      expect(initialize).toHaveBeenCalledWith({ module_or_path: wasmBinary });
    },
  );

  it("downloads again once when the body is aborted while it compiles", async () => {
    const compileStreaming = vi
      .spyOn(WebAssembly, "compileStreaming")
      .mockRejectedValueOnce(
        new TypeError(
          "WebAssembly compilation aborted: Network error: Response body loading was aborted",
        ),
      );
    fetchWasm.mockImplementation(async () => wasmResponse(wasmBinary, "application/wasm"));

    await loadWasmModule(runtime);

    expect(fetchWasm).toHaveBeenCalledTimes(2);
    expect(compileStreaming).toHaveBeenCalledTimes(2);
    const [{ module_or_path }] = initialize.mock.calls[0]!;
    expect(module_or_path).toBeInstanceOf(WebAssembly.Module);
  });

  it("buffers when the runtime has no compileStreaming", async () => {
    vi.stubGlobal("WebAssembly", { ...WebAssembly, compileStreaming: undefined });
    fetchWasm.mockResolvedValueOnce(wasmResponse(wasmBinary, "application/wasm"));

    await loadWasmModule(runtime);

    expect(initialize).toHaveBeenCalledWith({ module_or_path: wasmBinary });
  });

  it("reports a non-WASM body labelled application/wasm and retries", async () => {
    fetchWasm.mockResolvedValueOnce(wasmResponse("<!doctype html>", "application/wasm"));

    await expect(loadWasmModule(runtime)).rejects.toThrow(
      /not a WebAssembly binary .*application\/wasm/,
    );
    expect(initialize).not.toHaveBeenCalled();
    await expect(loadWasmModule(runtime)).resolves.toBeDefined();
    expect(fetchWasm).toHaveBeenCalledTimes(2);
  });
});

describe("a binary the bundler resolves for wasm-bindgen", () => {
  const aborted = () =>
    new TypeError(
      "WebAssembly compilation aborted: Network error: Response body loading was aborted",
    );

  it.each(["full", "plain"] as const)(
    "initializes the %s build again once when the browser fails its download",
    async (variant) => {
      const init = variant === "plain" ? initializePlain : initialize;
      init.mockRejectedValueOnce(aborted());

      await expect(loadWasmModule(undefined, variant)).resolves.toBeDefined();
      expect(init).toHaveBeenCalledTimes(2);
      expect(init).toHaveBeenLastCalledWith();
    },
  );

  it("fails the load when the second download fails too", async () => {
    initializePlain.mockRejectedValueOnce(aborted()).mockRejectedValueOnce(aborted());

    await expect(loadWasmModule(undefined, "plain")).rejects.toThrow(
      "Response body loading was aborted",
    );
    expect(initializePlain).toHaveBeenCalledTimes(2);
  });

  it("does not retry an error that is not a network error", async () => {
    initializePlain.mockRejectedValueOnce(new WebAssembly.CompileError("bad binary"));

    await expect(loadWasmModule(undefined, "plain")).rejects.toThrow("bad binary");
    expect(initializePlain).toHaveBeenCalledTimes(1);
  });
});

describe("the plain build", () => {
  it("loads only the plain glue, through the bundler's own URL, and checks its own fingerprint", async () => {
    const plain = await loadWasmModule(undefined, "plain");
    expect(initializePlain).toHaveBeenCalledTimes(1);
    expect(initializePlain).toHaveBeenCalledWith();
    expect(initialize).not.toHaveBeenCalled();
    expect(fetchWasm).not.toHaveBeenCalled();
    expect(assertCompatible).toHaveBeenCalledWith(plain, "plain WASM", expect.any(Array));
    // The full build in the same realm is its own module, checked as the full build.
    const full = await loadWasmModule(undefined);
    expect(full).not.toBe(plain);
    expect(initialize).toHaveBeenCalledTimes(1);
    expect(assertCompatible).toHaveBeenLastCalledWith(full, "WASM", expect.any(Array));
  });

  it("loads the build a broker worker's sources name", async () => {
    await loadWasmModule({ wasmVariant: "plain" });
    expect(initializePlain).toHaveBeenCalledTimes(1);
    expect(initialize).not.toHaveBeenCalled();
    expect(assertCompatible).toHaveBeenLastCalledWith(
      expect.anything(),
      "plain WASM",
      expect.any(Array),
    );
  });

  it("refuses a binary the app names, which is the full build's", async () => {
    for (const named of [
      runtime,
      { wasmSource: wasmBinary },
      { wasmModule: {} as WebAssembly.Module },
    ])
      await expect(loadWasmModule(named, "plain")).rejects.toThrow(
        /plain WASM build cannot load a binary the app names/,
      );
    expect(initializePlain).not.toHaveBeenCalled();
    expect(fetchWasm).not.toHaveBeenCalled();
  });

  it("refuses a host that ships only the full build's binary", async () => {
    vi.stubGlobal("location", { href: "file:///srv/app/index.html" });
    await expect(loadWasmModule(undefined, "plain")).rejects.toThrow(
      /plain WASM build cannot load file:\/\/\/jazz_wasm_bg.wasm/,
    );
    expect(initializePlain).not.toHaveBeenCalled();
  });
});

describe("the plain build under a bundler that names its binary (Metro)", () => {
  it("loads the plain binary's URL in a page, and the one the page hands its worker", async () => {
    vi.resetModules();
    vi.doMock("./browser-worker-assets.js", () => ({
      browserRuntimeModuleUrl: () => "https://example.com/app/",
      bundledWasmUrl: (variant: string) =>
        `https://example.com/assets/${variant === "plain" ? "jazz_wasm_plain_bg" : "jazz_wasm_bg"}.abc.wasm`,
    }));
    try {
      const { loadWasmModule } = await import("./wasm-loader.js");
      await loadWasmModule(undefined, "plain");
      expect(fetchWasm).toHaveBeenLastCalledWith(
        "https://example.com/assets/jazz_wasm_plain_bg.abc.wasm",
      );
      expect(initializePlain).toHaveBeenCalledTimes(1);
      // A worker chunk gets the URL from its page as `wasmUrl`.
      await loadWasmModule(
        { wasmUrl: "https://example.com/assets/jazz_wasm_plain_bg.def.wasm", wasmVariant: "plain" },
        "plain",
      );
      expect(fetchWasm).toHaveBeenLastCalledWith(
        "https://example.com/assets/jazz_wasm_plain_bg.def.wasm",
      );
      expect(initialize).not.toHaveBeenCalled();
    } finally {
      vi.doUnmock("./browser-worker-assets.js");
    }
  });
});

describe("a browser whose bundler shims `process`", () => {
  it.each(["full", "plain"] as const)(
    "loads the %s browser glue when the shim has a Node version and nothing else",
    async (variant) => {
      vi.stubGlobal("process", { versions: { node: "24.0.0" } });

      await expect(loadWasmModule(undefined, variant)).resolves.toBeDefined();

      const glue = variant === "plain" ? initializePlain : initialize;
      expect(glue).toHaveBeenCalledTimes(1);
      expect(glue).toHaveBeenCalledWith();
    },
  );
});

describe("a sealed correctness run in Node", () => {
  const realProcess = process;
  beforeEach(() => {
    vi.stubGlobal("process", realProcess);
    vi.stubEnv("JAZZ_CORRECTNESS_ARTIFACT_RUN", "1");
    vi.stubEnv("JAZZ_CORRECTNESS_WASM_PACKAGE", undefined);
    vi.stubEnv("JAZZ_CORRECTNESS_WASM_PLAIN_PACKAGE", undefined);
  });

  it("rejects a load with no admitted package, for either build, before any initialization", async () => {
    await expect(loadWasmModule(undefined, "plain")).rejects.toThrow(
      "sealed correctness consumer is missing its admitted plain WASM package",
    );
    await expect(loadWasmModule(undefined, "full")).rejects.toThrow(
      "sealed correctness consumer is missing its admitted WASM package",
    );
    expect(initializePlain).not.toHaveBeenCalled();
    expect(initialize).not.toHaveBeenCalled();
    expect(fetchWasm).not.toHaveBeenCalled();
  });

  it("rejects an admitted package without its binary", async () => {
    const empty = mkdtempSync(join(tmpdir(), "jazz-sealed-wasm-"));
    try {
      vi.stubEnv("JAZZ_CORRECTNESS_WASM_PLAIN_PACKAGE", empty);
      await expect(loadWasmModule(undefined, "plain")).rejects.toThrow(
        `sealed correctness consumer cannot read jazz_wasm_plain_bg.wasm from its admitted plain WASM package (${empty})`,
      );
      expect(initializePlain).not.toHaveBeenCalled();
    } finally {
      rmSync(empty, { recursive: true, force: true });
    }
  });
});
