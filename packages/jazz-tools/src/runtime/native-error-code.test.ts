import { NapiDb } from "jazz-napi";
import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { testApp } from "../testing/test-app.js";
import { openConfig, queryFromTable } from "./native-runtime/native-codec.js";
import {
  NATIVE_CORE_ERROR_REASONS,
  nativeCoreErrorCode,
  nativeCoreErrorReason,
  nativeErrorCode,
} from "./native-runtime/native-error-code.js";
import { NativeRuntimeAdapter } from "./native-runtime/native-runtime-adapter.js";
import { encodeSchema } from "./native-runtime/schema-codec.js";
import {
  UnsupportedStorageCodecsError,
  isUnsupportedStorageCodecsError,
} from "./unsupported-storage-codecs-error.js";
import { testAuthorBytes } from "./testing/account-fixtures.js";
import { loadNapiModule } from "./testing/napi-runtime-test-utils.js";
import { hasJazzWasmBuild, loadWasmModuleForTest } from "./testing/wasm-runtime-test-utils.js";

// A core error crossing a native binding keeps its Rust display text as the
// message and carries the stable core `ErrorCode` string as `code` (#3691).

const app = testApp({ tables: { notes: { columns: { text: "string" } } } });

function config(label: string): Uint8Array {
  return openConfig(new Uint8Array(16).fill(31), testAuthorBytes(label), 1, true);
}

/** Read a missing table and return whatever the binding threw or rejected with. */
async function missingTableReadError(read: (query: Uint8Array) => unknown): Promise<unknown> {
  try {
    let result = read(queryFromTable("missing"));
    while (result && typeof (result as { poll?: unknown }).poll === "function") {
      const polled = (result as { poll(): unknown }).poll();
      if (polled !== null) {
        result = polled;
        break;
      }
      await new Promise((resolve) => setTimeout(resolve, 0));
    }
    await result;
  } catch (error) {
    return error;
  }
  throw new Error("reading an undeclared table unexpectedly succeeded");
}

describe("native core error reasons", () => {
  it("reads a core reason name and ignores anything else", () => {
    const denied = Object.assign(new Error("WriteRejected: authorization_denied: x"), {
      code: "write_rejected",
      reason: "authorization_denied",
    });
    expect(nativeCoreErrorReason(denied)).toBe("authorization_denied");
    expect(nativeCoreErrorReason(new Error("no reason"))).toBeUndefined();
    expect(nativeCoreErrorReason({ reason: "a_reason_from_a_newer_engine" })).toBeUndefined();
    expect(nativeCoreErrorReason("authorization_denied")).toBeUndefined();
  });

  it("knows exactly the reasons the engine has", async () => {
    // A test-only export (`skip_typescript`), absent from the declarations.
    const napi = (await loadNapiModule()) as unknown as {
      __testCoreErrorReasonNames(): string[];
    };
    expect([...NATIVE_CORE_ERROR_REASONS].sort()).toEqual(napi.__testCoreErrorReasonNames().sort());
  });
});

describe("native core error codes", () => {
  it("NAPI throws a core error as an Error with its message and stable code", async () => {
    const db = NapiDb.openMemoryAsBackend(encodeSchema(app.wasmSchema), config("napi-error-code"));
    try {
      const error = await missingTableReadError((query) => db.all(query, { tier: "local-first" }));

      expect(error).toBeInstanceOf(Error);
      expect((error as Error).message).toBe("Query: unknown table missing");
      expect(nativeErrorCode(error)).toBe("query");
      expect(nativeCoreErrorCode(error)).toBe("query");
    } finally {
      await db.close();
    }
  });

  it("NAPI keeps the historical code of an error that is not a core error", () => {
    const db = NapiDb.openMemoryAsBackend(encodeSchema(app.wasmSchema), config("napi-non-core"));
    let error: unknown;
    try {
      db.rollbackTransaction("not-a-transaction-id");
    } catch (thrown) {
      error = thrown;
    }

    expect(error).toBeInstanceOf(Error);
    expect(nativeErrorCode(error)).toBe("GenericFailure");
    expect(nativeCoreErrorCode(error)).toBeUndefined();
  });

  it.skipIf(!hasJazzWasmBuild())(
    "WASM throws a core error as an Error, not a string, with its message and stable code",
    async () => {
      const wasm = await loadWasmModuleForTest();
      const db = wasm.WasmDb.openMemory(encodeSchema(app.wasmSchema), config("wasm-error-code"));
      try {
        const error = await missingTableReadError((query) =>
          db.all(query, { tier: "local-first" }, undefined, undefined, undefined),
        );

        expect(error).toBeInstanceOf(Error);
        expect((error as Error).message).toBe("Query: unknown table missing");
        expect(String(error)).toContain("Query: unknown table missing");
        expect(nativeCoreErrorCode(error)).toBe("query");
      } finally {
        db.free?.();
      }
    },
  );
});

// A store written before SQLite (the Groove engine's RocksDB directory) is
// refused at open with the stable code `unsupported_storage_codecs`; the
// SQLite engine has no codec lists, so they are empty.

/** The published alpha.54 native client root, unpacked into a fresh directory. */
function unpackPublishedAlpha54Root(): { dir: string; root: string } {
  const base64 = readFileSync(
    new URL(
      "../../../../crates/jazz/fixtures/pre-sqlite/published-alpha54-native-rocksdb.tar.gz.base64",
      import.meta.url,
    ),
    "utf8",
  ).replace(/\s+/g, "");
  const dir = mkdtempSync(join(tmpdir(), "jazz-old-store-"));
  const archive = join(dir, "root.tar.gz");
  writeFileSync(archive, Buffer.from(base64, "base64"));
  execFileSync("tar", ["-xzf", archive, "-C", dir]);
  return { dir, root: join(dir, "rocksdb-epoch-1") };
}

describe("storage-format refusal", () => {
  it("NAPI throws a Groove store as an Error with the stable code", () => {
    const { dir, root } = unpackPublishedAlpha54Root();
    try {
      let error: unknown;
      try {
        NapiDb.openPersistent(root, encodeSchema(app.wasmSchema), config("napi-old-store"));
      } catch (thrown) {
        error = thrown;
      }

      expect(error).toBeInstanceOf(Error);
      expect(nativeCoreErrorCode(error)).toBe("unsupported_storage_codecs");
      expect(isUnsupportedStorageCodecsError(error)).toBe(true);
      expect((error as Error).message).toContain("Groove engine (RocksDB)");
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("the native runtime rethrows the refusal as UnsupportedStorageCodecsError", () => {
    const { dir, root } = unpackPublishedAlpha54Root();
    try {
      let error: unknown;
      try {
        new NativeRuntimeAdapter(
          {
            openMemory: (schema, configBytes) => NapiDb.openMemory(schema, configBytes) as never,
            openPersistent: (path, schema, configBytes) =>
              NapiDb.openPersistent(path, schema, configBytes) as never,
          },
          app.wasmSchema,
          new Uint8Array(16).fill(32),
          testAuthorBytes("runtime-old-store"),
          1,
          false,
          { persistentPath: root },
        );
      } catch (thrown) {
        error = thrown;
      }

      expect(error).toBeInstanceOf(UnsupportedStorageCodecsError);
      expect(error).toMatchObject({
        name: "UnsupportedStorageCodecsError",
        code: "unsupported_storage_codecs",
        missing: [],
        unknown: [],
      });
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});

describe("a closed database", () => {
  // One code, "closed", whether a call reaches a database after its close,
  // a read it was still waiting on is ended by the close, or the TypeScript
  // runtime over it refuses first. Neither is a storage failure.
  it("reports code closed through NAPI, for pending reads and later calls", async () => {
    const db = NapiDb.openMemory(
      encodeSchema(app.wasmSchema),
      openConfig(new Uint8Array(16).fill(33), testAuthorBytes("closed-code")),
    );
    const silent = db.connectUpstream();
    db.tick();
    silent.recvWireFrames(); // A server that never answers: the read stays pending.
    const pending = db.all(queryFromTable("notes"), { tier: "remote" });
    if (pending instanceof Uint8Array) throw new Error("a remote read answered without a server");
    expect(pending.poll()).toBeNull();

    await db.close();

    let ended: unknown;
    try {
      pending.poll();
    } catch (error) {
      ended = error;
    }
    expect(nativeCoreErrorCode(ended)).toBe("closed");
    expect(String(ended)).toContain("database is closed");

    let refused: unknown;
    try {
      db.all(queryFromTable("notes"), { tier: "local" });
    } catch (error) {
      refused = error;
    }
    expect(nativeCoreErrorCode(refused)).toBe("closed");
  });

  it("reports code closed from the native runtime adapter after its close", async () => {
    const runtime = new NativeRuntimeAdapter(
      {
        openMemory: (schema, configBytes) => NapiDb.openMemory(schema, configBytes) as never,
        openPersistent: (path, schema, configBytes) =>
          NapiDb.openPersistent(path, schema, configBytes) as never,
      },
      app.wasmSchema,
      new Uint8Array(16).fill(34),
      testAuthorBytes("closed-adapter"),
      1,
      false,
    );
    await runtime.close();

    const snapshot = await runtime.captureSnapshot().then(
      () => undefined,
      (error: unknown) => error,
    );
    expect(nativeCoreErrorCode(snapshot)).toBe("closed");
    expect(String(snapshot)).toContain("native runtime is closed");

    let refused: unknown;
    try {
      runtime.commitTransaction("open-tx" as never);
    } catch (error) {
      refused = error;
    }
    expect(nativeCoreErrorCode(refused)).toBe("closed");
  });
});
