import { readFileSync } from "node:fs";
import * as ts from "typescript/ast";
import { API } from "typescript/sync";
import { afterAll, afterEach, describe, expect, it, vi } from "vitest";
import { METRO_WORKER_API_ERROR } from "./metro-setup-error.js";
import * as standard from "./browser-worker-assets.js";
import * as metro from "./browser-worker-assets.metro.js";
import * as native from "./browser-worker-assets.native.js";

const api = new API();
afterAll(() => api.close());

describe("browser worker asset modules", () => {
  it("export the same names for every bundler", () => {
    // Bundlers swap these modules by path, so importers see whichever one
    // their bundler chose under the same names.
    const names = Object.keys(standard).sort();
    expect(Object.keys(metro).sort()).toEqual(names);
    expect(Object.keys(native).sort()).toEqual(names);
  });

  it("leave the worker and the binary to bundlers that follow URL literals", () => {
    expect(standard.bundledWasmUrl()).toBeNull();
    expect(standard.bundledBrowserWorkerType()).toBeNull();
    expect(metro.bundledBrowserWorkerType()).toBe("classic");
  });

  // G62-B2: Expo resolves `require.unstable_resolveWorker("…")` at build
  // time (@expo/metro-config's collect-dependencies rewrites exactly that
  // call, its argument a string literal), so the property never exists at
  // runtime. Any other read of it (a `typeof` guard) survives the rewrite and
  // sees nothing, so Expo web always failed with METRO_WORKER_API_ERROR.
  it("names Expo's worker only in the call Expo rewrites", () => {
    const source = readFileSync(
      new URL("./browser-worker-assets.metro.ts", import.meta.url),
      "utf8",
    );
    using parsed = api.createSourceFile("metro.ts", source);
    const file = parsed.sourceFile;
    const reads: string[] = [];
    const visit = (node: ts.Node) => {
      if (
        ts.isPropertyAccessExpression(node) &&
        node.name.text === "unstable_resolveWorker" &&
        ts.isIdentifier(node.expression) &&
        node.expression.text === "require"
      ) {
        const call = node.parent;
        const rewritten =
          ts.isCallExpression(call) &&
          call.expression === node &&
          call.arguments.length === 1 &&
          ts.isStringLiteral(call.arguments[0]!);
        if (!rewritten) reads.push(node.parent.getText(file));
      }
      node.forEachChild(visit);
    };
    visit(file);
    expect(reads).toEqual([]);
  });

  // Metro ships an asset only for a literal `require`, so each build's binary
  // has its own; Expo web pages and workers of plain apps get the plain one.
  it("names each build's binary for Expo web literally", () => {
    const source = readFileSync(
      new URL("./browser-worker-assets.metro.ts", import.meta.url),
      "utf8",
    );
    using parsed = api.createSourceFile("metro.ts", source);
    const file = parsed.sourceFile;
    const required: string[] = [];
    const visit = (node: ts.Node) => {
      if (
        ts.isCallExpression(node) &&
        ts.isIdentifier(node.expression) &&
        node.expression.text === "require" &&
        node.arguments.length === 1 &&
        ts.isStringLiteral(node.arguments[0]!)
      )
        required.push(node.arguments[0].text);
      node.forEachChild(visit);
    };
    visit(file);
    expect(required.sort()).toEqual([
      "../worker/jazz_wasm_bg.wasm",
      "../worker/jazz_wasm_plain_bg.wasm",
    ]);
  });

  // Expo doesn't document require.unstable_resolveWorker: a Metro without it
  // gets an error that names it, not a TypeError while the config builds.
  describe("on a Metro without require.unstable_resolveWorker", () => {
    afterEach(() => vi.unstubAllGlobals());

    it("fails by name", () => {
      vi.stubGlobal(
        "require",
        Object.assign(() => "", {}),
      );
      expect(() => metro.bundledBrowserWorkerUrl()).toThrow(METRO_WORKER_API_ERROR);
    });

    it("fails by name with no module require at all", () => {
      expect(() => metro.bundledBrowserWorkerUrl()).toThrow(METRO_WORKER_API_ERROR);
    });
  });
});
