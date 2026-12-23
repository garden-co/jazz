import assert from "node:assert/strict";
import { describe, it } from "node:test";
import jazzNitroUI from "../bundler.js";

const noResolve = {
  resolve() {
    throw new Error("unexpected resolve");
  },
};

describe("jazz-nitro-ui/bundler", () => {
  const plugin = jazzNitroUI();

  it("replaces the browser runtime's packages", () => {
    for (const source of [
      "jazz-wasm",
      "jazz-wasm/plain",
      "@opentelemetry/sdk-trace-base",
      "@opentelemetry/exporter-logs-otlp-http",
    ]) {
      const id = plugin.resolveId.call(noResolve, source);
      assert.equal(typeof id, "string");
      assert.match(plugin.load(id), new RegExp(`${source} is not available in NitroUI apps`));
    }
  });

  it("leaves everything else to the bundler", () => {
    for (const source of ["jazz-tools/nitro-ui", "jazz-wasm-extra", "react", "./local.js"]) {
      assert.equal(
        plugin.resolveId.call(noResolve, source, "/repo/packages/jazz-tools/x.js"),
        null,
      );
    }
    assert.equal(plugin.load("/app/src/App.tsx"), null);
  });

  it("resolves React, NitroUI and jazz-nitro-ui from the app, wherever they are imported", async () => {
    const appPlugin = jazzNitroUI({
      root: "/app",
      platform: "ios",
      mode: "development",
    });
    const calls = [];
    const context = {
      async resolve(source, importer, options) {
        calls.push([source, importer, options]);
        return { id: `/app/node_modules/${source}` };
      },
    };
    for (const source of [
      "react",
      "react/jsx-runtime",
      "nitro-core",
      "nitro-ui-renderer",
      "nitro-ui-core/platform",
      "jazz-nitro-ui",
    ]) {
      assert.deepEqual(
        await appPlugin.resolveId.call(context, source, "/repo/packages/jazz-tools/dist/x.js"),
        { id: `/app/node_modules/${source}` },
      );
      assert.deepEqual(calls.at(-1), [source, "/app/package.json", { skipSelf: true }]);
    }
    for (const source of ["react-native", "reactive", "jazz-nitro-ui-extra"]) {
      assert.equal(appPlugin.resolveId.call(context, source, "/repo/x.js"), null);
    }
    // Its own lookup from the app's folder goes to the bundler.
    assert.equal(appPlugin.resolveId.call(context, "react", "/app/package.json"), null);
  });

  it("makes the app's entry import jazz-tools/nitro-ui/globals first", async () => {
    const appPlugin = jazzNitroUI({
      root: "/app",
      platform: "ios",
      mode: "production",
    });
    const calls = [];
    const context = {
      async resolve(source, importer, options) {
        calls.push([source, importer, options]);
        return { id: `/app/${source.replace("./", "")}` };
      },
    };
    const entry = await appPlugin.resolveId.call(context, "./src/index.tsx", undefined, {
      isEntry: true,
    });
    assert.deepEqual(entry, { id: "/app/src/index.tsx" });
    assert.deepEqual(calls, [["./src/index.tsx", undefined, { isEntry: true, skipSelf: true }]]);

    const source = 'import { registerApp } from "nitro-ui-renderer";\nregisterApp(App);\n';
    const { code } = appPlugin.transform(source, "/app/src/index.tsx");
    // Prepended on the first line, so the entry's other lines don't move.
    assert.equal(code, `import "jazz-tools/nitro-ui/globals";${source}`);
    assert.equal(code.split("\n").length, source.split("\n").length);
    assert.equal(appPlugin.transform(source, "/app/src/App.tsx"), null);
  });
});
