import { describe, expect, it, vi } from "vitest";
// @ts-expect-error plain JavaScript module loaded by NitroUI's bundler
import jazzNitroUI from "../../bundler.js";

type ResolveContext = {
  resolve(source: string, importer?: string, options?: object): Promise<unknown>;
};
type Plugin = {
  resolveId(this: ResolveContext, source: string, importer?: string): unknown;
  load(id: string): string | null;
};

const noResolve: ResolveContext = {
  resolve: () => {
    throw new Error("unexpected resolve");
  },
};

describe("jazz-nitro-ui/bundler", () => {
  const plugin = jazzNitroUI() as Plugin;

  it("replaces the browser runtime's packages", () => {
    for (const source of [
      "jazz-wasm",
      "jazz-wasm/plain",
      "@opentelemetry/sdk-trace-base",
      "@opentelemetry/exporter-logs-otlp-http",
    ]) {
      const id = plugin.resolveId.call(noResolve, source) as string;
      expect(id).not.toBeNull();
      expect(plugin.load(id)).toContain(`${source} is not available in NitroUI apps`);
    }
  });

  it("leaves everything else to the bundler", () => {
    for (const source of ["jazz-tools/nitro-ui", "jazz-wasm-extra", "react", "./local.js"]) {
      expect(plugin.resolveId.call(noResolve, source, "/repo/packages/jazz-tools/x.js")).toBeNull();
    }
    expect(plugin.load("/app/src/App.tsx")).toBeNull();
  });

  it("resolves React and NitroUI from the app, wherever they are imported", async () => {
    const appPlugin = jazzNitroUI({ root: "/app", platform: "ios", mode: "development" }) as Plugin;
    const resolve = vi.fn(async (source: string) => ({ id: `/app/node_modules/${source}` }));
    const context = { resolve };
    for (const source of [
      "react",
      "react/jsx-runtime",
      "nitro-core",
      "nitro-ui-renderer",
      "nitro-ui-core/platform",
    ]) {
      await expect(
        appPlugin.resolveId.call(context, source, "/repo/packages/jazz-tools/dist/x.js"),
      ).resolves.toEqual({ id: `/app/node_modules/${source}` });
      expect(resolve).toHaveBeenLastCalledWith(source, "/app/package.json", { skipSelf: true });
    }
    expect(appPlugin.resolveId.call(context, "react-native", "/repo/x.js")).toBeNull();
    expect(appPlugin.resolveId.call(context, "reactive", "/repo/x.js")).toBeNull();
    // Its own lookup from the app's folder goes to the bundler.
    expect(appPlugin.resolveId.call(context, "react", "/app/package.json")).toBeNull();
  });
});
