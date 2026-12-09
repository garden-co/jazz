// NitroUI bundler plugin for Jazz. List it in app.json:
//
//   { "bundler": { "plugins": ["jazz-nitro-ui/bundler"] } }
//
// jazz-tools lazily imports its browser runtime: the WASM build of Jazz
// (`jazz-wasm`) and OpenTelemetry for that runtime's telemetry. NitroUI apps
// run Jazz in the native relay and never load either, but NitroUI's bundler
// would still bundle them: `jazz-wasm`'s glue only adds weight, while
// OpenTelemetry resolves to its Node build (NitroUI bundles for the "neutral"
// platform, without the "browser" condition), whose Node built-ins can't be
// bundled at all. This plugin replaces both with a module that throws a clear
// error if anything ever loads it.
//
// It also resolves React, NitroUI's own packages and jazz-nitro-ui from the
// app, wherever they are imported. React hooks and NitroUI's native views work
// only with a single copy of each, and a package manager may give jazz-tools
// its own copy (pnpm does for linked packages, as in Jazz's example). jazz-tools
// imports jazz-nitro-ui without declaring it, so strict installs need this too.
//
// Finally, it makes the app's entry import `jazz-tools/nitro-ui/globals` first.
// NitroUI's Hermes lacks web globals Jazz uses (`structuredClone`,
// `AbortController`), some of them while the app's generated schema loads, so
// they must be installed before any other module runs.

import { join } from "node:path";

const PREFIX = "\0jazz-nitro-ui:unsupported:";
const BROWSER_RUNTIME = /^(@opentelemetry\/|jazz-wasm(\/|$))/;
const SINGLETONS = /^(react|nitro-core|nitro-ui-[a-z-]+|jazz-nitro-ui)(\/|$)/;
const GLOBALS = "jazz-tools/nitro-ui/globals";

/** @type {import("nitro-ui-bundler").BundlerPluginFactory} */
export default function jazzNitroUI(context) {
  // Resolving as if imported from a file in the app's folder finds the app's
  // copy. `root` is absent only outside a NitroUI build (unit tests).
  const appImporter = context?.root ? join(context.root, "package.json") : undefined;
  const entries = new Set();
  return {
    name: "jazz-nitro-ui",
    resolveId(source, importer, options) {
      if (options?.isEntry) {
        return this.resolve(source, importer, {
          ...options,
          skipSelf: true,
        }).then((resolved) => {
          if (resolved && !resolved.external) entries.add(resolved.id);
          return resolved;
        });
      }
      if (BROWSER_RUNTIME.test(source)) return PREFIX + source;
      if (appImporter && importer !== appImporter && SINGLETONS.test(source)) {
        return this.resolve(source, appImporter, { skipSelf: true });
      }
      return null;
    },
    load(id) {
      if (!id.startsWith(PREFIX)) return null;
      const specifier = id.slice(PREFIX.length);
      const message = `${specifier} is not available in NitroUI apps: Jazz loads it only for its browser runtime, and NitroUI apps run Jazz in its native relay.`;
      return `throw new Error(${JSON.stringify(message)});\nexport {};\n`;
    },
    transform(code, id) {
      if (!entries.has(id)) return null;
      // On the entry's first line, so the entry's other lines keep their
      // positions for its source map.
      return { code: `import ${JSON.stringify(GLOBALS)};${code}` };
    },
  };
}
