import { readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { createCliFixtures } from "../../tests/cli/fixtures.js";
import { generate, langFlags } from "../cli.js";
import { generateForDir } from "./codegen-napi.js";
import { generateApp } from "./project.js";

const { createWorkspace, fileExists, writeTsApp, captureConsoleLogs } = createCliFixtures(
  import.meta.url,
);

/**
 * `npx jazz-tools generate` picks languages and writes bindings through
 * crates/jazz-codegen's `project`, as the `jazz-tools` binary does
 * (crates/jazz-cli/tests/generate_languages.rs runs the binary on the same
 * directories): no language selection of its own.
 */
describe("generate picks the app's languages as the binary does", () => {
  const MARKERS: Record<string, string> = {
    "Package.swift": "// swift-tools-version:5.9\n",
    "build.gradle.kts": 'plugins { kotlin("jvm") }\n',
    "go.mod": "module example.com/app\n\ngo 1.22\n",
    "package.blood": 'Package { name: "app" }\n',
  };

  for (const [marker, text] of Object.entries(MARKERS)) {
    it(`writes no jazz.generated.ts for an app with only a ${marker}`, async () => {
      const { root } = await createWorkspace();
      const dir = join(root, "app");
      await writeTsApp(dir);
      await writeFile(join(dir, marker), text);

      // The workspace's package.json is two levels up: not this app's.
      await expect(generateApp({ cwd: dir })).rejects.toThrow(
        "nothing beside jazz.app.json says which language to generate bindings in",
      );
      expect(await fileExists(join(dir, "jazz.generated.ts"))).toBe(false);
    });
  }

  it("assumes TS where nothing names a language, as running the npm CLI says", async () => {
    const { root } = await createWorkspace();
    const dir = join(root, "schema");
    await writeTsApp(dir);

    const result = await generateApp({ cwd: dir });

    expect(result.bindings).toEqual(["jazz.generated.ts"]);
    expect(await fileExists(join(dir, "jazz.generated.ts"))).toBe(true);
  });

  it("writes the bytes the shared code writes, for a TS app", async () => {
    const { root } = await createWorkspace();
    await writeTsApp(root);
    await writeFile(join(root, "Package.swift"), MARKERS["Package.swift"]!);

    const result = await generateApp({ cwd: root });

    expect(result.bindings).toEqual(["jazz.generated.ts"]);
    const written = await readFile(join(root, "jazz.generated.ts"), "utf8");
    // Running the shared code again finds them current.
    const again = await generateForDir(root, { check: true });
    expect(again.current).toEqual(["jazz.generated.ts"]);
    expect(again.written).toEqual([]);
    expect(await readFile(join(root, "jazz.generated.ts"), "utf8")).toBe(written);
  });
});

describe("npm CLI flags and messages from the shared code", () => {
  it("reads --lang in both forms and refuses one without a value", () => {
    expect(langFlags(["--lang", "rust", "--check", "--lang=ts"])).toEqual(["rust", "ts"]);
    expect(langFlags(["--check"])).toEqual([]);
    for (const args of [["--lang"], ["--lang", "--check"], ["--lang="]]) {
      expect(() => langFlags(args)).toThrow("Missing value for --lang");
    }
  });

  it("generates the languages --lang names, and refuses one that isn't available", async () => {
    const { root } = await createWorkspace();
    await writeTsApp(root);
    await captureConsoleLogs(() => generate({ schemaDir: root, lang: ["rust"] }));
    expect(await fileExists(join(root, "src", "jazz_app.rs"))).toBe(true);
    expect(await fileExists(join(root, "jazz.generated.ts"))).toBe(false);
    // No back end for it: refused whichever languages are switched on.
    for (const lang of ["cobol"]) {
      await expect(generate({ schemaDir: root, lang: [lang] })).rejects.toThrow(
        /not (supported|available) yet/,
      );
    }
  });
});

/** A Swift package depending on the Jazz Swift runtime: what makes it a Swift app's. */
const SWIFT_PACKAGE = `// swift-tools-version:5.9
import PackageDescription
let package = Package(
  name: "App",
  dependencies: [.package(url: "https://github.com/garden-co/jazz-swift", from: "2.0.0")]
)
`;

describe("generate in a Swift app", () => {
  it("writes JazzApp.swift and no jazz.generated.ts, and --check passes on it", async () => {
    const { root } = await createWorkspace();
    const dir = join(root, "app");
    await writeTsApp(dir);
    await writeFile(join(dir, "Package.swift"), SWIFT_PACKAGE);

    const result = await generateApp({ cwd: dir });

    expect(result.bindings).toEqual(["JazzApp.swift"]);
    expect(await fileExists(join(dir, "JazzApp.swift"))).toBe(true);
    expect(await fileExists(join(dir, "jazz.generated.ts"))).toBe(false);
    await expect(generateApp({ cwd: dir, check: true })).resolves.toMatchObject({ wrote: false });
    await writeFile(join(dir, "JazzApp.swift"), "// edited\n");
    await expect(generateApp({ cwd: dir, check: true })).rejects.toThrow(/JazzApp\.swift/);
  });
});

const KOTLIN_BUILD = `plugins { kotlin("jvm") version "2.2.21" }
dependencies { implementation("tools.jazz:jazz-kotlin:2.0.0-alpha.66") }
`;

describe("generate in a Kotlin app", () => {
  it("writes src/main/kotlin/JazzApp.kt and no jazz.generated.ts, and --check passes on it", async () => {
    const { root } = await createWorkspace();
    const dir = join(root, "app");
    await writeTsApp(dir);
    await writeFile(join(dir, "build.gradle.kts"), KOTLIN_BUILD);

    const result = await generateApp({ cwd: dir });

    const bindings = join("src", "main", "kotlin", "JazzApp.kt");
    expect(result.bindings).toEqual([bindings]);
    expect(await fileExists(join(dir, bindings))).toBe(true);
    expect(await fileExists(join(dir, "jazz.generated.ts"))).toBe(false);
    await expect(generateApp({ cwd: dir, check: true })).resolves.toMatchObject({ wrote: false });
    await writeFile(join(dir, bindings), "// edited\n");
    await expect(generateApp({ cwd: dir, check: true })).rejects.toThrow(/JazzApp\.kt/);
  });
});

const BLOOD_PACKAGE = `Package {
    name: "app"
    deps: [Dep { name: "jazz", source: .Path { path: "../jazz" }, allow_ffi: true }]
}
`;

describe("generate in a Blood app", () => {
  it("writes jazz_app.blood and no jazz.generated.ts, and --check passes on it", async () => {
    const { root } = await createWorkspace();
    const dir = join(root, "app");
    await writeTsApp(dir);
    await writeFile(join(dir, "package.blood"), BLOOD_PACKAGE);

    const result = await generateApp({ cwd: dir });

    expect(result.bindings).toEqual(["jazz_app.blood"]);
    expect(await fileExists(join(dir, "jazz_app.blood"))).toBe(true);
    expect(await fileExists(join(dir, "jazz.generated.ts"))).toBe(false);
    await expect(generateApp({ cwd: dir, check: true })).resolves.toMatchObject({ wrote: false });
    await writeFile(join(dir, "jazz_app.blood"), "// edited\n");
    await expect(generateApp({ cwd: dir, check: true })).rejects.toThrow(/jazz_app\.blood/);
  });
});

describe("generate --effect-schema", () => {
  it("writes jazz.effect.generated.ts once asked, then keeps it current and --check checks it", async () => {
    const { root } = await createWorkspace();
    await writeTsApp(root);
    const effect = join(root, "jazz.effect.generated.ts");

    await generateApp({ cwd: root });
    expect(await fileExists(effect)).toBe(false);
    await expect(generateApp({ cwd: root, check: true, effectSchema: true })).rejects.toThrow(
      "no jazz.effect.generated.ts: run `npx jazz-tools generate --effect-schema`",
    );

    const result = await generateApp({ cwd: root, effectSchema: true });
    expect(result.bindings).toEqual(["jazz.generated.ts", "jazz.effect.generated.ts"]);
    expect(await readFile(effect, "utf8")).toContain('import { Schema } from "effect";');

    // Its presence is the opt-in from now on.
    const checked = await generateApp({ cwd: root, check: true });
    expect(checked.bindings).toEqual(["jazz.generated.ts", "jazz.effect.generated.ts"]);
    await writeFile(effect, "// edited\n");
    await expect(generateApp({ cwd: root, check: true })).rejects.toThrow(
      /jazz\.effect\.generated\.ts: not a module jazz-tools generated/,
    );
  });

  it("is passed through by the CLI's generate, which names the file it wrote", async () => {
    const { root } = await createWorkspace();
    await writeTsApp(root);
    const { logs } = await captureConsoleLogs(() =>
      generate({ schemaDir: root, effectSchema: true }),
    );
    expect(await fileExists(join(root, "jazz.effect.generated.ts"))).toBe(true);
    expect(logs.join("\n")).toMatch(
      /jazz\.generated\.ts and \S*jazz\.effect\.generated\.ts from the app/,
    );
  });
});
