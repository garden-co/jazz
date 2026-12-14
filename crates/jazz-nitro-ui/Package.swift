// swift-tools-version: 6.4

import Foundation
import PackageDescription

let name = "JazzNitroUI"
let generated = "nitrogen/generated"
let publicHeaders = "\(generated)/apple/c++/include"
// `native` holds the shared foreground host and the relay's C header, staged
// from crates/jazz-rn by scripts/stage.mjs (see README).
let sources = [
  "cpp", "ios", "native/foreground-runtime.cpp", "\(generated)/shared/c++",
  "\(generated)/apple/c++", "\(generated)/apple/\(name)Autolinking.cpp",
]

// Bare-host integration. Nitrogen generates the bindings; this manifest owns the targets.
let package = Package(
  name: name,
  platforms: [.iOS(.v16), .macOS(.v13)],
  products: [.library(name: name, targets: [name])],
  dependencies: [
    .package(path: "../nitro-core")
  ],
  targets: [
    // Jazz's Rust relay, built by crates/jazz-rn/scripts/build-relay-artifacts.sh.
    .binaryTarget(name: "JazzNativeRelay", path: "JazzNativeRelay.xcframework"),
    .target(
      name: name,
      dependencies: [
        .product(name: "NitroModules", package: "nitro-core"),
        .target(name: "JazzNativeRelay"),
      ],
      path: ".",
      exclude: excludes(keeping: sources) + ["\(publicHeaders)/module.modulemap"],
      sources: sources,
      publicHeadersPath: publicHeaders,
      cxxSettings: [
        .define("DEBUG", .when(configuration: .debug)),
        .define("NDEBUG", .when(configuration: .release)),
        .disableWarning("nullability-extension"),
        .headerSearchPath("cpp/include"),
        .headerSearchPath("native"),
        .headerSearchPath("native/include"),
        .headerSearchPath("\(generated)/shared/c++/include"),
        // ios/HybridJazzPlatform.mm uses the Keychain and CommonCrypto.
        .unsafeFlags(["-x", "objective-c++"]),
      ],
      linkerSettings: [.linkedFramework("Security")]
    ),
  ],
  cxxLanguageStandard: .cxx20
)

func excludes(keeping sources: [String]) -> [String] {
  var parents: Set<String> = [""]
  for source in sources {
    var components = source.split(separator: "/").dropLast()
    while !components.isEmpty {
      parents.insert(components.joined(separator: "/"))
      components = components.dropLast()
    }
  }
  let root = URL(fileURLWithPath: Context.packageDirectory)
  return parents.sorted().flatMap { parent in
    let entries =
      (try? FileManager.default.contentsOfDirectory(
        atPath: root.appendingPathComponent(parent).path)) ?? []
    return entries.sorted().compactMap { entry in
      let entryPath = parent.isEmpty ? entry : "\(parent)/\(entry)"
      return entry.hasPrefix(".") || sources.contains(entryPath) || parents.contains(entryPath)
        ? nil : entryPath
    }
  }
}
