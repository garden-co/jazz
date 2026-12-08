#pragma once

#include <JazzNitroUI/HybridJazzRelaySpec.hpp>
#include <NitroModules/HybridClass.hpp>
#include <jsi/jsi.h>

namespace margelo::nitro::jazz {

/**
 * NitroUI's host for Jazz's native foreground relay.
 *
 * React Native installs the shared foreground HostObject from its
 * TurboModule's JSI hook; NitroUI has no TurboModules, so this HybridObject
 * adds one raw JSI method, `install(platform)`, that does the same for the
 * runtime that calls it. Its class extends the generated `JazzRelay` class,
 * so the typed `abiVersion` stays generated.
 */
class HybridJazzRelay final : public HybridJazzRelaySpec {
 public:
  struct Class {
    using Base = HybridJazzRelaySpec::Class;
    static constexpr const char *name = "JazzRelay";
    static const std::shared_ptr<const HybridClass> &get();
  };

  HybridJazzRelay() = default;

  double getAbiVersion() override;

  /** `install(platform: JazzPlatform): void`. Installs the versioned
   * foreground factory global into this runtime. The relay's storage root is
   * read from `platform` in native code; JavaScript never passes a path. */
  facebook::jsi::Value install(
      facebook::jsi::Runtime &runtime,
      const facebook::jsi::Value &thisValue,
      const facebook::jsi::Value *arguments,
      size_t count);

 protected:
  const std::shared_ptr<const HybridClass> &getHybridClass() override { return Class::get(); }
};

}  // namespace margelo::nitro::jazz
