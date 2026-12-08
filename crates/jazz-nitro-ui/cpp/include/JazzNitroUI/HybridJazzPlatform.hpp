#pragma once

// iOS implementation of `JazzPlatform` (ios/HybridJazzPlatform.mm). Android
// implements it in Kotlin (HybridJazzPlatform.kt).

#include <JazzNitroUI/HybridJazzPlatformSpec.hpp>

#include <optional>
#include <string>

namespace margelo::nitro::jazz {

class HybridJazzPlatform final : public HybridJazzPlatformSpec {
 public:
  HybridJazzPlatform() = default;

  std::string getStorageRoot() override;
  std::optional<std::string> secureGet(const std::string &key) override;
  void secureSet(const std::string &key, const std::string &value) override;
  std::string sha256Hex(const std::string &value) override;
};

}  // namespace margelo::nitro::jazz
