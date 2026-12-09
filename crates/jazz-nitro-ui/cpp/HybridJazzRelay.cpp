#include <JazzNitroUI/HybridJazzRelay.hpp>

#include <NitroModules/Dispatcher.hpp>
#include <NitroModules/JSIConverter.hpp>

#include <atomic>
#include <memory>
#include <mutex>
#include <string>
#include <utility>

#if __has_include("jazz_native_relay.h") && __has_include("foreground-runtime.h")
#include "foreground-runtime.h"
#include "jazz_native_relay.h"
#define JAZZ_NITRO_RELAY_AVAILABLE 1
#else
#define JAZZ_NITRO_RELAY_AVAILABLE 0
#endif

// JazzPlatform is C++ on iOS and Kotlin on Android, so its C++ type differs.
#if defined(__ANDROID__)
#include <JazzNitroUI/private/JHybridJazzPlatformSpec.hpp>
#else
#include <JazzNitroUI/HybridJazzPlatformSpec.hpp>
#endif

namespace margelo::nitro::jazz {

using namespace facebook;

namespace {
#if defined(__ANDROID__)
using PlatformSpec = JHybridJazzPlatformSpec;
std::string storageRootOf(const std::shared_ptr<PlatformSpec> &platform) {
  return platform->getStorageRoot()->toStdString();
}
#else
using PlatformSpec = HybridJazzPlatformSpec;
std::string storageRootOf(const std::shared_ptr<PlatformSpec> &platform) {
  return platform->getStorageRoot();
}
#endif
}  // namespace

#if JAZZ_NITRO_RELAY_AVAILABLE
namespace {

/** Nitro's JsInvoker: queues foreground wakes through the Dispatcher that the
 * NitroUI runtime installed for this JS runtime. NitroUI runs JavaScript on
 * the main thread, so `runAsync` posts to the main queue (iOS) or the main
 * Looper (Android); it never runs the task synchronously. */
class NitroJsInvoker final : public ::jazz::rn::JsInvoker {
 public:
  NitroJsInvoker(jsi::Runtime &runtime, std::weak_ptr<Dispatcher> dispatcher)
      : runtime_(&runtime), dispatcher_(std::move(dispatcher)) {}

  void invokeAsync(std::function<void(jsi::Runtime &)> &&work) override {
    auto dispatcher = dispatcher_.lock();
    // A torn-down runtime has dropped its dispatcher. The wake is then moot:
    // the foreground's lease is invalidated with the runtime.
    if (!dispatcher) return;
    dispatcher->runAsync([runtime = runtime_, work = std::move(work)]() { work(*runtime); });
  }

 private:
  // The Dispatcher lives as NativeState on this runtime's global object, so a
  // live dispatcher means a live runtime (the same contract Nitro's own
  // Callback relies on when it captures the runtime by reference).
  jsi::Runtime *runtime_;
  std::weak_ptr<Dispatcher> dispatcher_;
};

// One relay host for the process, as on React Native. Hermes runtimes come
// and go (development reloads); each gets its own runtime token and lease, and
// the host itself is never freed while the process runs.
jazz_native_relay_host *processRelayHost() {
  static jazz_native_relay_host *host = jazz_native_relay_host_new();
  return host;
}

std::atomic<uint64_t> nextRuntimeToken{1};

}  // namespace
#endif

const std::shared_ptr<const HybridClass> &HybridJazzRelay::Class::get() {
  static const auto hybridClass = HybridClass::create<Class>([](HybridClass &clazz) {
    clazz.registerRawHybridMethod("install", 1, &HybridJazzRelay::install);
  });
  return hybridClass;
}

double HybridJazzRelay::getAbiVersion() {
#if JAZZ_NITRO_RELAY_AVAILABLE
  return static_cast<double>(jazz_native_relay_abi_version());
#else
  // ABI zero is the stable "no relay artifact linked" sentinel, as on React Native.
  return 0;
#endif
}

jsi::Value HybridJazzRelay::install(
    jsi::Runtime &runtime,
    const jsi::Value & /*thisValue*/,
    const jsi::Value *arguments,
    size_t count) {
#if JAZZ_NITRO_RELAY_AVAILABLE
  if (count != 1) {
    throw jsi::JSError(runtime, "JazzRelay.install expects the JazzPlatform object");
  }
  auto platform = JSIConverter<std::shared_ptr<PlatformSpec>>::fromJSI(runtime, arguments[0]);
  if (!platform) {
    throw jsi::JSError(runtime, "JazzRelay.install expects the JazzPlatform object");
  }
  const std::string storageRoot = storageRootOf(platform);
  if (storageRoot.empty()) {
    throw jsi::JSError(runtime, "Jazz could not determine the relay's storage directory");
  }
  auto dispatcher = Dispatcher::getRuntimeGlobalDispatcher(runtime);
  auto invoker = std::make_shared<NitroJsInvoker>(runtime, dispatcher);
  // Installing again (a second provider in the same runtime) replaces the
  // global factory with a fresh lease. Foregrounds opened through the earlier
  // factory keep their own lease until they close.
  auto lease = std::make_shared<::jazz::rn::ForegroundRuntimeLease>(
      processRelayHost(), nextRuntimeToken.fetch_add(1), std::move(invoker), storageRoot);
  ::jazz::rn::installForegroundRuntime(runtime, lease);
  return jsi::Value::undefined();
#else
  (void)arguments;
  (void)count;
  throw jsi::JSError(
      runtime,
      "Jazz native relay is unavailable: this NitroUI build does not contain the Jazz relay "
      "artifact. Stage it with `pnpm --filter jazz-nitro-ui stage` and rebuild the app.");
#endif
}

}  // namespace margelo::nitro::jazz
