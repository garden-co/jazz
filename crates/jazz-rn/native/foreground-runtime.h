#ifndef JAZZ_RN_FOREGROUND_RUNTIME_H
#define JAZZ_RN_FOREGROUND_RUNTIME_H

#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include <jsi/jsi.h>

#include "jazz_native_relay.h"

namespace jazz::rn {

class ForegroundWakeRegistration;

/** Queues work onto the thread that owns one JS runtime.
 *
 * The foreground host never calls JSI from Rust's owner thread: it queues a
 * task here, and the task runs later on the runtime's own thread. Each host
 * adapts its scheduler: React Native's CallInvoker (`react-call-invoker.h`)
 * or NitroUI's Nitro Dispatcher. Keeping this seam host-neutral lets one
 * foreground HostObject serve every Hermes host. An implementation must never
 * run the task synchronously inside `invokeAsync`. */
class JsInvoker {
 public:
  virtual ~JsInvoker() = default;
  virtual void invokeAsync(std::function<void(facebook::jsi::Runtime &)> &&work) = 0;
};

/** A platform-retained liveness lease shared by the factory and every opened
 * foreground HostObject. Invalidation marks handles dead before the platform
 * releases its relay-host pointer, so a late JS finalizer cannot dereference
 * freed Rust state after an activity/bridge reload. The opaque Rust lease owns
 * host state; the mutex makes invalidation mutually exclusive with foreground
 * FFI operations. */
class ForegroundRuntimeLease {
 public:
  ForegroundRuntimeLease(
      jazz_native_relay_host *host,
      uint64_t runtime_token,
      std::shared_ptr<JsInvoker> callInvoker,
      std::string storageRoot = {})
      : lease_(jazz_native_relay_host_retain(host, runtime_token)),
        callInvoker_(std::move(callInvoker)), storageRoot_(std::move(storageRoot)) {}
  ~ForegroundRuntimeLease();

  /** Hold the lifecycle lock through one FFI call. An empty lock means the
   * platform invalidated this JS runtime first. Never access JSI or construct
   * JSError while holding this lock: JS allocation can collect a foreground
   * HostFunction whose finalizer acquires the same mutex. Copy arguments before
   * locking; unlock before constructing responses or reporting errors. */
  std::unique_lock<std::mutex> lockIfActive();
  jazz_native_relay_host_lease *nativeLease() const { return lease_; }
  const std::string &storageRoot() const { return storageRoot_; }
  const std::shared_ptr<JsInvoker> &callInvoker() const {
    return callInvoker_;
  }
  bool active() const;
  void invalidate();

  /** Internal ownership registry. Every foreground wake registration is
   * invalidated and synchronously detached from Rust before the retained lease
   * can be released, preventing a late owner-thread callback from observing a
   * destroyed JSI object. */
  void trackWakeRegistration(
      const std::shared_ptr<ForegroundWakeRegistration> &registration);

 private:
  jazz_native_relay_host_lease *lease_;
  std::shared_ptr<JsInvoker> callInvoker_;
  std::string storageRoot_;
  mutable std::mutex mutex_;
  bool active_{true};
  std::vector<std::weak_ptr<ForegroundWakeRegistration>> wakeRegistrations_;
};

/**
 * Install the private versioned foreground factory into exactly one JS runtime.
 *
 * The platform module calls this only while React Native has handed it the live
 * JSI runtime. `host` remains platform-owned: the platform must retain its
 * relay-host lease until every factory and foreground HostObject from this
 * runtime has been invalidated. The installed HostObjects never expose that
 * pointer to JavaScript and copy the 32 capability bytes before invoking the
 * C ABI.
 */
void installForegroundRuntime(
    facebook::jsi::Runtime &runtime,
    const std::shared_ptr<ForegroundRuntimeLease> &lease);

}  // namespace jazz::rn

#endif  // JAZZ_RN_FOREGROUND_RUNTIME_H
