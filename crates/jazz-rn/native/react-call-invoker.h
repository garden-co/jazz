#ifndef JAZZ_RN_REACT_CALL_INVOKER_H
#define JAZZ_RN_REACT_CALL_INVOKER_H

#include <memory>
#include <utility>

#include <ReactCommon/CallInvoker.h>

#include "foreground-runtime.h"

namespace jazz::rn {

/** React Native's JsInvoker: queues foreground wakes through the CallInvoker
 * that React Native hands a TurboModule with its JSI runtime. */
class ReactCallInvoker final : public JsInvoker {
 public:
  explicit ReactCallInvoker(std::shared_ptr<facebook::react::CallInvoker> invoker)
      : invoker_(std::move(invoker)) {}

  void invokeAsync(std::function<void(facebook::jsi::Runtime &)> &&work) override {
    invoker_->invokeAsync(std::move(work));
  }

  /** Null stays null, so a missing CallInvoker still fails installation. */
  static std::shared_ptr<JsInvoker> wrap(
      const std::shared_ptr<facebook::react::CallInvoker> &invoker) {
    if (!invoker) return nullptr;
    return std::make_shared<ReactCallInvoker>(invoker);
  }

 private:
  std::shared_ptr<facebook::react::CallInvoker> invoker_;
};

}  // namespace jazz::rn

#endif  // JAZZ_RN_REACT_CALL_INVOKER_H
