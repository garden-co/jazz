---
"jazz-rn": patch
---

The native foreground host no longer depends on React Native. Its C++ HostObject queues wakes through a small `JsInvoker` interface (React Native adapts its `CallInvoker`), and the factory contract and codecs are available without any React Native import from `jazz-rn/foreground-host`. React Native apps see no change. This is the groundwork for running the same relay under NitroUI.
