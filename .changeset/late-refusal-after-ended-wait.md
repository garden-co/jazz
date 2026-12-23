---
"jazz-tools": patch
---

Report a refused write to `onMutationError` when the `wait` for it ended before the server's answer.

A `wait({ tier: "global" })` that ended early (its `timeoutMs` passed, or the browser's shared worker stopped responding) still counted as having handled the write. If the server refused the write afterwards, nothing told the app. Such a refusal now reaches `onMutationError` with `handled: false`. A refusal that a wait did report is still not reported twice.

An `onMutationError` listener that throws on a refusal a `wait` was made for is now logged with `console.error` on every engine. It no longer ends a Node process or changes the wait's result.
