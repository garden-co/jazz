---
"jazz-tools": minor
---

Write rejection events now say what was refused, and can include rejections a `wait()` handled.

- `MutationErrorEvent.rows` lists the rows the rejected transaction wrote, as `{ table, id }`.
- `MutationErrorEvent.detail` carries, for a policy refusal, what the policy check said, e.g. ``UPDATE policy (WITH CHECK) denied the new row in `todos` ``. It names what the writer may know (the table, the operation and the check, or why no policy ran, such as an anonymous writer), never a policy's conditions or anything read from rows the writer can't read. `reason` is unchanged ("Write rejected by server authorization" for a server refusal).
- `db.onMutationError(listener, { includeHandled: true })` also receives rejections an active `wait()` handled, marked `handled: true`, for tracing every rejection. Without the option, listeners see exactly what they saw before. Handled rejections are never logged as unhandled or kept for later listeners. The thin client and the local-first runtimes agree on this.

Rust bindings: `jazz::db::UpstreamRejection` has a new `rows` field. `binding_host::Hooks` has a new `rejection` hook, which is told of every refusal with its rows and whether it was handled; when it is set, the existing `rejected` hook is not called. There is also a new `binding_host::mutation_error_detail`.
