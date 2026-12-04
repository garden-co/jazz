---
"jazz-tools": patch
---

The Jazz core no longer runs thin clients' transactions; the app's backend (`createJazz`) has served them since 2.0.0-alpha.67. A thin client that reaches the core directly, or through a backend from before alpha.67, gets the error `transactions_not_on_core` for `begin`, `commit`, `rollback` and every request inside a transaction, and its session goes on. The core holds no transaction open between calls.
