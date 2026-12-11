# History rules: encodings and compatibility

Status: draft for review by the jazz-core owners, for a table's history rule
(`readHistory`, `crates/jazz/SPEC/7_authorization.md` §7.6): the field
`TablePolicies.history` and the policy nodes `PolicyExpr::SelfRead`
(`hasCurrentAccess()`) and `PolicyExpr::AtVersion` (`past`,
`hasHistoricalAccess()`).

## 1. What is stored or sent

| Encoding                         | Where it lives                                                                                          | Change                          |
| -------------------------------- | ------------------------------------------------------------------------------------------------------- | ------------------------------- |
| `TablePolicies` (serde JSON)     | Permissions bundles (`jazz-bundle-v1`); the public schema JSON a stored schema version keeps policies in | One additive field, `history`   |
| `HistoryPolicy` (serde JSON)     | Inside `TablePolicies.history`                                                                          | New type                        |
| `PolicyExpr` (serde JSON)        | Inside a history rule only                                                                              | Two additive variants           |
| `jazz.permissions.json`          | The app's permissions file (SPEC §10.10)                                                                | One additive key, `readHistory` |

## 2. The variants, named and versioned

The bundle definition encoding stays `jazz-bundle-v1`. No existing variant
changes, and a table without a history rule is byte for byte what it was:
`history` is left out of the JSON while it is `Omitted`, so every existing
bundle keeps its definition and bundle ID.

- `TablePolicies.history`: `"None"`, `"All"` or `{"Rule": <PolicyExpr>}`.
  Absent means `Omitted`.
- `{"type":"SelfRead"}`: no fields. The table's own read policy.
- `{"type":"AtVersion","expr":<PolicyExpr>}`: `expr` at the version's span.

`SelfRead` and `AtVersion` are refused anywhere but a history rule, by the
deployment checks and by the policy compiler.

## 3. Byte-level fixtures

- `history_rules_json_is_pinned` and `an_omitted_history_rule_is_absent_from_the_json`
  (`crates/jazz/layers/model/src/model/public_api/types/policy.rs`): the
  serde JSON of each rule, read back exactly; a table without one encodes
  as before and decodes to `Omitted`.
- `crates/jazz/tests/history_policy_encoding.rs`: the canonical form of
  each rule, the length and SHA-256 of a bundle definition holding it, and
  the unchanged ID of a bundle without one (the bundle pinned in
  `address_policy_encoding.rs`).

## 4. Compatibility

- **Sync wire.** Unchanged. Catalogue sync carries schemas without
  permissions, so no peer decodes a history rule from the wire.
- **Row storage.** Unchanged: a history rule is policy, not data.
- **Stored permissions, downgrade.** `TablePolicies` does not deny unknown
  fields, so a server binary that predates `history` decodes a bundle that
  declares one and ignores the rule: its tables read history under the
  omitted rule. That is wider than `readHistory: false` or a stricter
  condition, so don't roll a server back past this version while a bundle
  declares a history rule. Bundles without one decode as before either way.
- **Activation digest.** Unchanged: it hashes the lowered read policies,
  and a history rule is not one.
- **Clients.** A client evaluates read policies for its local reads from
  the app's own permissions; one that predates this version reads its
  locally held history under the omitted rule. The authority decides what
  it ships (SPEC 7.3), so an older client never receives a version the
  rule refuses. `readHistory` is read by the permissions reader of this
  version and later; an older reader refuses the key.
