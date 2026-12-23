use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use crate::query::{
    InheritsOperation, JoinCorrelation, JoinSourceLookup, JoinTarget, JoinVia, Operand,
    PolicyBranch, Predicate, Query,
};
use crate::schema::{
    ColumnSchema as CoreColumnSchema, JazzSchema, MergeStrategy, RuntimeSchema,
    TableSchema as CoreTableSchema, WritePolicies,
};
use jazz_types::column_schema::ColumnType as StorageColumnType;
use jazz_types::records::{
    EnumCase, EnumSchema, RecordDescriptor, ScalarEnumSchema, Value as RecordValue,
};

use crate::model::public_api::policy::{CmpOp, PolicyValue};
use crate::model::public_schema::{
    ColumnDescriptor, ColumnMergeStrategy, ColumnType, HistoryRetention, Operation, PolicyExpr,
    SPECIALISED_INDEX_NAME_MAX, Schema, ShardingRule, SpecialisedIndex, SpecialisedIndexKind,
    TEXT_ANALYZERS, TEXT_FIELD_LENGTH_MAX, TEXT_WEIGHT_MAX, TableName, TableSchema, Value,
    canonical_specialised_index_order, is_specialised_index_name,
};
use crate::query::{
    RecursionBound, RelationColumnRef, RelationExpr, RelationJoinKind, RelationPredicate,
    RelationRowIdRef, RelationValueRef,
};
#[cfg(test)]
use crate::query::{RelationCmpOp, RelationJoinCondition, RelationKeyRef, RelationProjectExpr};

const DIRECT_USER_CLAIM: &str = "user";
#[cfg(test)]
const DIRECT_USER_ID_CLAIM: &str = "\0claims:sub";
const PUBLIC_USER_SESSION_PATHS: &[&str] = &["user"];
const DIRECT_AUTH_MODE_CLAIM: &str = "authMode";
const PUBLIC_AUTH_MODE_SESSION_PATHS: &[&str] = &["authMode", "auth_mode"];
const RESERVED_AGGREGATE_OUTPUT_PREFIX: &str = "__jazz_aggregate_";

/// The columns every stored row table keeps beside the app's: its row key,
/// branch, position (`_clock`: accepted or pending), a pending version's writer
/// (`_writer`), state bits (deleted, no content), and what the authority keeps
/// of an accepted upload (SPEC 4 §4.6), and `_partition`, the partition a sharded
/// deployment stores each row under (SPEC 15). An app column cannot take
/// their names.
pub const RESERVED_ROW_COLUMNS: [&str; 9] = [
    "id",
    "rid",
    "_branch",
    "_clock",
    "_writer",
    "_state",
    "_base",
    "_touched",
    "_partition",
];

#[derive(Debug, Clone, PartialEq, Eq)]
/// Error produced while compiling a developer-authored schema for the runtime.
pub struct SchemaConversionError {
    path: String,
    message: String,
    /// The `(table, column)` a policy named that the table doesn't have.
    unknown_column: Option<(String, String)>,
    /// The rule refused, as `(table, slot)` (`slot` as in
    /// `policies.select.using`): the table whose policy it is, whichever
    /// tables its conditions read. Boxed to keep the error small.
    rule: Option<Box<(String, String)>>,
}

impl SchemaConversionError {
    pub(crate) fn new(path: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            message: message.into(),
            unknown_column: None,
            rule: None,
        }
    }

    /// The refusal, without its path.
    pub fn message(&self) -> &str {
        &self.message
    }

    /// The `(table, slot)` of the policy refused, when a policy was:
    /// `("profiles", "select.using")`.
    pub fn rule(&self) -> Option<(&str, &str)> {
        self.rule
            .as_deref()
            .map(|(table, slot)| (table.as_str(), slot.as_str()))
    }

    /// The `(table, column)` of a policy that names a column its table
    /// doesn't have, when that is why the schema was refused.
    pub fn unknown_column(&self) -> Option<(&str, &str)> {
        self.unknown_column
            .as_ref()
            .map(|(table, column)| (table.as_str(), column.as_str()))
    }
}

/// The error for a policy refused with `query_error`: remembers an unknown
/// column, so callers can explain it without reading the message.
fn refused_policy(
    path: String,
    message: String,
    query_error: &crate::query::QueryError,
) -> SchemaConversionError {
    let mut error = err(path, message);
    if let crate::query::QueryError::UnknownColumn { table, column } = query_error {
        error.unknown_column = Some((table.clone(), column.clone()));
    }
    error
}

impl fmt::Display for SchemaConversionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.path, self.message)
    }
}

impl std::error::Error for SchemaConversionError {}

/// Validate both readable artifacts and engine schemas submitted directly.
pub fn validate_sharding(schema: &Schema, path: &str) -> Result<(), SchemaConversionError> {
    for (name, table) in schema {
        if let Some(ShardingRule::Routed { column, root }) = &table.sharding {
            let path = format!("{path}.{}.sharding", name.as_str());
            if !matches!(
                schema
                    .get(&TableName::from(root.as_str()))
                    .and_then(|t| t.sharding.as_ref()),
                Some(ShardingRule::Root)
            ) {
                return Err(err(&path, format!("`{root}` must be declared as a root")));
            }
            if table
                .columns
                .routing_target(column)
                .is_none_or(|target| target.as_str() != root)
            {
                return Err(err(
                    &path,
                    format!("`{column}` must be a non-null UUID reference to `{root}`"),
                ));
            }
        }
    }
    Ok(())
}

pub fn convert_public_schema(schema: &Schema) -> Result<JazzSchema, SchemaConversionError> {
    validate_sharding(schema, "$")?;
    let mut converted = schema
        .iter()
        .map(|(name, table)| convert_table(schema, name, table))
        .collect::<Result<Vec<_>, _>>()?;
    coerce_typed_literals(schema, &mut converted);
    validate_converted_schema(&converted)?;
    validate_negated_exists(schema, &converted)?;
    validate_history_rules(schema, &converted)?;
    Ok(JazzSchema::from_runtime(
        schema.clone(),
        RuntimeSchema { tables: converted },
    ))
}

/// Refuse declared JSON Schemas that use a feature the browser runtime
/// cannot evaluate, so every runtime enforces a deployed schema alike (see
/// `json_schema_support`). Deployments (and the `validateSchema` binding) run
/// it next to [`check_deployable_policies`]; opening a store does not.
pub fn check_deployable_json_schemas(schema: &Schema) -> Result<(), SchemaConversionError> {
    for (name, table) in schema {
        for column in &table.columns.columns {
            crate::model::public_schema::check_supported_json_schemas(
                &column.column_type,
                column.name.as_str(),
            )
            .map_err(|message| column_err(name, column.name.as_str(), message))?;
        }
    }
    Ok(())
}

/// Refuse what a deployment may not introduce, beyond what
/// [`convert_public_schema`] checks. Deployments and `jazz-tools validate`
/// run it; opening a store does not, so a catalogue that already holds such
/// a policy still opens and serves as before.
///
/// An `Exists` nested inside another `Exists` that refers to
/// `__jazz_outer_row` is refused: the engine does not agree which row that
/// names (the SQL compiler reads the enclosing `exists`'s row, validation
/// and sync the row under check), so the form is not supported until that
/// is settled.
///
/// An `InheritsFrom` whose candidate's policy for its operation reaches
/// another `InheritsFrom` (directly, through an inherited policy, or the
/// same node naming its own table) is refused: the SQL compiler follows one
/// level only, so every check of it would fail. An `InheritsFrom` a read
/// (`select`) policy reaches is refused too: Jazz derives the node
/// for write policies only, and no sync support ships for it.
///
/// An `InsertedByThisTransaction` is refused unless it is inside an `Exists`
/// of an insert or update `WITH CHECK`, with no `NOT` above it outside an
/// `Exists`: everywhere else it is false, so under a
/// `NOT` it would hold for every row. A policy that inherits one (through
/// `Inherits`, `InheritsReferencing` or `InheritsFrom`) is held to the same
/// placement.
///
/// An `InheritsFrom` whose `table_column` or `id_column` is an array or
/// row column is refused:
/// an address names one row, and a row listing several would inherit from
/// any one of them.
///
/// A policy comparing `session.authMode` with `"local-first"` is refused:
/// device accounts are `"device-account"` since the rename, and such a
/// policy would quietly never match. One already published fails closed when
/// it is compiled (see `jazz_db::compile`).
///
/// A relation policy's unsupported shapes (output steps, query parameters,
/// malformed union labels) are the schema compile's to refuse, which
/// `jazz-tools validate`, the dev server and a deployment all run.
pub fn check_deployable_policies(schema: &Schema) -> Result<(), SchemaConversionError> {
    for (name, table) in schema {
        let slots = [
            ("select.using", table.policies.select.using.as_ref()),
            (
                "insert.with_check",
                table.policies.insert.with_check.as_ref(),
            ),
            ("update.using", table.policies.update.using.as_ref()),
            (
                "update.with_check",
                table.policies.update.with_check.as_ref(),
            ),
            ("delete.using", table.policies.delete.using.as_ref()),
        ];
        let policy_path = |slot| format!("$.{}.policies.{slot}", name.as_str());
        check_history_rule(name, table)?;
        let history_rule = match &table.policies.history {
            crate::model::public_schema::HistoryPolicy::Rule(rule) => Some(rule),
            _ => None,
        };
        // History is never a condition of a permission, and the history
        // helpers mean nothing outside a history rule (SPEC 7.6).
        for (slot, expr) in slots
            .iter()
            .map(|(slot, expr)| (*slot, *expr))
            .chain(std::iter::once(("history", history_rule)))
        {
            let Some(expr) = expr else {
                continue;
            };
            walk_policy(
                schema,
                Some(table),
                expr,
                &policy_path(slot),
                Placement {
                    with_check: false,
                    in_exists: false,
                    negated: false,
                },
                &|_, expr, path, _| {
                    match expr {
                        PolicyExpr::Exists { table, .. }
                            if crate::schema::history::is_history_table(table) =>
                        {
                            return Err(err(
                                path,
                                format!(
                                    "a policy cannot read `{table}`: history is never a \
                                     condition of a permission"
                                ),
                            ));
                        }
                        PolicyExpr::SelfRead | PolicyExpr::AtVersion(_) if slot != "history" => {
                            return Err(err(path, HISTORY_ONLY_NODES));
                        }
                        _ => {}
                    }
                    Ok(true)
                },
            )?;
        }
        let placement = Placement {
            with_check: false,
            in_exists: false,
            negated: false,
        };
        if !crate::schema::is_system_table(name.as_str()) {
            for (slot, expr) in slots {
                if let Some(expr) = expr {
                    walk_policy(
                        schema,
                        Some(table),
                        expr,
                        &policy_path(slot),
                        placement,
                        &|_, expr, path, _| {
                            refuse_system_only_node(expr, path)?;
                            Ok(true)
                        },
                    )?;
                }
            }
        }
        // The one read-side `InheritsFrom`: the merge-resolutions table's
        // read rule, a row readable iff its target row is (E2EE R19). Jazz
        // derives it, compiles it in SQL and ships its rows with their
        // target rows, never through a replica's own policy check.
        let merge_read = name.as_str() == crate::schema::MERGE_RESOLUTIONS_TABLE
            && matches!(
                table.policies.select.using.as_ref(),
                Some(PolicyExpr::InheritsFrom {
                    branch_column: Some(_),
                    ..
                })
            );
        if let Some(read) = table.policies.select.using.as_ref().filter(|_| !merge_read) {
            walk_policy(
                schema,
                Some(table),
                read,
                &policy_path("select.using"),
                placement,
                &|table, expr, path, _| {
                    if matches!(
                        expr,
                        PolicyExpr::And(_) | PolicyExpr::Or(_) | PolicyExpr::Not(_)
                    ) {
                        return Ok(true);
                    }
                    if table.is_some_and(|table| {
                        reaches_policy_node(
                            schema,
                            table,
                            expr,
                            &mut Vec::new(),
                            SearchedNode::InheritsFrom,
                        )
                    }) {
                        return Err(err(
                            path,
                            "`InheritsFrom` is not supported in a read policy: Jazz derives it for write \
                         policies only, and no sync support ships for it",
                        ));
                    }
                    // The reachability check already looked through any Exists here.
                    Ok(false)
                },
            )?;
        }
        for (slot, expr) in slots {
            let Some(expr) = expr else {
                continue;
            };
            let path = policy_path(slot);
            if let Some(message) = expr.removed_auth_mode_error() {
                return Err(err(path, message));
            }
            let placement = Placement {
                with_check: matches!(slot, "insert.with_check" | "update.with_check"),
                ..placement
            };
            // Keep the refusal order independent of where each shape appears.
            let walk = |check: &dyn Fn(
                Option<&TableSchema>,
                &PolicyExpr,
                &str,
                Placement,
            ) -> Result<(), SchemaConversionError>| {
                walk_policy(
                    schema,
                    Some(table),
                    expr,
                    &path,
                    placement,
                    &|table, expr, path, placement| {
                        check(table, expr, path, placement)?;
                        Ok(true)
                    },
                )
            };
            walk(&refuse_nested_outer_row)?;
            walk(&|_, expr, path, _| refuse_nested_inherits_from(schema, expr, path))?;
            walk(&|table, expr, path, placement| {
                refuse_misplaced_inserted(schema, table, expr, path, placement)
            })?;
            walk(&|table, expr, path, _| refuse_non_scalar_addresses(table, expr, path))?;
        }
    }
    Ok(())
}

/// The refusal for a history-rule node outside a history rule.
const HISTORY_ONLY_NODES: &str = "hasCurrentAccess(), hasHistoricalAccess(), `now` and `past` are \
     only allowed in a table's readHistory rule";

/// `rule`, a history rule, with `hasCurrentAccess()` as `true` and each
/// `past` as the condition it wraps: what its conditions read.
fn history_rule_conditions(rule: &PolicyExpr) -> PolicyExpr {
    match rule {
        PolicyExpr::SelfRead => PolicyExpr::True,
        PolicyExpr::AtVersion(inner) => history_rule_conditions(inner),
        PolicyExpr::And(parts) => {
            PolicyExpr::And(parts.iter().map(history_rule_conditions).collect())
        }
        PolicyExpr::Or(parts) => {
            PolicyExpr::Or(parts.iter().map(history_rule_conditions).collect())
        }
        PolicyExpr::Not(inner) => PolicyExpr::Not(Box::new(history_rule_conditions(inner))),
        other => other.clone(),
    }
}

/// Whether every way `rule` can pass checks current state (SPEC 7.6):
/// `hasCurrentAccess()` and any condition but literal `true` do; `past`
/// does not; `allOf` does when any part does, `anyOf` when every part does.
pub fn history_rule_requires_now(rule: &PolicyExpr) -> bool {
    match rule {
        PolicyExpr::True | PolicyExpr::AtVersion(_) => false,
        PolicyExpr::And(parts) => parts.iter().any(history_rule_requires_now),
        PolicyExpr::Or(parts) => !parts.is_empty() && parts.iter().all(history_rule_requires_now),
        _ => true,
    }
}

/// Whether `expr` holds a history-rule node (`SelfRead` or `AtVersion`).
fn has_history_node(expr: &PolicyExpr) -> bool {
    match expr {
        PolicyExpr::SelfRead | PolicyExpr::AtVersion(_) => true,
        PolicyExpr::And(parts) | PolicyExpr::Or(parts) => parts.iter().any(has_history_node),
        PolicyExpr::Not(inner) => has_history_node(inner),
        PolicyExpr::Exists { condition, .. } => has_history_node(condition),
        _ => false,
    }
}

/// The deployment checks of `table`'s history rule (SPEC 7.6): it needs a
/// current-state check on every way it can pass, a `past` holds no other
/// `past` and no `hasCurrentAccess()` but its own (`hasHistoricalAccess()`),
/// and neither helper is negated or used inside an `exists`.
fn check_history_rule(name: &TableName, table: &TableSchema) -> Result<(), SchemaConversionError> {
    let crate::model::public_schema::HistoryPolicy::Rule(rule) = &table.policies.history else {
        return Ok(());
    };
    check_history_rule_expr(rule, &format!("$.{}.policies.history", name.as_str()))
}

/// [`check_history_rule`] of one rule, reported at `path`. The permissions
/// file's loader runs it too, so `jazz-tools generate` refuses what deploy
/// would.
pub fn check_history_rule_expr(rule: &PolicyExpr, path: &str) -> Result<(), SchemaConversionError> {
    fn walk(expr: &PolicyExpr, path: &str, in_past: bool) -> Result<(), SchemaConversionError> {
        match expr {
            PolicyExpr::And(parts) | PolicyExpr::Or(parts) => {
                let kind = if matches!(expr, PolicyExpr::And(_)) {
                    "And"
                } else {
                    "Or"
                };
                for (index, part) in parts.iter().enumerate() {
                    walk(part, &format!("{path}.{kind}[{index}]"), in_past)?;
                }
                Ok(())
            }
            PolicyExpr::Not(inner) if has_history_node(inner) => Err(err(
                path,
                "`not` cannot wrap hasCurrentAccess(), hasHistoricalAccess() or `past` in a \
                 readHistory rule",
            )),
            PolicyExpr::Exists { condition, .. } if has_history_node(condition) => Err(err(
                path,
                "an `exists` in a readHistory rule cannot hold hasCurrentAccess(), \
                 hasHistoricalAccess() or `past`",
            )),
            PolicyExpr::AtVersion(inner) if in_past => Err(err(
                path,
                "`past` cannot hold another `past` or hasHistoricalAccess(): it already means \
                 the version's own time",
            )),
            PolicyExpr::AtVersion(inner) if **inner == PolicyExpr::SelfRead => Ok(()),
            PolicyExpr::AtVersion(inner) => walk(inner, &format!("{path}.AtVersion"), true),
            PolicyExpr::SelfRead if in_past => Err(err(
                path,
                "`past` cannot hold hasCurrentAccess(): use hasHistoricalAccess() for the read \
                 policy at the version's time",
            )),
            _ => Ok(()),
        }
    }
    walk(rule, path, false)?;
    if !history_rule_requires_now(rule) {
        return Err(err(
            path,
            "a readHistory rule must check current access on every way it can pass, so losing \
             what that check requires hides the history at once: add hasCurrentAccess() or a \
             `now` condition (for example allOf(hasCurrentAccess(), hasHistoricalAccess())). To read \
             history without current access (an audit), read it from your backend",
        ));
    }
    Ok(())
}

/// Visit a policy before its children. A visitor can skip descent with
/// `Ok(false)`. A missing table still allows checks that need only the syntax.
fn walk_policy(
    schema: &Schema,
    table: Option<&TableSchema>,
    expr: &PolicyExpr,
    path: &str,
    placement: Placement,
    visit: &impl Fn(
        Option<&TableSchema>,
        &PolicyExpr,
        &str,
        Placement,
    ) -> Result<bool, SchemaConversionError>,
) -> Result<(), SchemaConversionError> {
    if !visit(table, expr, path, placement)? {
        return Ok(());
    }
    match expr {
        PolicyExpr::And(parts) | PolicyExpr::Or(parts) => {
            let kind = if matches!(expr, PolicyExpr::And(_)) {
                "And"
            } else {
                "Or"
            };
            for (index, part) in parts.iter().enumerate() {
                walk_policy(
                    schema,
                    table,
                    part,
                    &format!("{path}.{kind}[{index}]"),
                    placement,
                    visit,
                )?;
            }
        }
        PolicyExpr::AtVersion(inner) => walk_policy(
            schema,
            table,
            inner,
            &format!("{path}.AtVersion"),
            placement,
            visit,
        )?,
        PolicyExpr::Not(inner) => walk_policy(
            schema,
            table,
            inner,
            &format!("{path}.Not"),
            Placement {
                negated: placement.negated || !placement.in_exists,
                ..placement
            },
            visit,
        )?,
        PolicyExpr::Exists {
            table: name,
            condition,
        } => walk_policy(
            schema,
            table.and_then(|_| schema.get(&TableName::new(name.clone()))),
            condition,
            &format!("{path}.Exists.condition"),
            Placement {
                in_exists: true,
                ..placement
            },
            visit,
        )?,
        _ => {}
    }
    Ok(())
}

fn refuse_system_only_node(expr: &PolicyExpr, path: &str) -> Result<(), SchemaConversionError> {
    let node = match expr {
        PolicyExpr::InheritsFrom { .. } => "InheritsFrom",
        PolicyExpr::InsertedByThisTransaction => "InsertedByThisTransaction",
        _ => return Ok(()),
    };
    Err(err(
        path,
        format!(
            "`{node}` is for Jazz's system tables only; an app table's policy reaches \
             other rows through references (`allowedTo`) and `exists`"
        ),
    ))
}

fn refuse_nested_inherits_from(
    schema: &Schema,
    expr: &PolicyExpr,
    path: &str,
) -> Result<(), SchemaConversionError> {
    let PolicyExpr::InheritsFrom {
        operation, tables, ..
    } = expr
    else {
        return Ok(());
    };
    for candidate in tables {
        let Some(target) = schema.get(&TableName::new(candidate.clone())) else {
            continue;
        };
        let mut seen = Vec::new();
        if target
            .policies
            .inherited_clauses(*operation)
            .into_iter()
            .flatten()
            .any(|clause| {
                reaches_policy_node(
                    schema,
                    target,
                    clause,
                    &mut seen,
                    SearchedNode::InheritsFrom,
                )
            })
        {
            return Err(err(
                format!("{path}.InheritsFrom"),
                format!(
                    "an `InheritsFrom` whose candidate `{candidate}`'s {operation:?} \
                     policy has an `InheritsFrom` of its own is not supported: an \
                     `InheritsFrom` reaches one level of rows"
                ),
            ));
        }
    }
    Ok(())
}

fn refuse_non_scalar_addresses(
    table: Option<&TableSchema>,
    expr: &PolicyExpr,
    path: &str,
) -> Result<(), SchemaConversionError> {
    let (
        Some(table),
        PolicyExpr::InheritsFrom {
            table_column,
            id_column,
            ..
        },
    ) = (table, expr)
    else {
        return Ok(());
    };
    for (field, column) in [("table_column", table_column), ("id_column", id_column)] {
        let Some(descriptor) = table
            .columns
            .columns
            .iter()
            .find(|descriptor| descriptor.name.as_str() == column)
        else {
            continue;
        };
        if matches!(
            descriptor.column_type,
            ColumnType::Array { .. } | ColumnType::Row { .. }
        ) {
            return Err(err(
                format!("{path}.InheritsFrom.{field}"),
                format!(
                    "an `InheritsFrom` {field} must be a scalar column, but `{column}` \
                     is not: an address names one row, and a column listing several \
                     would inherit from any one of them"
                ),
            ));
        }
    }
    Ok(())
}

/// Where a policy part sits, for checks inside `Exists` and under `Not`.
#[derive(Clone, Copy)]
struct Placement {
    /// In an insert or update `WITH CHECK`.
    with_check: bool,
    /// Inside an `Exists` condition.
    in_exists: bool,
    /// Under a `NOT` that is outside every `Exists`.
    negated: bool,
}

const MISPLACED_INSERTED: &str = "`InsertedByThisTransaction` is supported only inside an \
     `exists` of an insert or update WITH CHECK, and not under a `NOT` outside that `exists`: \
     anywhere else it is always false, so under a `NOT` it would hold for every row";

fn refuse_misplaced_inserted(
    schema: &Schema,
    table: Option<&TableSchema>,
    expr: &PolicyExpr,
    path: &str,
    placement: Placement,
) -> Result<(), SchemaConversionError> {
    let Some(table) = table else {
        return Ok(());
    };
    let admits_inherited = placement.with_check && !placement.negated;
    match expr {
        PolicyExpr::InsertedByThisTransaction if !(admits_inherited && placement.in_exists) => {
            Err(err(
                format!("{path}.InsertedByThisTransaction"),
                MISPLACED_INSERTED,
            ))
        }
        PolicyExpr::Inherits { .. }
        | PolicyExpr::InheritsReferencing { .. }
        | PolicyExpr::InheritsFrom { .. }
            if !admits_inherited
                && reaches_policy_node(
                    schema,
                    table,
                    expr,
                    &mut Vec::new(),
                    SearchedNode::InsertedByThisTransaction,
                ) =>
        {
            Err(err(path, MISPLACED_INSERTED))
        }
        _ => Ok(()),
    }
}

#[derive(Clone, Copy)]
enum SearchedNode {
    InheritsFrom,
    InsertedByThisTransaction,
}

/// Search the policy and the policies it inherits. The seen set breaks cycles
/// between inherited policies without skipping other clauses of the operation.
fn reaches_policy_node(
    schema: &Schema,
    table: &TableSchema,
    expr: &PolicyExpr,
    seen: &mut Vec<(TableName, Operation)>,
    node: SearchedNode,
) -> bool {
    let inherited = |name: &TableName, operation: Operation, seen: &mut Vec<_>| {
        if seen.contains(&(*name, operation)) {
            return false;
        }
        seen.push((*name, operation));
        schema.get(name).is_some_and(|parent| {
            // The InheritsFrom search follows ordinary inheritance, which
            // selects one update clause. The inserted-node check inspects both.
            let [first, second] = parent.policies.inherited_clauses(operation);
            let clauses = match node {
                SearchedNode::InheritsFrom => [first.or(second), None],
                SearchedNode::InsertedByThisTransaction => [first, second],
            };
            clauses
                .into_iter()
                .flatten()
                .any(|policy| reaches_policy_node(schema, parent, policy, seen, node))
        })
    };
    match expr {
        PolicyExpr::InsertedByThisTransaction => {
            matches!(node, SearchedNode::InsertedByThisTransaction)
        }
        PolicyExpr::And(parts) | PolicyExpr::Or(parts) => parts
            .iter()
            .any(|part| reaches_policy_node(schema, table, part, seen, node)),
        PolicyExpr::Not(inner) => reaches_policy_node(schema, table, inner, seen, node),
        PolicyExpr::Exists {
            table: exists,
            condition,
        } => schema
            .get(&TableName::new(exists.clone()))
            .is_some_and(|exists| reaches_policy_node(schema, exists, condition, seen, node)),
        PolicyExpr::Inherits {
            operation,
            via_column,
            ..
        } => table
            .columns
            .columns
            .iter()
            .find(|column| column.name.as_str() == via_column)
            .and_then(|column| column.references.as_ref())
            .is_some_and(|parent| inherited(parent, *operation, seen)),
        PolicyExpr::InheritsReferencing {
            operation,
            source_table,
            ..
        } => inherited(&TableName::new(source_table.clone()), *operation, seen),
        PolicyExpr::InheritsFrom {
            operation, tables, ..
        } => {
            matches!(node, SearchedNode::InheritsFrom)
                || tables.iter().any(|candidate| {
                    inherited(&TableName::new(candidate.clone()), *operation, seen)
                })
        }
        _ => false,
    }
}

/// The outer-row column `expr` refers to, if any (inside nested `Exists`
/// conditions too).
fn outer_row_reference(expr: &PolicyExpr) -> Option<String> {
    let outer = |path: &[String]| {
        (path.first().map(String::as_str) == Some(OUTER_ROW))
            .then(|| path.get(1).cloned().unwrap_or_default())
    };
    let value = |value: &PolicyValue| match value {
        PolicyValue::SessionRef(path) => outer(path),
        PolicyValue::Literal(_) | PolicyValue::TableIdentity { .. } => None,
    };
    match expr {
        PolicyExpr::Cmp { value: v, .. } | PolicyExpr::Contains { value: v, .. } => value(v),
        PolicyExpr::InList { values, .. } => values.iter().find_map(value),
        PolicyExpr::In { session_path, .. } => outer(session_path),
        PolicyExpr::SessionCmp { path, .. }
        | PolicyExpr::SessionIsNull { path }
        | PolicyExpr::SessionIsNotNull { path }
        | PolicyExpr::SessionContains { path, .. }
        | PolicyExpr::SessionInList { path, .. } => outer(path),
        PolicyExpr::And(parts) | PolicyExpr::Or(parts) => {
            parts.iter().find_map(outer_row_reference)
        }
        PolicyExpr::Not(inner) => outer_row_reference(inner),
        PolicyExpr::Exists { condition, .. } => outer_row_reference(condition),
        _ => None,
    }
}

const OUTER_ROW: &str = "__jazz_outer_row";

/// The rule [`check_deployable_policies`] enforces, as users read it: the
/// `jazz.permissions.json` writer refuses the same shape with this text.
pub const NESTED_OUTER_ROW: &str = "not supported in policies yet: an `exists` inside another \
     `exists` can't refer to the checked row's columns";

fn refuse_nested_outer_row(
    _: Option<&TableSchema>,
    expr: &PolicyExpr,
    path: &str,
    placement: Placement,
) -> Result<(), SchemaConversionError> {
    if placement.in_exists
        && let PolicyExpr::Exists { table, condition } = expr
        && let Some(column) = outer_row_reference(condition)
    {
        return Err(err(
            format!("{path}.Exists"),
            format!(
                "{NESTED_OUTER_ROW} (this `exists` over `{table}` refers to \
                 `{OUTER_ROW}.{column}`). Correlate with the outer `exists`'s row \
                 through a relation instead (`ExistsRel`, e.g. \
                 `policy.<table>.where(...).hopTo(...)`), or move the condition onto \
                 the outermost `exists`"
            ),
        ));
    }
    Ok(())
}

/// Decode and compile the public JSON schema used by native bindings.
pub fn decode_public_schema_json(bytes: &[u8]) -> Result<JazzSchema, String> {
    let schema: Schema =
        serde_json::from_slice(bytes).map_err(|error| format!("decode public schema: {error}"))?;
    convert_public_schema(&schema).map_err(|error| format!("compile public schema: {error}"))
}

fn validate_converted_schema(tables: &[CoreTableSchema]) -> Result<(), SchemaConversionError> {
    let schema = RuntimeSchema {
        tables: tables.to_vec(),
    };
    validate_converted_references(tables)?;

    let mut branch_column_types = BTreeMap::<String, StorageColumnType>::new();
    for table in tables {
        let mut bound = std::collections::BTreeSet::new();
        for branch_column in &table.branch_by {
            let column = table
                .columns
                .iter()
                .find(|column| column.name == *branch_column)
                .ok_or_else(|| {
                    err(
                        format!("$.{}.branchBy", table.name),
                        format!("unknown branch column {branch_column:?}"),
                    )
                })?;
            if !bound.insert(branch_column) {
                return Err(err(
                    format!("$.{}.branchBy", table.name),
                    format!("branch column {branch_column:?} is listed more than once"),
                ));
            }
            if matches!(column.column_type, StorageColumnType::Nullable(_)) {
                return Err(err(
                    format!("$.{}.branchBy", table.name),
                    format!("branch column {branch_column:?} must be non-null"),
                ));
            }
            if !matches!(
                column.column_type,
                StorageColumnType::String
                    | StorageColumnType::Uuid
                    | StorageColumnType::U8
                    | StorageColumnType::U16
                    | StorageColumnType::U32
                    | StorageColumnType::U64
                    | StorageColumnType::I32
                    | StorageColumnType::I64
                    | StorageColumnType::EnumTag(_)
            ) {
                return Err(err(
                    format!("$.{}.branchBy", table.name),
                    "branch columns require string, UUID, stable enum, or fixed-width integer values",
                ));
            }
            if let Some(existing) =
                branch_column_types.insert(branch_column.clone(), column.column_type.clone())
                && existing != column.column_type
            {
                return Err(err(
                    format!("$.{}.branchBy", table.name),
                    format!(
                        "branch column {branch_column:?} must have the same type in every table"
                    ),
                ));
            }
        }
    }
    // Validating a policy against the schema hashes it for its version:
    // hash it once, not once per policy (a schema of many tables has
    // hundreds, and every shipped version is compiled on each open).
    let version = schema.version_id();
    for table in tables {
        if let Some(policy) = &table.read_policy {
            policy
                .validate_with_schema_version(&schema, version)
                .map_err(|error| {
                    refused_policy(
                        format!("$.{}.policies.select.using", table.name),
                        format!("read policy is invalid: {error}"),
                        &error,
                    )
                })?;
        }
        for (label, policy) in table.write_policies.iter() {
            policy
                .validate_with_schema_version(&schema, version)
                .map_err(|error| {
                    refused_policy(
                        format!("$.{}.policies.{label}", table.name),
                        format!("write policy is invalid: {error}"),
                        &error,
                    )
                })?;
        }
    }
    Ok(())
}

/// A history rule's conditions name columns and rows as a read policy
/// does: each is checked the same way, with `hasCurrentAccess()` and
/// `past` taken as the conditions they wrap (SPEC 7.6).
/// The lowered form leaves a negated table `exists` out (see
/// [`append_policy_clause`]), so the checks a positive `exists` gets there
/// (unknown columns, types, join shapes) are run here on the negated
/// operand, lowered on its own as if it stood alone.
fn validate_negated_exists(
    schema: &Schema,
    tables: &[CoreTableSchema],
) -> Result<(), SchemaConversionError> {
    fn operands<'p>(expr: &'p PolicyExpr, path: String, out: &mut Vec<(String, &'p PolicyExpr)>) {
        match expr {
            PolicyExpr::Not(inner) if policy_requires_branch(inner) && negatable(inner) => {
                // A `not` under it leaves its own operand out again.
                operands(inner, format!("{path}.Not"), out);
                out.push((format!("{path}.Not"), inner));
            }
            PolicyExpr::Not(inner) => operands(inner, format!("{path}.Not"), out),
            PolicyExpr::And(exprs) => {
                for (index, expr) in exprs.iter().enumerate() {
                    operands(expr, format!("{path}.And[{index}]"), out);
                }
            }
            PolicyExpr::Or(exprs) => {
                for (index, expr) in exprs.iter().enumerate() {
                    operands(expr, format!("{path}.Or[{index}]"), out);
                }
            }
            _ => {}
        }
    }
    let mut found = Vec::new();
    for (name, table) in schema {
        let slots = [
            ("select.using", table.policies.select.using.as_ref()),
            (
                "insert.with_check",
                table.policies.insert.with_check.as_ref(),
            ),
            ("update.using", table.policies.update.using.as_ref()),
            (
                "update.with_check",
                table.policies.update.with_check.as_ref(),
            ),
            ("delete.using", table.policies.delete.using.as_ref()),
        ];
        for (slot, policy) in slots {
            if let Some(policy) = policy {
                let mut list = Vec::new();
                operands(policy, String::new(), &mut list);
                found.extend(
                    list.into_iter()
                        .map(|(path, expr)| (name, table, slot, path, expr)),
                );
            }
        }
    }
    if found.is_empty() {
        return Ok(());
    }
    let runtime = RuntimeSchema {
        tables: tables.to_vec(),
    };
    let version = runtime.version_id();
    let column_types = typed_literal_targets(schema, tables);
    for (name, table, slot, path, expr) in found {
        let mut query =
            convert_policy(schema, table, name, &format!("policies.{slot}{path}"), expr)?;
        coerce_query_typed_literals(&mut query, &column_types);
        query
            .validate_with_schema_version(&runtime, version)
            .map_err(|error| {
                refused_policy(
                    format!("$.{}.policies.{slot}", name.as_str()),
                    if slot == "select.using" {
                        format!("read policy is invalid: {error}")
                    } else {
                        format!("write policy is invalid: {error}")
                    },
                    &error,
                )
            })?;
    }
    Ok(())
}

fn validate_history_rules(
    schema: &Schema,
    tables: &[CoreTableSchema],
) -> Result<(), SchemaConversionError> {
    let runtime = RuntimeSchema {
        tables: tables.to_vec(),
    };
    let mut version = None;
    for (name, table) in schema {
        let crate::model::public_schema::HistoryPolicy::Rule(rule) = &table.policies.history else {
            continue;
        };
        let conditions = history_rule_conditions(rule);
        let Some(policy) =
            convert_optional_policy(schema, table, name, "policies.history", Some(&conditions))?
        else {
            continue;
        };
        let version = *version.get_or_insert_with(|| runtime.version_id());
        policy
            .validate_with_schema_version(&runtime, version)
            .map_err(|error| {
                refused_policy(
                    format!("$.{}.policies.history", name.as_str()),
                    format!("readHistory rule is invalid: {error}"),
                    &error,
                )
            })?;
    }
    Ok(())
}

fn validate_converted_references(tables: &[CoreTableSchema]) -> Result<(), SchemaConversionError> {
    let table_names = tables
        .iter()
        .map(|table| table.name.as_str())
        .collect::<BTreeSet<_>>();

    for table in tables {
        for (column_name, target_table) in &table.references {
            let path = format!("$.{}.{}", table.name, column_name);
            if !table_names.contains(target_table.as_str()) {
                return Err(err(
                    path,
                    format!("reference target table '{target_table}' does not exist"),
                ));
            }

            let column_type = table
                .columns
                .iter()
                .find(|column| column.name == *column_name)
                .map(|column| &column.column_type)
                .ok_or_else(|| err(path.clone(), "reference source column is not declared"))?;
            if !is_uuid_reference_type(column_type) {
                return Err(err(
                    path,
                    "reference source column must use UUID or UUID[] type",
                ));
            }
        }
    }
    Ok(())
}

fn is_uuid_reference_type(column_type: &StorageColumnType) -> bool {
    match column_type {
        StorageColumnType::Nullable(inner) => is_uuid_reference_type(inner),
        StorageColumnType::Uuid => true,
        StorageColumnType::Array(inner) => matches!(inner.as_ref(), StorageColumnType::Uuid),
        _ => false,
    }
}

#[derive(Clone)]
enum TypedLiteralTarget {
    Core(StorageColumnType),
    PublicEnum,
}

/// Literal-coercion target of every column, by table then column name.
type ColumnTypes = BTreeMap<String, BTreeMap<String, TypedLiteralTarget>>;

fn column_target<'a>(
    column_types: &'a ColumnTypes,
    table: &str,
    column: &str,
) -> Option<&'a TypedLiteralTarget> {
    column_types.get(table)?.get(column)
}

fn coerce_typed_literals(schema: &Schema, tables: &mut [CoreTableSchema]) {
    let column_types = typed_literal_targets(schema, tables);
    for table in tables {
        if let Some(policy) = &mut table.read_policy {
            coerce_query_typed_literals(policy, &column_types);
        }
        coerce_optional_query_typed_literals(&mut table.write_policies.insert_check, &column_types);
        coerce_optional_query_typed_literals(&mut table.write_policies.update_using, &column_types);
        coerce_optional_query_typed_literals(&mut table.write_policies.update_check, &column_types);
        coerce_optional_query_typed_literals(&mut table.write_policies.delete_using, &column_types);
    }
}

/// What each column's typed literals coerce to (see [`coerce_typed_literals`]).
fn typed_literal_targets(schema: &Schema, tables: &[CoreTableSchema]) -> ColumnTypes {
    tables
        .iter()
        .map(|table| {
            let columns = table
                .columns
                .iter()
                .map(|column| {
                    let target = schema
                        .get(&TableName::from(table.name.clone()))
                        .and_then(|table_schema| table_schema.columns.column(&column.name))
                        .map(|public_column| match public_column.column_type {
                            ColumnType::Enum { .. } => TypedLiteralTarget::PublicEnum,
                            _ => TypedLiteralTarget::Core(column.column_type.clone()),
                        })
                        .unwrap_or_else(|| TypedLiteralTarget::Core(column.column_type.clone()));
                    (column.name.clone(), target)
                })
                .collect::<BTreeMap<_, _>>();
            (table.name.clone(), columns)
        })
        .collect::<BTreeMap<_, _>>()
}

fn coerce_optional_query_typed_literals(query: &mut Option<Query>, column_types: &ColumnTypes) {
    if let Some(query) = query {
        coerce_query_typed_literals(query, column_types);
    }
}

fn coerce_query_typed_literals(query: &mut Query, column_types: &ColumnTypes) {
    coerce_predicates_typed_literals(&query.table, &mut query.filters, column_types);
    for join in &mut query.joins {
        coerce_join_typed_literals(join, column_types);
    }
    coerce_reachable_typed_literals(&mut query.reachable, column_types);
    for branch in &mut query.policy_branches {
        coerce_predicates_typed_literals(&query.table, &mut branch.filters, column_types);
        for join in &mut branch.joins {
            coerce_join_typed_literals(join, column_types);
        }
        coerce_reachable_typed_literals(&mut branch.reachable, column_types);
    }
}

fn coerce_reachable_typed_literals(
    reachable: &mut [crate::query::ReachableVia],
    column_types: &ColumnTypes,
) {
    for reachable in reachable {
        coerce_predicates_typed_literals(
            &reachable.access_table,
            &mut reachable.access_filters,
            column_types,
        );
        coerce_predicates_typed_literals(
            &reachable.edge_table,
            &mut reachable.edge_filters,
            column_types,
        );
        if let Some(seed) = &mut reachable.seed {
            coerce_predicates_typed_literals(&seed.table, &mut seed.filters, column_types);
        }
    }
}

fn coerce_join_typed_literals(join: &mut JoinVia, column_types: &ColumnTypes) {
    coerce_predicates_typed_literals(&join.table, &mut join.filters, column_types);
    for nested in &mut join.nested_joins {
        coerce_join_typed_literals(nested, column_types);
    }
}

fn coerce_predicates_typed_literals(
    table: &str,
    predicates: &mut [Predicate],
    column_types: &ColumnTypes,
) {
    for predicate in predicates {
        coerce_predicate_typed_literals(table, predicate, column_types);
    }
}

fn coerce_predicate_typed_literals(
    table: &str,
    predicate: &mut Predicate,
    column_types: &ColumnTypes,
) {
    match predicate {
        Predicate::All(predicates) | Predicate::Any(predicates) => {
            coerce_predicates_typed_literals(table, predicates, column_types)
        }
        Predicate::Not(predicate) => {
            coerce_predicate_typed_literals(table, predicate, column_types)
        }
        Predicate::Eq(left, right)
        | Predicate::Ne(left, right)
        | Predicate::Lt(left, right)
        | Predicate::Lte(left, right)
        | Predicate::Gt(left, right)
        | Predicate::Gte(left, right) => {
            if coerce_operand_pair_typed_literal(table, left, right, column_types)
                || coerce_operand_pair_typed_literal(table, right, left, column_types)
            {
                *predicate = Predicate::Any(Vec::new());
            }
        }
        Predicate::In(left, values) => {
            values.retain_mut(|value| {
                !coerce_operand_pair_typed_literal(table, left, value, column_types)
            });
        }
        Predicate::Contains(left, right)
        | Predicate::StartsWith(left, right)
        | Predicate::EndsWith(left, right) => {
            if coerce_operand_pair_typed_literal(table, left, right, column_types)
                || coerce_operand_pair_typed_literal(table, right, left, column_types)
            {
                *predicate = Predicate::Any(Vec::new());
            }
        }
        Predicate::IsNull(_) | Predicate::Search(_) => {}
        Predicate::Removed(removed) => match *removed {},
    }
}

fn coerce_operand_pair_typed_literal(
    table: &str,
    column_operand: &Operand,
    literal_operand: &mut Operand,
    column_types: &ColumnTypes,
) -> bool {
    let Operand::Column(column) = column_operand else {
        return false;
    };
    if let Some(target) = column_type_for_operand(table, column, column_types)
        && let Operand::Literal(value) = literal_operand
    {
        *literal_operand = Operand::Literal(coerce_literal_for_target(value.clone(), &target));
    }
    if let Some(discriminant) =
        column_enum_literal_discriminant(table, column, literal_operand, column_types)
    {
        *literal_operand = Operand::Literal(RecordValue::EnumTag(discriminant));
        return false;
    }
    if column_is_enum(table, column, column_types) {
        return true;
    }
    if !column_is_string(table, column, column_types) {
        return false;
    }
    if let Operand::Literal(RecordValue::Uuid(uuid)) = literal_operand {
        *literal_operand = Operand::Literal(RecordValue::String(uuid.to_string()));
    }
    false
}

fn column_type_for_operand(
    table: &str,
    column: &str,
    column_types: &ColumnTypes,
) -> Option<TypedLiteralTarget> {
    if let Some(ty) = crate::ids::AuthorSubject::metadata_type(column) {
        return Some(TypedLiteralTarget::Core(ty.clone()));
    }
    match column {
        "id" => Some(TypedLiteralTarget::Core(StorageColumnType::Uuid)),
        "$createdAt" | "$updatedAt" | "$deletedAt" => {
            Some(TypedLiteralTarget::Core(StorageColumnType::U64))
        }
        _ => column_target(column_types, table, column).cloned(),
    }
}

fn coerce_literal_for_target(value: RecordValue, target: &TypedLiteralTarget) -> RecordValue {
    match target {
        TypedLiteralTarget::Core(column_type) => coerce_literal_for_column_type(value, column_type),
        TypedLiteralTarget::PublicEnum => match value {
            RecordValue::String(value) => uuid::Uuid::parse_str(&value)
                .map(RecordValue::Uuid)
                .unwrap_or(RecordValue::String(value)),
            value => value,
        },
    }
}

fn coerce_literal_for_column_type(
    value: RecordValue,
    column_type: &StorageColumnType,
) -> RecordValue {
    match (value, column_type) {
        (RecordValue::Uuid(value), StorageColumnType::String) => {
            RecordValue::String(value.to_string())
        }
        (RecordValue::String(value), StorageColumnType::Uuid) => uuid::Uuid::parse_str(&value)
            .map(RecordValue::Uuid)
            .unwrap_or(RecordValue::String(value)),
        (RecordValue::U64(value), StorageColumnType::I64) => i64::try_from(value)
            .map(RecordValue::I64)
            .unwrap_or(RecordValue::U64(value)),
        (RecordValue::U64(value), StorageColumnType::I32) => i32::try_from(value)
            .map(RecordValue::I32)
            .unwrap_or(RecordValue::U64(value)),
        (RecordValue::Nullable(Some(value)), StorageColumnType::Nullable(inner)) => {
            RecordValue::Nullable(Some(Box::new(coerce_literal_for_column_type(
                *value, inner,
            ))))
        }
        (RecordValue::Array(values), StorageColumnType::Array(inner)) => RecordValue::Array(
            values
                .into_iter()
                .map(|value| coerce_literal_for_column_type(value, inner))
                .collect(),
        ),
        (RecordValue::Tuple(values), StorageColumnType::Tuple(types))
            if values.len() == types.len() =>
        {
            RecordValue::Tuple(
                values
                    .into_iter()
                    .zip(types)
                    .map(|(value, column_type)| coerce_literal_for_column_type(value, column_type))
                    .collect(),
            )
        }
        (RecordValue::Nullable(Some(value)), column_type) => RecordValue::Nullable(Some(Box::new(
            coerce_literal_for_column_type(*value, column_type),
        ))),
        (value, StorageColumnType::Nullable(inner)) => coerce_literal_for_column_type(value, inner),
        (value, _) => value,
    }
}

fn column_enum_literal_discriminant(
    table: &str,
    column: &str,
    literal_operand: &Operand,
    column_types: &ColumnTypes,
) -> Option<u8> {
    let Operand::Literal(RecordValue::String(value)) = literal_operand else {
        return None;
    };
    column_enum_schema(table, column, column_types)
        .and_then(|schema| schema.discriminant(value).ok())
}

fn column_is_enum(table: &str, column: &str, column_types: &ColumnTypes) -> bool {
    column_enum_schema(table, column, column_types).is_some()
}

fn column_enum_schema<'a>(
    table: &str,
    column: &str,
    column_types: &'a ColumnTypes,
) -> Option<&'a ScalarEnumSchema> {
    let TypedLiteralTarget::Core(column_type) = column_target(column_types, table, column)? else {
        return None;
    };
    column_type_enum_schema(column_type)
}

fn column_type_enum_schema(column_type: &StorageColumnType) -> Option<&ScalarEnumSchema> {
    match column_type {
        StorageColumnType::EnumTag(schema) => Some(schema),
        StorageColumnType::Nullable(inner) => column_type_enum_schema(inner),
        _ => None,
    }
}

fn column_is_string(table: &str, column: &str, column_types: &ColumnTypes) -> bool {
    matches!(
        column_target(column_types, table, column),
        Some(TypedLiteralTarget::Core(column_type)) if column_type_is_string(column_type)
    )
}

fn column_type_is_string(column_type: &StorageColumnType) -> bool {
    match column_type {
        StorageColumnType::String => true,
        StorageColumnType::Nullable(inner) => column_type_is_string(inner),
        _ => false,
    }
}

fn convert_table(
    schema: &Schema,
    name: &TableName,
    table: &TableSchema,
) -> Result<CoreTableSchema, SchemaConversionError> {
    if crate::schema::history::is_history_table(&name.as_str()) {
        return Err(err(
            format!("$.{}", name.as_str()),
            "table names starting with \"history.\" are reserved for virtual history relations",
        ));
    }
    let mut references = BTreeMap::new();
    let mut columns = Vec::with_capacity(table.columns.columns.len());
    let mut merge_strategies = BTreeMap::new();
    let mut merge_fns = BTreeMap::new();
    let mut column_names = BTreeSet::new();
    for column in &table.columns.columns {
        if column.name.as_str() == "id" {
            return Err(err(
                format!("$.{}.columns.id", name.as_str()),
                "column name \"id\" is reserved for the automatically generated UUID row ID",
            ));
        }
        if column.name.as_str() != "id" && RESERVED_ROW_COLUMNS.contains(&column.name.as_str()) {
            return Err(err(
                format!("$.{}.columns.{}", name.as_str(), column.name.as_str()),
                "column name is reserved for the store's own row columns",
            ));
        }
        if column
            .name
            .as_str()
            .starts_with(RESERVED_AGGREGATE_OUTPUT_PREFIX)
        {
            return Err(err(
                format!("$.{}.columns.{}", name.as_str(), column.name.as_str()),
                "column name uses the reserved aggregate-output namespace",
            ));
        }
        if column.name.as_str().starts_with('$') {
            return Err(err(
                format!("$.{}.columns.{}", name.as_str(), column.name.as_str()),
                "column names starting with \"$\" are reserved for magic columns",
            ));
        }
        let converted = convert_column(name, column)?;
        column
            .validate_merge_strategy()
            .map_err(|message| column_err(name, column.name.as_str(), message))?;
        let strategy = column
            .merge_strategy
            .map(|strategy| convert_merge_strategy(name, column, strategy))
            .transpose()?;
        if !column_names.insert(column.name.as_str()) {
            return Err(err(
                format!("$.{}.columns.{}", name.as_str(), column.name.as_str()),
                "duplicate column name",
            ));
        }
        if let Some(reference) = &column.references {
            references.insert(
                column.name.as_str().to_owned(),
                reference.as_str().to_owned(),
            );
        }
        if let Some(strategy) = strategy {
            merge_strategies.insert(column.name.as_str().to_owned(), strategy);
        }
        if let Some(version) = crate::model::public_api::types::normalized_merge_fn(column.merge_fn)
        {
            merge_fns.insert(column.name.as_str().to_owned(), version);
        }
        columns.push(converted);
    }

    let mut converted = CoreTableSchema::new(name.as_str(), columns);
    converted.sharding = table.sharding.clone();
    converted.branch_by = table
        .branch_by
        .iter()
        .map(|column| column.as_str().to_owned())
        .collect();
    converted.references = references;
    converted.indexed_columns = table
        .indexed_columns
        .as_ref()
        .map(|columns| {
            columns
                .iter()
                .map(|column| column.as_str().to_owned())
                .collect()
        })
        .unwrap_or_default();
    // A B-tree index orders values; a vector has no useful order (search
    // it through a `vector` index instead).
    for column in table.indexed_columns.iter().flatten() {
        if table
            .columns
            .column(column.as_str())
            .is_some_and(|descriptor| matches!(descriptor.column_type, ColumnType::Vector { .. }))
        {
            return Err(err(
                format!("$.{}.indexed_columns.{}", name.as_str(), column.as_str()),
                "a vector column has no B-tree index; declare a `vector` index to search it",
            ));
        }
    }
    for (index, group) in table.composite_indexes.iter().enumerate() {
        if group.len() < 2 {
            return Err(err(
                format!("$.{}.composite_indexes.{index}", name.as_str()),
                "a composite index needs at least two columns",
            ));
        }
        let mut seen = BTreeSet::new();
        for column in group {
            let column_name = column.as_str();
            // Provenance timestamps are stored on every row, so they can
            // order an index too (e.g. a chat's messages by `$createdAt`).
            let declared = column_names.contains(column_name)
                || matches!(column_name, "$createdAt" | "$updatedAt");
            if !declared || !seen.insert(column_name) {
                return Err(err(
                    format!("$.{}.composite_indexes.{index}", name.as_str()),
                    "composite index columns must be distinct declared columns or provenance timestamps",
                ));
            }
            if table.columns.column(column_name).is_some_and(|descriptor| {
                matches!(
                    descriptor.column_type,
                    ColumnType::Bytea
                        | ColumnType::Vector { .. }
                        | ColumnType::Point
                        | ColumnType::Array { .. }
                        | ColumnType::Row { .. }
                        | ColumnType::LegacyEnumPayload { .. }
                )
            }) {
                return Err(err(
                    format!("$.{}.composite_indexes.{index}", name.as_str()),
                    "composite index columns must have ordered scalar values",
                ));
            }
        }
        // Duplicate declarations would hash and serialize twice while the
        // runtime keeps one index; reject them rather than alias two
        // schema identities to one physical layout.
        if !converted.composite_indexes.insert(
            group
                .iter()
                .map(|column| column.as_str().to_owned())
                .collect(),
        ) {
            return Err(err(
                format!("$.{}.composite_indexes.{index}", name.as_str()),
                "duplicate composite index",
            ));
        }
    }
    converted.merge_strategies = merge_strategies;
    converted.merge_fns = merge_fns;
    converted.history = table.history;
    if table.history == HistoryRetention::Latest {
        validate_latest_only(name, table)?;
    }
    converted.specialised_indexes = validate_specialised_indexes(name, table)?;
    converted.read_policy = convert_optional_policy(
        schema,
        table,
        name,
        "policies.select.using",
        table.policies.select.using.as_ref(),
    )?;
    let update_using = convert_optional_policy(
        schema,
        table,
        name,
        "policies.update.using",
        table.policies.update.using.as_ref(),
    )?;
    let delete_using = convert_optional_policy(
        schema,
        table,
        name,
        "policies.delete.using",
        table.policies.delete.using.as_ref(),
    )?;
    converted.write_policies = WritePolicies {
        insert_check: convert_optional_policy(
            schema,
            table,
            name,
            "policies.insert.with_check",
            table.policies.insert.with_check.as_ref(),
        )?,
        update_using,
        update_check: convert_optional_policy(
            schema,
            table,
            name,
            "policies.update.with_check",
            table.policies.update.with_check.as_ref(),
        )?,
        delete_using,
    };
    Ok(converted)
}

fn convert_column(
    table: &TableName,
    column: &ColumnDescriptor,
) -> Result<CoreColumnSchema, SchemaConversionError> {
    crate::model::public_schema::validate_json_schemas(&column.column_type, column.name.as_str())
        .map_err(|message| column_err(table, column.name.as_str(), message))?;
    let mut column_type = convert_column_type(table, column.name.as_str(), &column.column_type)?;
    if column.nullable {
        column_type = column_type.nullable();
    }
    let mut converted = CoreColumnSchema::new(column.name.as_str(), column_type);
    if matches!(column.column_type, ColumnType::Json { .. }) {
        // JSON is logically represented as the canonical string value,
        // but its physical large-scalar interpretation is schema-derived and
        // deliberately distinct from text.
        converted.large_value_kind = crate::schema::LargeValueSemanticKind::Json;
    }
    converted.enum_variants = enum_variants(&column.column_type);
    if let Some(default) = &column.default {
        converted.default = Some(convert_column_default(table, column, default)?);
    }
    Ok(converted)
}

/// The variants of an enum column, or of an array of enum values.
fn enum_variants(column_type: &ColumnType) -> Option<Vec<String>> {
    match column_type {
        ColumnType::Enum { variants } => Some(variants.clone()),
        ColumnType::Array { element } => enum_variants(element),
        _ => None,
    }
}

fn convert_column_default(
    table: &TableName,
    column: &ColumnDescriptor,
    value: &Value,
) -> Result<RecordValue, SchemaConversionError> {
    crate::model::public_schema::validate_json_value(
        value,
        &column.column_type,
        column.name.as_str(),
    )
    .map_err(|message| column_err(table, column.name.as_str(), message))?;
    if matches!(value, Value::Null) {
        if !column.nullable {
            return Err(column_err(
                table,
                column.name.as_str(),
                "null default requires a nullable column",
            ));
        }
        return Ok(RecordValue::Nullable(None));
    }
    // Record cells carry logical signed values. The record encoding applies its
    // separate order-preserving transform only when they become ordered keys.
    let default =
        convert_default_for_column_type(table, column.name.as_str(), &column.column_type, value)?;
    if column.nullable {
        Ok(RecordValue::Nullable(Some(Box::new(default))))
    } else {
        Ok(default)
    }
}

fn convert_default_for_column_type(
    table: &TableName,
    column: &str,
    column_type: &ColumnType,
    value: &Value,
) -> Result<RecordValue, SchemaConversionError> {
    match (column_type, value) {
        (ColumnType::Boolean, Value::Boolean(value)) => Ok(RecordValue::Bool(*value)),
        (ColumnType::Text | ColumnType::Json { .. }, Value::Text(value)) => {
            Ok(RecordValue::String(value.clone()))
        }
        (ColumnType::Enum { variants }, Value::Text(value)) => {
            if !variants.contains(value) {
                return Err(column_err(
                    table,
                    column,
                    format!("enum default value {value:?} is not declared"),
                ));
            }
            Ok(RecordValue::String(value.clone()))
        }
        (ColumnType::Timestamp, Value::Timestamp(value)) => Ok(RecordValue::U64(*value)),
        (ColumnType::Double, Value::Double(value)) => Ok(RecordValue::F64(*value)),
        (ColumnType::Uuid, Value::Uuid(value)) => Ok(RecordValue::Uuid(*value.uuid())),
        (ColumnType::Bytea, Value::Bytea(value)) => Ok(RecordValue::Bytes(value.clone())),
        (ColumnType::Vector { dimensions }, Value::Bytea(value)) => {
            jazz_types::records::validate_vector_f32le(value, *dimensions)
                .map_err(|error| column_err(table, column, format!("vector default: {error}")))?;
            Ok(RecordValue::Bytes(value.clone()))
        }
        (ColumnType::Point, Value::Bytea(value)) => {
            jazz_types::records::decode_point_f64le(value)
                .map_err(|error| column_err(table, column, format!("point default: {error}")))?;
            Ok(RecordValue::Bytes(value.clone()))
        }
        (ColumnType::Integer, Value::Integer(value)) => Ok(RecordValue::I32(*value)),
        (ColumnType::Integer, Value::BigInt(value)) => {
            i32::try_from(*value).map(RecordValue::I32).map_err(|_| {
                column_err(
                    table,
                    column,
                    format!("BIGINT default {value} is outside INTEGER range"),
                )
            })
        }
        (ColumnType::BigInt, Value::Integer(value)) => Ok(RecordValue::I64(i64::from(*value))),
        (ColumnType::BigInt, Value::BigInt(value)) => Ok(RecordValue::I64(*value)),
        (ColumnType::Array { element }, Value::Array(values)) => values
            .iter()
            .map(|value| convert_default_for_column_type(table, column, element.as_ref(), value))
            .collect::<Result<Vec<_>, _>>()
            .map(RecordValue::Array),
        _ => Err(column_err(
            table,
            column,
            format!("default {value:?} does not match column type {column_type:?}"),
        )),
    }
}

fn convert_column_type(
    table: &TableName,
    column: &str,
    column_type: &ColumnType,
) -> Result<StorageColumnType, SchemaConversionError> {
    match column_type {
        ColumnType::Boolean => Ok(StorageColumnType::Bool),
        ColumnType::Text => Ok(StorageColumnType::String),
        ColumnType::Timestamp => Ok(StorageColumnType::U64),
        ColumnType::Double => Ok(StorageColumnType::F64),
        ColumnType::Uuid => Ok(StorageColumnType::Uuid),
        ColumnType::Bytea => Ok(StorageColumnType::Bytes),
        ColumnType::Enum { .. } => Ok(StorageColumnType::String),
        ColumnType::ScalarEnum { name, variants } => {
            jazz_types::records::ScalarEnumSchema::new(name.clone(), variants.iter().cloned())
                .map(StorageColumnType::EnumTag)
                .map_err(|error| column_err(table, column, error.to_string()))
        }
        // As 2.0.0-alpha.64 compiled it, so a store's physical mapping of
        // a version that declared one still matches.
        ColumnType::LegacyEnumPayload { cases } => {
            let mut converted_cases = Vec::with_capacity(cases.len());
            for case in cases {
                if case.name.is_empty() {
                    return Err(column_err(table, column, "enum case names cannot be empty"));
                }
                let mut fields = Vec::with_capacity(case.fields.len());
                for field in &case.fields {
                    let mut value_type =
                        convert_column_type(table, field.name.as_str(), &field.column_type)?;
                    if field.nullable {
                        value_type = value_type.nullable();
                    }
                    fields.push((field.name.as_str().to_owned(), value_type));
                }
                converted_cases.push(EnumCase::new(
                    case.name.clone(),
                    RecordDescriptor::new(fields),
                ));
            }
            EnumSchema::new(format!("{}_{}", table.as_str(), column), converted_cases)
                .map(|schema| StorageColumnType::Enum(Box::new(schema)))
                .map_err(|error| column_err(table, column, error.to_string()))
        }
        ColumnType::Array { element } => {
            if matches!(element.as_ref(), ColumnType::Vector { .. }) {
                return Err(column_err(
                    table,
                    column,
                    "an array of vectors is not supported",
                ));
            }
            if matches!(element.as_ref(), ColumnType::Point) {
                return Err(column_err(
                    table,
                    column,
                    "an array of points is not supported",
                ));
            }
            Ok(convert_column_type(table, column, element.as_ref())?.array_of())
        }
        // Public INTEGER follows PostgreSQL semantics: signed 32-bit integer.
        ColumnType::Integer => Ok(StorageColumnType::I32),
        // Public BIGINT follows PostgreSQL semantics: signed 64-bit integer.
        ColumnType::BigInt => Ok(StorageColumnType::I64),
        ColumnType::TransactionId => Err(column_err(
            table,
            column,
            "TransactionId columns are not supported by core schema conversion yet",
        )),
        ColumnType::Json { .. } => Ok(StorageColumnType::String),
        ColumnType::Row { .. } => Err(column_err(
            table,
            column,
            "nested Row columns are not supported by core schema conversion yet",
        )),
        ColumnType::Vector { dimensions } => {
            if (1..=jazz_types::records::VECTOR_MAX_DIMENSIONS).contains(dimensions) {
                Ok(StorageColumnType::Vector(*dimensions))
            } else {
                Err(column_err(
                    table,
                    column,
                    format!("vector dimensions must be 1 to 4096, got {dimensions}"),
                ))
            }
        }
        ColumnType::Point => Ok(StorageColumnType::Point),
    }
}

/// A latest-only table keeps no superseded versions (SPEC 4 §4.9), so a
/// feature that reads them is refused when the schema compiles.
/// The dimension of a column a `vector` index may index: a vector column's.
pub fn vector_dimensions(column_type: &ColumnType) -> Option<u32> {
    match column_type {
        ColumnType::Vector { dimensions } => Some(*dimensions),
        _ => None,
    }
}

/// Check a table's specialised indexes (SPEC 20.1) and return them in
/// canonical (name) order.
fn validate_specialised_indexes(
    name: &TableName,
    table: &TableSchema,
) -> Result<Vec<SpecialisedIndex>, SchemaConversionError> {
    let mut seen = BTreeSet::new();
    let mut indexes = table.specialised_indexes.clone();
    for index in &table.specialised_indexes {
        let path = format!("$.{}.specialised_indexes.{}", name.as_str(), index.name);
        if !is_specialised_index_name(&index.name) {
            return Err(err(
                path,
                format!(
                    "a specialised index name is [a-z][a-z0-9_]*, at most {SPECIALISED_INDEX_NAME_MAX} bytes"
                ),
            ));
        }
        if !seen.insert(index.name.as_str()) {
            return Err(err(path, "two specialised indexes with the same name"));
        }
        // Results a client cannot recompute need a design of their own
        // (SPEC 20.9): until then no index is server-only.
        if index.server_only {
            return Err(err(
                format!("{path}.serverOnly"),
                "serverOnly indexes are not supported yet",
            ));
        }
        let column = |column: &str, option: &str| {
            table.columns.column(column).ok_or_else(|| {
                err(
                    format!("{path}.{option}"),
                    format!("table {} has no column `{column}`", name.as_str()),
                )
            })
        };
        match &index.kind {
            SpecialisedIndexKind::Text {
                fields, analyzer, ..
            } => {
                if fields.is_empty() {
                    return Err(err(
                        format!("{path}.text"),
                        "a text index needs at least one field",
                    ));
                }
                for (field, declared) in fields {
                    let weight = &declared.weight;
                    let descriptor = column(field, &format!("text.{field}"))?;
                    if descriptor.column_type != ColumnType::Text {
                        return Err(err(
                            format!("{path}.text.{field}"),
                            "a text index field must be a string column",
                        ));
                    }
                    if !(1..=TEXT_WEIGHT_MAX).contains(weight) {
                        return Err(err(
                            format!("{path}.text.{field}"),
                            format!("a field weight is an integer from 1 to {TEXT_WEIGHT_MAX}"),
                        ));
                    }
                    if !(1..=TEXT_FIELD_LENGTH_MAX).contains(&declared.length) {
                        return Err(err(
                            format!("{path}.text.{field}.length"),
                            format!(
                                "a field's reference length is an integer from 1 to {TEXT_FIELD_LENGTH_MAX}"
                            ),
                        ));
                    }
                }
                if !TEXT_ANALYZERS.contains(&analyzer.as_str()) {
                    return Err(err(
                        format!("{path}.analyzer"),
                        format!(
                            "unknown analyzer `{analyzer}`; analyzers are {}",
                            TEXT_ANALYZERS.join(", ")
                        ),
                    ));
                }
            }
            SpecialisedIndexKind::Vector { column: vector, .. } => {
                let descriptor = column(vector, "vector")?;
                if vector_dimensions(&descriptor.column_type).is_none() {
                    return Err(err(
                        format!("{path}.vector"),
                        "a vector index needs a vector column",
                    ));
                }
            }
            SpecialisedIndexKind::Geo { column: point } => {
                let descriptor = column(point, "geo")?;
                if descriptor.column_type != ColumnType::Point {
                    return Err(err(
                        format!("{path}.geo"),
                        "a geo index needs a point column",
                    ));
                }
            }
        }
    }
    canonical_specialised_index_order(&mut indexes);
    Ok(indexes)
}

fn validate_latest_only(
    name: &TableName,
    table: &TableSchema,
) -> Result<(), SchemaConversionError> {
    if !table.branch_by.is_empty() {
        return Err(err(
            format!("$.{}.branchBy", name.as_str()),
            "branchBy is not supported on latest-only tables yet: branch views read frozen bases \
             from history",
        ));
    }
    if let Some(column) = table.columns.columns.iter().find(|column| {
        column
            .merge_strategy
            .is_some_and(ColumnMergeStrategy::is_text)
    }) {
        return Err(column_err(
            name,
            column.name.as_str(),
            "text merging is not supported on latest-only tables yet: Core merges a write with \
             the version its writer saw, which a latest-only table does not keep",
        ));
    }
    Ok(())
}

fn convert_merge_strategy(
    table: &TableName,
    column: &ColumnDescriptor,
    strategy: ColumnMergeStrategy,
) -> Result<MergeStrategy, SchemaConversionError> {
    // `convert_table` has validated the column's strategy.
    let _ = (table, column);
    match strategy {
        ColumnMergeStrategy::Counter => Ok(MergeStrategy::Counter),
        ColumnMergeStrategy::GSet => Ok(MergeStrategy::GSet),
        ColumnMergeStrategy::Text => Ok(MergeStrategy::Text),
        ColumnMergeStrategy::Markdown => Ok(MergeStrategy::Markdown),
        ColumnMergeStrategy::Html => Ok(MergeStrategy::Html),
    }
}

fn convert_optional_policy(
    schema: &Schema,
    table_schema: &TableSchema,
    table: &TableName,
    path: &str,
    expr: Option<&PolicyExpr>,
) -> Result<Option<Query>, SchemaConversionError> {
    expr.map(|expr| {
        convert_policy(schema, table_schema, table, path, expr).map_err(|mut error| {
            if error.rule.is_none() {
                let slot = path.strip_prefix("policies.").unwrap_or(path);
                error.rule = Some(Box::new((table.as_str().to_owned(), slot.to_owned())));
            }
            error
        })
    })
    .transpose()
}

fn convert_policy(
    schema: &Schema,
    table_schema: &TableSchema,
    table: &TableName,
    path: &str,
    expr: &PolicyExpr,
) -> Result<Query, SchemaConversionError> {
    convert_policy_with_native_select_inherits(
        schema,
        table_schema,
        table,
        path,
        expr,
        true,
        &mut Vec::new(),
    )
}

/// Expand only the current dependency path; sibling branches may reuse a policy.
fn convert_expanded_inherited_policy(
    schema: &Schema,
    table_schema: &TableSchema,
    table: &TableName,
    path: &str,
    expr: &PolicyExpr,
    operation: Operation,
    expansion_path: &mut Vec<(String, Operation)>,
) -> Result<Query, SchemaConversionError> {
    let key = (table.as_str().to_owned(), operation);
    if let Some(start) = expansion_path.iter().position(|active| active == &key) {
        let cycle = expansion_path[start..]
            .iter()
            .chain(std::iter::once(&key))
            .map(|(table, operation)| format!("{table}.{operation}"))
            .collect::<Vec<_>>()
            .join(" -> ");
        return Err(err(
            policy_path(table, path),
            format!("cyclic policy expansion under INHERITS_REFERENCING is unsupported: {cycle}"),
        ));
    }
    expansion_path.push(key);
    let result = convert_policy_with_native_select_inherits(
        schema,
        table_schema,
        table,
        path,
        expr,
        false,
        expansion_path,
    );
    expansion_path.pop();
    result
}

/// Convert a policy for a location where native SELECT inherits may or may not
/// be representable. A top-level policy keeps the native atom so lowering can
/// use derivation collapse. An `INHERITS_REFERENCING` source policy is embedded
/// in a join, where that atom applies to the wrong row and must be expanded.
fn convert_policy_with_native_select_inherits(
    schema: &Schema,
    table_schema: &TableSchema,
    table: &TableName,
    path: &str,
    expr: &PolicyExpr,
    native_select_inherits: bool,
    expansion_path: &mut Vec<(String, Operation)>,
) -> Result<Query, SchemaConversionError> {
    // Do this before choosing a lowering path. In particular, an ExistsRel
    // nested below a boolean operator must not escape this validation merely
    // because that operator is rejected by a later lowering stage.
    validate_exists_rel_policy_join_conditions(table, path, expr)?;
    // A fresh query has no earlier alternatives, so appending the policy as
    // its only clause is exactly its standalone conversion.
    append_policy_clause(
        schema,
        table_schema,
        table,
        path,
        Query::from(table.as_str()),
        expr,
        native_select_inherits,
        expansion_path,
    )
}

fn policy_requires_branch(expr: &PolicyExpr) -> bool {
    match expr {
        PolicyExpr::Inherits { .. }
        | PolicyExpr::InheritsReferencing { .. }
        | PolicyExpr::InheritsFrom { .. }
        | PolicyExpr::Exists { .. }
        | PolicyExpr::ExistsRel { .. } => true,
        PolicyExpr::And(exprs) | PolicyExpr::Or(exprs) => exprs.iter().any(policy_requires_branch),
        PolicyExpr::Not(expr) => policy_requires_branch(expr),
        _ => false,
    }
}

/// Whether `expr` may stand under a `not`: the rows it reads are reached
/// only through table `exists` (`Exists`), never a relation (`ExistsRel`)
/// or inheritance, which stay refused there.
fn negatable(expr: &PolicyExpr) -> bool {
    match expr {
        PolicyExpr::Exists { condition, .. } => negatable(condition),
        PolicyExpr::And(exprs) | PolicyExpr::Or(exprs) => exprs.iter().all(negatable),
        PolicyExpr::Not(expr) => negatable(expr),
        PolicyExpr::ExistsRel { .. }
        | PolicyExpr::Inherits { .. }
        | PolicyExpr::InheritsReferencing { .. }
        | PolicyExpr::InheritsFrom { .. } => false,
        _ => true,
    }
}

fn append_policy_clause(
    schema: &Schema,
    table_schema: &TableSchema,
    table: &TableName,
    path: &str,
    query: Query,
    expr: &PolicyExpr,
    native_select_inherits: bool,
    expansion_path: &mut Vec<(String, Operation)>,
) -> Result<Query, SchemaConversionError> {
    // A clause conjoins the entire policy accumulated so far, including every
    // alternative created by an earlier OR. Appending only to the false base
    // would let those alternatives bypass this clause.
    if !query.policy_branches.is_empty() {
        let alternatives = PolicyBranch::alternatives_from_query(query);
        let mut combined = Query::from(table.as_str()).filter(Predicate::Any(Vec::new()));
        for alternative in alternatives {
            let mut branch = Query::from(table.as_str());
            branch.filters = alternative.filters;
            branch.joins = alternative.joins;
            branch.reachable = alternative.reachable;
            branch.inherits = alternative.inherits;
            let branch = append_policy_clause(
                schema,
                table_schema,
                table,
                path,
                branch,
                expr,
                native_select_inherits,
                expansion_path,
            )?;
            for alternative in PolicyBranch::alternatives_from_query(branch) {
                combined = combined.policy_branch(alternative);
            }
        }
        return Ok(combined);
    }
    match expr {
        PolicyExpr::And(exprs) => {
            let mut query = query;
            for (index, expr) in exprs.iter().enumerate() {
                query = append_policy_clause(
                    schema,
                    table_schema,
                    table,
                    &format!("{path}.And[{index}]"),
                    query,
                    expr,
                    native_select_inherits,
                    expansion_path,
                )?;
            }
            Ok(query)
        }
        PolicyExpr::Inherits {
            operation,
            via_column,
            max_depth,
        } => append_inherited_policy(
            schema,
            table_schema,
            table,
            path,
            query,
            *operation,
            via_column,
            *max_depth,
            native_select_inherits,
            expansion_path,
        ),
        PolicyExpr::InheritsReferencing {
            operation,
            source_table,
            via_column,
            max_depth: _,
        } => append_inherited_referencing_policy(
            schema,
            table,
            path,
            query,
            *operation,
            source_table,
            via_column,
            expansion_path,
        ),
        PolicyExpr::Exists {
            table: exists_table,
            condition,
        } => append_exists_policy_clause(schema, table, path, query, exists_table, condition),
        PolicyExpr::ExistsRel { rel } => {
            append_exists_rel_policy_clause(schema, table, path, query, rel)
        }
        // A `branch_column` is left out of the lowered form: no engine
        // enforces a policy from it (SQLite compiles the node itself and
        // refuses lowered policy branches), and dropping a conjunct only
        // widens it.
        PolicyExpr::InheritsFrom {
            operation,
            table_column,
            id_column,
            tables,
            branch_column: _,
        } => append_inherits_from_clause(
            schema,
            table,
            path,
            query,
            *operation,
            table_column,
            id_column,
            tables,
            expansion_path,
        ),
        // A `not` around table `exists` (`not exists t(…)`): the lowered
        // form has no anti-join, so the clause is left out of it, which only
        // widens it, as with a `branch_column` below. No engine enforces a
        // policy from the lowered form: SQLite compiles the node itself
        // (`NOT EXISTS`), and sync and the write checks walk the node. Its
        // operand is still lowered on its own, so the refusals a positive
        // `exists` gets (an unknown table, an unsupported shape) reach it too.
        // A negated relation or inheritance stays refused (below).
        PolicyExpr::Not(inner) if policy_requires_branch(inner) && negatable(inner) => {
            convert_policy_with_native_select_inherits(
                schema,
                table_schema,
                table,
                &format!("{path}.Not"),
                inner,
                false,
                expansion_path,
            )?;
            Ok(query)
        }
        PolicyExpr::Or(exprs) if exprs.iter().any(policy_requires_branch) => {
            let existing_branches = PolicyBranch::alternatives_from_query(query);
            let mut query = Query::from(table.as_str()).filter(Predicate::Any(Vec::new()));

            for (index, expr) in exprs.iter().enumerate() {
                let branch_query = convert_policy_with_native_select_inherits(
                    schema,
                    table_schema,
                    table,
                    &format!("{path}.Or[{index}]"),
                    expr,
                    native_select_inherits,
                    expansion_path,
                )?;
                for branch in PolicyBranch::alternatives_from_query(branch_query) {
                    for existing in &existing_branches {
                        query = query.policy_branch(PolicyBranch {
                            filters: existing
                                .filters
                                .iter()
                                .chain(branch.filters.iter())
                                .cloned()
                                .collect(),
                            joins: existing
                                .joins
                                .iter()
                                .chain(branch.joins.iter())
                                .cloned()
                                .collect(),
                            reachable: existing
                                .reachable
                                .iter()
                                .chain(branch.reachable.iter())
                                .cloned()
                                .collect(),
                            inherits: existing
                                .inherits
                                .iter()
                                .chain(branch.inherits.iter())
                                .cloned()
                                .collect(),
                        });
                    }
                }
            }
            Ok(query)
        }
        _ => Ok(append_predicate_filters(
            query,
            predicate_filters_for_expr(table, path, expr)?,
        )),
    }
}

fn append_predicate_filters(mut query: Query, filters: Vec<Predicate>) -> Query {
    for filter in filters {
        query = query.filter(filter);
    }
    query
}

fn predicate_filters_for_expr(
    table: &TableName,
    path: &str,
    expr: &PolicyExpr,
) -> Result<Vec<Predicate>, SchemaConversionError> {
    match expr {
        PolicyExpr::True => Ok(Vec::new()),
        PolicyExpr::And(exprs) => {
            let mut filters = Vec::new();
            for (index, expr) in exprs.iter().enumerate() {
                filters.extend(predicate_filters_for_expr(
                    table,
                    &format!("{path}.And[{index}]"),
                    expr,
                )?);
            }
            Ok(filters)
        }
        _ => Ok(vec![convert_policy_predicate(table, path, expr)?]),
    }
}

#[allow(clippy::too_many_arguments)]
fn append_inherited_referencing_policy(
    schema: &Schema,
    table: &TableName,
    path: &str,
    query: Query,
    operation: Operation,
    source_table: &str,
    via_column: &str,
    expansion_path: &mut Vec<(String, Operation)>,
) -> Result<Query, SchemaConversionError> {
    let source_table_name = TableName::new(source_table.to_owned());
    let source_schema = schema.get(&source_table_name).ok_or_else(|| {
        err(
            policy_path(table, path),
            format!("INHERITS_REFERENCING source_table '{source_table}' was not found"),
        )
    })?;
    let column = source_schema
        .columns
        .columns
        .iter()
        .find(|column| column.name.as_str() == via_column)
        .ok_or_else(|| {
            err(policy_path(table, path), format!(
                    "INHERITS_REFERENCING via_column '{via_column}' was not found on source_table '{source_table}'"
                ),
            )
        })?;
    match column.references.as_ref() {
        Some(target) if target == table => {}
        Some(target) => {
            return Err(err(
                policy_path(table, path),
                format!(
                    "INHERITS_REFERENCING via_column '{via_column}' references '{target}', expected '{}'",
                    table.as_str()
                ),
            ));
        }
        None => {
            return Err(err(
                policy_path(table, path),
                format!("INHERITS_REFERENCING via_column '{via_column}' has no FK reference"),
            ));
        }
    }

    let source_policy = source_operation_policy(source_schema, operation).ok_or_else(|| {
        err(
            policy_path(table, path),
            format!(
                "INHERITS_REFERENCING source_table '{source_table}' has no {operation:?} policy"
            ),
        )
    })?;
    let source_filter = convert_policy_predicate(
        table,
        &format!("{path}.InheritsReferencing[{source_table}]"),
        source_policy,
    );
    match source_filter {
        Ok(source_filter) => Ok(query.join_via(source_table, via_column, [source_filter])),
        Err(_) if policy_requires_branch(source_policy) => {
            let source_query = convert_expanded_inherited_policy(
                schema,
                source_schema,
                &source_table_name,
                &format!("{path}.InheritsReferencing[{source_table}]"),
                source_policy,
                operation,
                expansion_path,
            )?;
            append_inherited_referencing_policy_branches(
                query,
                source_table,
                via_column,
                source_query,
            )
        }
        Err(err) => Err(err),
    }
}

fn source_operation_policy(table: &TableSchema, operation: Operation) -> Option<&PolicyExpr> {
    let [first, second] = table.policies.inherited_clauses(operation);
    first.or(second)
}

fn convert_inherits_operation(operation: Operation) -> InheritsOperation {
    match operation {
        Operation::Select => InheritsOperation::Select,
        Operation::Insert => InheritsOperation::Insert,
        Operation::Update => InheritsOperation::Update,
        Operation::Delete => InheritsOperation::Delete,
    }
}

fn append_inherited_referencing_policy_branches(
    mut query: Query,
    source_table: &str,
    via_column: &str,
    source_query: Query,
) -> Result<Query, SchemaConversionError> {
    query = query.filter(Predicate::Any(Vec::new()));
    let branches = PolicyBranch::alternatives_from_query(source_query);

    for branch in branches {
        if !branch.reachable.is_empty() {
            return Err(err(
                format!("$.{source_table}.InheritsReferencing"),
                "core schema policies do not support INHERITS_REFERENCING through reachability yet",
            ));
        }
        let branch_query = Query::from(query.table.as_str()).join_via_with_nested_joins(
            source_table,
            via_column,
            branch.filters,
            branch.joins,
        );
        for branch in PolicyBranch::alternatives_from_query(branch_query) {
            query = query.policy_branch(branch);
        }
    }
    Ok(query)
}

fn append_exists_policy_clause(
    schema: &Schema,
    table: &TableName,
    path: &str,
    query: Query,
    exists_table: &str,
    condition: &PolicyExpr,
) -> Result<Query, SchemaConversionError> {
    let exists_table_name = TableName::new(exists_table.to_owned());
    if !schema.contains_key(&exists_table_name) {
        return Err(err(
            policy_path(table, path),
            format!("EXISTS references unknown table '{exists_table}'"),
        ));
    }

    let mut outer_correlations = Vec::new();
    let mut filters = Vec::new();
    let mut nested_exists = Vec::new();
    let mut nested_exists_rel = Vec::new();
    let mut conditions = Vec::new();
    collect_policy_conjuncts(condition, &mut conditions);

    for (index, expr) in conditions.into_iter().enumerate() {
        match expr {
            PolicyExpr::Cmp {
                column,
                op: CmpOp::Eq,
                value: PolicyValue::SessionRef(path_segments),
            } if path_segments.len() == 2 && path_segments[0] == "__jazz_outer_row" => {
                outer_correlations.push(JoinCorrelation {
                    join_column: column.clone(),
                    source_column: path_segments[1].clone(),
                });
            }
            PolicyExpr::Exists {
                table: nested_table,
                condition: nested_condition,
            } => nested_exists.push((index, nested_table.as_str(), nested_condition.as_ref())),
            PolicyExpr::ExistsRel { rel } => nested_exists_rel.push((index, rel)),
            // The path is the rule's: `table`'s policy, wherever the
            // condition's columns live.
            other => filters.push(convert_policy_predicate(
                table,
                &format!("{path}.Exists[{index}]"),
                other,
            )?),
        }
    }

    let query = if outer_correlations.is_empty() {
        let mut query = query;
        query.joins.push(uncorrelated_exists_join(
            exists_table.to_owned(),
            filters,
            Vec::new(),
        ));
        query
    } else {
        let primary_index = outer_correlations
            .iter()
            .position(|correlation| correlation.join_column == "id")
            .unwrap_or(0);
        let primary = outer_correlations.remove(primary_index);
        let join_column = primary.join_column;
        let source_column = primary.source_column;
        let correlated_filters = outer_correlations;

        if join_column == "id" {
            query.join_via_row_id_with_correlations(
                exists_table,
                source_column,
                correlated_filters,
                filters,
            )
        } else if correlated_filters.is_empty() {
            query.join_via_column(exists_table, join_column, source_column, filters)
        } else {
            query.join_via_column_with_correlations(
                exists_table,
                join_column,
                source_column,
                correlated_filters,
                filters,
            )
        }
    };

    // Legacy `Exists` has one outer-row scope, even when an all-of nests
    // another EXISTS. Each nested existential is therefore an additional
    // proof about the protected row, not a join relative to the first proof
    // row. Lower it through this same correlated-join path so every declared
    // FK edge remains independently validated by the core query contract.
    let query = nested_exists.into_iter().try_fold(
        query,
        |query, (index, nested_table, nested_condition)| {
            append_exists_policy_clause(
                schema,
                table,
                &format!("{path}.Exists[{index}]"),
                query,
                nested_table,
                nested_condition,
            )
        },
    )?;
    nested_exists_rel
        .into_iter()
        .try_fold(query, |query, (index, rel)| {
            append_exists_rel_policy_clause(
                schema,
                table,
                &format!("{path}.Exists[{index}]"),
                query,
                rel,
            )
        })
}

fn collect_policy_conjuncts<'a>(expr: &'a PolicyExpr, output: &mut Vec<&'a PolicyExpr>) {
    match expr {
        PolicyExpr::And(children) => {
            for child in children {
                collect_policy_conjuncts(child, output);
            }
        }
        other => output.push(other),
    }
}

#[derive(Clone)]
struct LoweredRelPredicate {
    predicate: Predicate,
    column: Option<String>,
    value: Option<LoweredRelValue>,
}

impl LoweredRelPredicate {
    fn bare(predicate: Predicate) -> Self {
        Self {
            predicate,
            column: None,
            value: None,
        }
    }
}

use crate::query::RelationOperand as LoweredRelValue;

#[derive(Clone)]
struct PendingReachable {
    from: Operand,
    seed: Option<crate::query::ReachableSeed>,
    edge_table: String,
    edge_member_column: String,
    edge_parent_column: String,
    edge_filters: Vec<Predicate>,
    bound: RecursionBound,
}

struct LoweredRel {
    // Compiler-only paths into `joins`; None marks an ambiguous repeated scope.
    scope_paths: BTreeMap<String, Option<Vec<usize>>>,
    /// Row-producing relations name their output table. Scalar-key gathers do
    /// not: their projected `id` is consumed by the following access join.
    table: Option<String>,
    filters: Vec<LoweredRelPredicate>,
    joins: Vec<JoinVia>,
    /// Correlations sourced from `OuterRow` filters, keyed by their path into
    /// `joins`. `JoinVia::correlated_filters` also carries local compound ON
    /// equalities, so this provenance must stay separate during rewrites.
    outer_correlations: BTreeMap<Vec<usize>, Vec<JoinCorrelation>>,
    reachable: Vec<crate::query::ReachableVia>,
    pending_reachable: Option<PendingReachable>,
}

fn validate_exists_rel_join_conditions(
    table: &TableName,
    path: &str,
    rel: &RelationExpr,
) -> Result<(), SchemaConversionError> {
    match rel {
        RelationExpr::TableScan { .. } => Ok(()),
        // The policy language has no prefix/suffix test; one built through
        // the Rust API is refused here, not deployed.
        RelationExpr::Filter { predicate, .. } if predicate.uses_text_affix() => Err(err(
            policy_path(table, path),
            "starts/ends with is not supported in permission policies yet",
        )),
        RelationExpr::Filter { input, .. } | RelationExpr::Project { input, .. } => {
            validate_exists_rel_join_conditions(table, path, input)
        }
        RelationExpr::Distinct { .. }
        | RelationExpr::OrderBy { .. }
        | RelationExpr::Offset { .. }
        | RelationExpr::Limit { .. } => Err(unsupported_exists_rel_output_step(table, path)),
        RelationExpr::Union { inputs } => {
            let mut labels = BTreeSet::new();
            for arm in inputs {
                if arm.label.is_empty()
                    || arm.label.len() > 4096
                    || arm.label.contains('\0')
                    || !labels.insert(&arm.label)
                {
                    return Err(err(
                        policy_path(table, path),
                        "core schema ExistsRel union labels must be unique, NUL-free, and 1..=4096 bytes",
                    ));
                }
                validate_exists_rel_join_conditions(table, path, &arm.input)?;
            }
            Ok(())
        }
        RelationExpr::Join {
            left, right, on, ..
        } => {
            if on.is_empty() {
                return Err(err(
                    policy_path(table, path),
                    "core schema ExistsRel joins require at least one column equality",
                ));
            }
            validate_exists_rel_join_conditions(table, path, left)?;
            validate_exists_rel_join_conditions(table, path, right)
        }
        RelationExpr::Gather { seed, step, .. } => {
            validate_exists_rel_join_conditions(table, path, seed)?;
            validate_exists_rel_join_conditions(table, path, step)
        }
    }
}

fn validate_exists_rel_policy_join_conditions(
    table: &TableName,
    path: &str,
    expr: &PolicyExpr,
) -> Result<(), SchemaConversionError> {
    match expr {
        PolicyExpr::ExistsRel { rel } => validate_exists_rel_join_conditions(table, path, rel),
        PolicyExpr::And(exprs) => {
            for (index, expr) in exprs.iter().enumerate() {
                validate_exists_rel_policy_join_conditions(
                    table,
                    &format!("{path}.And[{index}]"),
                    expr,
                )?;
            }
            Ok(())
        }
        PolicyExpr::Or(exprs) => {
            for (index, expr) in exprs.iter().enumerate() {
                validate_exists_rel_policy_join_conditions(
                    table,
                    &format!("{path}.Or[{index}]"),
                    expr,
                )?;
            }
            Ok(())
        }
        PolicyExpr::Not(expr) => {
            validate_exists_rel_policy_join_conditions(table, &format!("{path}.Not"), expr)
        }
        PolicyExpr::Exists { condition, .. } => {
            validate_exists_rel_policy_join_conditions(table, &format!("{path}.Exists"), condition)
        }
        _ => Ok(()),
    }
}

// Outer references inside boolean predicates must not be mistaken for an
// independent proof merely because no top-level equality could be extracted.
fn rel_has_outer_references(rel: &RelationExpr) -> bool {
    fn value_is_outer(value: &RelationValueRef) -> bool {
        matches!(
            value,
            RelationValueRef::OuterColumn(_) | RelationValueRef::RowId(RelationRowIdRef::Outer)
        )
    }
    fn predicate_has_outer(predicate: &RelationPredicate) -> bool {
        match predicate {
            RelationPredicate::Cmp { right, .. }
            | RelationPredicate::Contains { right, .. }
            | RelationPredicate::StartsWith { right, .. }
            | RelationPredicate::EndsWith { right, .. } => value_is_outer(right),
            RelationPredicate::In { values, .. } => values.iter().any(value_is_outer),
            RelationPredicate::And(children) | RelationPredicate::Or(children) => {
                children.iter().any(predicate_has_outer)
            }
            RelationPredicate::Not(child) => predicate_has_outer(child),
            RelationPredicate::IsNull { .. }
            | RelationPredicate::IsNotNull { .. }
            | RelationPredicate::True
            | RelationPredicate::False => false,
            RelationPredicate::Removed(removed) => match *removed {},
        }
    }
    match rel {
        RelationExpr::TableScan { .. } => false,
        RelationExpr::Filter { input, predicate } => {
            rel_has_outer_references(input) || predicate_has_outer(predicate)
        }
        RelationExpr::Project { input, .. }
        | RelationExpr::Distinct { input, .. }
        | RelationExpr::OrderBy { input, .. }
        | RelationExpr::Offset { input, .. }
        | RelationExpr::Limit { input, .. } => rel_has_outer_references(input),
        RelationExpr::Join { left, right, .. } => {
            rel_has_outer_references(left) || rel_has_outer_references(right)
        }
        RelationExpr::Union { inputs } => inputs
            .iter()
            .any(|arm| rel_has_outer_references(&arm.input)),
        RelationExpr::Gather { .. } => true,
    }
}

fn uncorrelated_exists_join(
    table: String,
    filters: Vec<Predicate>,
    nested_joins: Vec<JoinVia>,
) -> JoinVia {
    JoinVia {
        table,
        on_column: String::new(),
        target: JoinTarget::Uncorrelated,
        source_column: None,
        source_lookup: None,
        correlated_filters: Vec::new(),
        filters,
        nested_joins,
    }
}

/// Orient an inner-join tree from the source correlated to the protected row.
/// Reversing an equality edge preserves existence, provided each source keeps
/// its filters and every off-path branch remains attached to that same source.
fn root_exists_rel_at_correlation(
    table: &TableName,
    path: &str,
    lowered: &mut LoweredRel,
) -> Result<(), SchemaConversionError> {
    // Gather uses a separate access/frontier lowering path.
    if !lowered.reachable.is_empty() || lowered.pending_reachable.is_some() {
        return Ok(());
    }
    while !lowered
        .filters
        .iter()
        .any(|filter| matches!(filter.value, Some(LoweredRelValue::OuterRow(_))))
    {
        let Some(index) = (0..lowered.joins.len()).find(|index| {
            lowered
                .outer_correlations
                .keys()
                .any(|route| route.first() == Some(index))
        }) else {
            break;
        };
        let mut next = lowered.joins.remove(index);
        let direct_outer = lowered
            .outer_correlations
            .remove(&vec![index])
            .unwrap_or_default();
        let source_column = next.source_column.take().ok_or_else(|| {
            err(
                policy_path(table, path),
                "core schema ExistsRel nested join is missing its source column",
            )
        })?;
        let previous_table = lowered.table.replace(next.table).ok_or_else(|| {
            err(
                policy_path(table, path),
                "core schema ExistsRel correlation requires a row-producing relation",
            )
        })?;
        let reverse_index = next.nested_joins.len();
        let mut forward_correlations = next.correlated_filters;
        for correlation in &direct_outer {
            let Some(position) = forward_correlations
                .iter()
                .position(|candidate| candidate == correlation)
            else {
                return Err(err(
                    policy_path(table, path),
                    "core schema ExistsRel lost an outer correlation during root orientation",
                ));
            };
            forward_correlations.remove(position);
        }
        let reverse_correlations = forward_correlations
            .into_iter()
            .map(|correlation| JoinCorrelation {
                join_column: correlation.source_column,
                source_column: correlation.join_column,
            })
            .collect();
        let reverse = JoinVia {
            table: previous_table,
            target: if source_column == "id" {
                JoinTarget::RowId
            } else {
                JoinTarget::Column
            },
            on_column: source_column,
            source_column: Some(next.on_column.clone()),
            source_lookup: None,
            correlated_filters: reverse_correlations,
            filters: std::mem::take(&mut lowered.filters)
                .into_iter()
                .map(|filter| filter.predicate)
                .collect(),
            nested_joins: std::mem::take(&mut lowered.joins),
        };
        let old_outer_correlations = std::mem::take(&mut lowered.outer_correlations);
        for (route, correlations) in old_outer_correlations {
            if route.first() == Some(&index) {
                if route.len() > 1 {
                    lowered
                        .outer_correlations
                        .insert(route[1..].to_vec(), correlations);
                }
            } else {
                lowered.outer_correlations.insert(
                    rebase_sibling_route(&route, index, reverse_index),
                    correlations,
                );
            }
        }
        lowered.filters = next
            .filters
            .into_iter()
            .map(LoweredRelPredicate::bare)
            .chain(
                direct_outer
                    .into_iter()
                    .map(|correlation| LoweredRelPredicate {
                        predicate: Predicate::All(Vec::new()),
                        column: Some(correlation.join_column),
                        value: Some(LoweredRelValue::OuterRow(correlation.source_column)),
                    }),
            )
            .collect();
        next.nested_joins.push(reverse);
        lowered.joins = next.nested_joins;
        // Scope routing is complete; these paths described the old orientation.
        lowered.scope_paths.clear();
    }
    Ok(())
}

/// Moves a route through a sibling of the join removed at `removed_index`
/// under the reversed edge at `reverse_index`. Siblings after the removed join
/// shift down one position in the reversed edge's `nested_joins`.
fn rebase_sibling_route(route: &[usize], removed_index: usize, reverse_index: usize) -> Vec<usize> {
    let mut rebased = vec![reverse_index];
    if let Some((&first, rest)) = route.split_first() {
        rebased.push(if first > removed_index {
            first - 1
        } else {
            first
        });
        rebased.extend_from_slice(rest);
    }
    rebased
}

fn append_exists_rel_policy_clause(
    schema: &Schema,
    table: &TableName,
    path: &str,
    mut query: Query,
    rel: &RelationExpr,
) -> Result<Query, SchemaConversionError> {
    let mut rel = rel.clone();
    normalize_author_relation(&mut rel)
        .map_err(|message| err(policy_path(table, path), message))?;
    let rel = &rel;
    let mut lowered = lower_exists_rel(schema, table, path, rel)?;
    root_exists_rel_at_correlation(table, path, &mut lowered)?;
    let correlation_index = lowered
        .filters
        .iter()
        .position(|filter| {
            matches!(filter.value, Some(LoweredRelValue::OuterRow(_)))
                && filter.column.as_deref() == Some("id")
        })
        .or_else(|| {
            lowered
                .filters
                .iter()
                .position(|filter| matches!(filter.value, Some(LoweredRelValue::OuterRow(_))))
        });
    let Some(correlation_index) = correlation_index else {
        if rel_has_outer_references(rel)
            || !lowered.reachable.is_empty()
            || lowered.pending_reachable.is_some()
            || !lowered.outer_correlations.is_empty()
        {
            return Err(err(
                policy_path(table, path),
                "uncorrelated ExistsRel cannot contain unresolved outer references or reachability",
            ));
        }
        let proof_table = lowered.table.ok_or_else(|| {
            err(
                policy_path(table, path),
                "uncorrelated ExistsRel requires a table relation",
            )
        })?;
        query.joins.push(uncorrelated_exists_join(
            proof_table,
            lowered
                .filters
                .into_iter()
                .map(|filter| filter.predicate)
                .collect(),
            lowered.joins,
        ));
        return Ok(query);
    };
    let correlation = lowered.filters.remove(correlation_index);
    let Some(correlation_column) = correlation.column.clone() else {
        return Err(err(
            policy_path(table, path),
            "core schema ExistsRel policies must correlate a concrete column",
        ));
    };
    let Some(LoweredRelValue::OuterRow(source_column)) = correlation.value.clone() else {
        return Err(err(
            policy_path(table, path),
            "core schema ExistsRel policies must correlate to an outer row reference",
        ));
    };

    // An ExistsRel can correlate more than one key from the protected row.
    // Keep every extra outer-row equality as part of the join predicate;
    // lowering it as the placeholder `Predicate::All([])` would otherwise
    // prove the referenced row but not that it belongs to the same workspace.
    let mut correlated_filters = Vec::new();
    let mut remaining_filters = Vec::new();
    for filter in &lowered.filters {
        match (&filter.column, &filter.value) {
            (Some(join_column), Some(LoweredRelValue::OuterRow(source_column))) => {
                correlated_filters.push(JoinCorrelation {
                    join_column: join_column.clone(),
                    source_column: source_column.clone(),
                });
            }
            _ => remaining_filters.push(filter.predicate.clone()),
        }
    }

    // A walk's access rows join the protected row through one key column;
    // `ReachableVia` has nowhere to carry a second correlation or an access-side
    // join, and dropping either would widen the policy.
    if (!lowered.reachable.is_empty() || lowered.pending_reachable.is_some())
        && (!correlated_filters.is_empty() || !lowered.joins.is_empty())
    {
        return Err(err(
            policy_path(table, path),
            "Gather access rows correlated with the protected row more than once, or joined to further tables, are not supported in policies yet",
        ));
    }
    for reachable in &mut lowered.reachable {
        if reachable.access_row_column == "__pending_outer_row" {
            reachable.access_row_column = correlation_column.clone();
            reachable.access_filters.extend(remaining_filters.clone());
        }
    }
    if let Some(pending) = lowered.pending_reachable.take() {
        // The walk's rows are keyed by a column of the protected row, which
        // stands in as the access table here; any other filter on the walk's
        // rows would be evaluated against the protected row instead.
        if !remaining_filters.is_empty() {
            return Err(err(
                policy_path(table, path),
                "Filters on the rows a scalar Gather reaches are not supported in policies yet",
            ));
        }
        lowered.reachable.push(crate::query::ReachableVia {
            access_table: table.as_str().to_owned(),
            access_row_column: "id".to_owned(),
            access_team_column: source_column.clone(),
            access_team_target: if source_column == "id" {
                JoinTarget::RowId
            } else {
                JoinTarget::Column
            },
            from: pending.from,
            access_filters: remaining_filters.clone(),
            edge_table: pending.edge_table,
            edge_member_column: pending.edge_member_column,
            edge_parent_column: pending.edge_parent_column,
            edge_filters: pending.edge_filters,
            bound: pending.bound,
            seed: pending.seed,
        });
    }
    if !lowered.reachable.is_empty() {
        for reachable in lowered.reachable {
            query.reachable.push(reachable);
        }
        return Ok(query);
    }

    let lowered_table = lowered.table.ok_or_else(|| {
        err(
            policy_path(table, path),
            "core schema scalar Gather output must be consumed by an access join",
        )
    })?;

    if !lowered.joins.is_empty() {
        // The oriented root is the row correlated to the protected row.
        // Its joins remain nested beneath that root; replacing
        // it with the first nested join loses the FK relation and produces a
        // `JoinNotRefCompatible` plan (for example task.block -> member.id).
        // Lift outer correlations on a nested join through its equality edge,
        // so `member.workspace = outer.workspace` constrains the root block's
        // workspace without publishing any proof carrier.
        for (index, nested) in lowered.joins.iter_mut().enumerate() {
            if lowered
                .outer_correlations
                .keys()
                .any(|route| route.first() == Some(&index) && route.len() > 1)
            {
                return Err(err(
                    policy_path(table, path),
                    "core schema ExistsRel does not yet support outer correlations beyond one nested join",
                ));
            }
            let outer = lowered
                .outer_correlations
                .remove(&vec![index])
                .unwrap_or_default();
            if outer.is_empty() {
                continue;
            }
            let source_column = nested.source_column.clone().ok_or_else(|| {
                err(
                    policy_path(table, path),
                    "core schema ExistsRel nested join is missing its source column",
                )
            })?;
            for correlation in &outer {
                if correlation.join_column != nested.on_column {
                    return Err(err(
                        policy_path(table, path),
                        format!(
                            "Correlating `{hop}.{column}` with this row's `{outer}` is not \
                             supported in policies yet: `{hop}` is joined past the first table \
                             of this `exists` (through `hopTo`, a relation-qualified key or a \
                             join), and such a table can only be correlated with the protected \
                             row on its join key `{hop}.{key}`. Correlate on columns of \
                             `{start}` instead.",
                            hop = nested.table,
                            column = correlation.join_column,
                            outer = correlation.source_column,
                            key = nested.on_column,
                            start = lowered_table,
                        ),
                    ));
                }
                correlated_filters.push(JoinCorrelation {
                    join_column: source_column.clone(),
                    source_column: correlation.source_column.clone(),
                });
            }
            for correlation in &outer {
                let Some(position) = nested
                    .correlated_filters
                    .iter()
                    .position(|candidate| candidate == correlation)
                else {
                    return Err(err(
                        policy_path(table, path),
                        "core schema ExistsRel lost an outer correlation during lowering",
                    ));
                };
                nested.correlated_filters.remove(position);
            }
        }
        if !lowered.outer_correlations.is_empty() {
            return Err(err(
                policy_path(table, path),
                "core schema ExistsRel has an unresolved outer correlation after lowering",
            ));
        }
        query.joins.push(JoinVia {
            table: lowered_table.clone(),
            on_column: correlation_column.clone(),
            target: if correlation_column == "id" {
                JoinTarget::RowId
            } else {
                JoinTarget::Column
            },
            source_column: Some(source_column),
            source_lookup: None,
            correlated_filters,
            filters: remaining_filters,
            nested_joins: lowered.joins,
        });
        return Ok(query);
    }

    if !lowered.outer_correlations.is_empty() {
        return Err(err(
            policy_path(table, path),
            "core schema ExistsRel has an unresolved outer correlation after lowering",
        ));
    }

    let filters = lowered
        .filters
        .into_iter()
        .map(|filter| filter.predicate)
        .collect::<Vec<_>>();
    if correlation_column == "id" {
        Ok(query.join_via_row_id_with_correlations(
            lowered_table,
            source_column,
            correlated_filters,
            filters,
        ))
    } else {
        Ok(query.join_via_column_with_correlations(
            lowered_table,
            correlation_column,
            source_column,
            correlated_filters,
            filters,
        ))
    }
}

/// Resolve a column before dropping its relation scope from the core join tree.
fn resolve_rel_column_route(
    table: &TableName,
    path: &str,
    lowered: &LoweredRel,
    column: &RelationColumnRef,
) -> Result<Vec<usize>, SchemaConversionError> {
    let Some(scope) = column.scope.as_deref() else {
        return Ok(Vec::new());
    };
    match lowered.scope_paths.get(scope) {
        Some(Some(route)) => Ok(route.clone()),
        Some(None) => Err(err(
            policy_path(table, path),
            format!("ExistsRel column scope '{scope}' is ambiguous; use distinct aliases"),
        )),
        None => Err(err(
            policy_path(table, path),
            format!("ExistsRel column references unknown scope '{scope}'"),
        )),
    }
}

/// Assign conjuncts to their source before converting scoped columns to local names.
/// OR/NOT expressions must stay intact: distributing them between existence joins
/// would change which combinations of rows can authorize the protected row.
fn append_scoped_rel_predicate(
    table: &TableName,
    path: &str,
    lowered: &mut LoweredRel,
    predicate: &RelationPredicate,
) -> Result<(), SchemaConversionError> {
    if let RelationPredicate::And(children) = predicate {
        for child in children {
            append_scoped_rel_predicate(table, path, lowered, child)?;
        }
        return Ok(());
    }
    let mut columns = Vec::new();
    collect_rel_predicate_columns(predicate, &mut columns);
    let mut routes = BTreeSet::new();
    for column in columns {
        let route = resolve_rel_column_route(table, path, lowered, column)?;
        routes.insert(route);
    }
    if routes.len() > 1 {
        return Err(err(
            policy_path(table, path),
            "ExistsRel Boolean filters spanning multiple sources are not supported",
        ));
    }
    let route = routes.into_iter().next().unwrap_or_default();
    let filters = rel_predicate_to_policy(table, path, predicate)?;
    if route.is_empty() {
        lowered.filters.extend(filters);
    } else {
        let mut joins = &mut lowered.joins;
        for (position, index) in route.iter().enumerate() {
            let join = &mut joins[*index];
            if position + 1 == route.len() {
                for filter in filters {
                    match (filter.column, filter.value) {
                        (Some(join_column), Some(LoweredRelValue::OuterRow(source_column))) => {
                            let correlation = JoinCorrelation {
                                join_column,
                                source_column,
                            };
                            join.correlated_filters.push(correlation.clone());
                            lowered
                                .outer_correlations
                                .entry(route.clone())
                                .or_default()
                                .push(correlation);
                        }
                        _ => join.filters.push(filter.predicate),
                    }
                }
                return Ok(());
            }
            joins = &mut join.nested_joins;
        }
    }
    Ok(())
}

fn collect_rel_predicate_columns<'a>(
    predicate: &'a RelationPredicate,
    columns: &mut Vec<&'a RelationColumnRef>,
) {
    match predicate {
        RelationPredicate::And(children) | RelationPredicate::Or(children) => {
            for child in children {
                collect_rel_predicate_columns(child, columns);
            }
        }
        RelationPredicate::Not(child) => collect_rel_predicate_columns(child, columns),
        RelationPredicate::Cmp { left, .. }
        | RelationPredicate::Contains { left, .. }
        | RelationPredicate::StartsWith { left, .. }
        | RelationPredicate::EndsWith { left, .. }
        | RelationPredicate::In { left, .. } => columns.push(left),
        RelationPredicate::IsNull { column } | RelationPredicate::IsNotNull { column } => {
            columns.push(column)
        }
        RelationPredicate::Removed(removed) => match *removed {},
        RelationPredicate::True | RelationPredicate::False => {}
    }
}

fn lower_exists_rel(
    schema: &Schema,
    table: &TableName,
    path: &str,
    rel: &RelationExpr,
) -> Result<LoweredRel, SchemaConversionError> {
    match rel {
        RelationExpr::TableScan { table, alias } => Ok(LoweredRel {
            scope_paths: BTreeMap::from([(
                alias.clone().unwrap_or_else(|| table.as_str().to_owned()),
                Some(Vec::new()),
            )]),
            table: Some(table.as_str().to_owned()),
            filters: Vec::new(),
            joins: Vec::new(),
            outer_correlations: BTreeMap::new(),
            reachable: Vec::new(),
            pending_reachable: None,
        }),
        RelationExpr::Filter { input, predicate } => {
            let mut lowered = lower_exists_rel(schema, table, path, input)?;
            append_scoped_rel_predicate(table, path, &mut lowered, predicate)?;
            Ok(lowered)
        }
        RelationExpr::Project { input, .. } => lower_exists_rel(schema, table, path, input),
        RelationExpr::Gather {
            seed,
            step,
            frontier_key,
            bound,
            dedupe_key,
        } => {
            let shape = crate::query::recognize_relation_gather(
                seed,
                step,
                frontier_key,
                bound,
                dedupe_key,
            )
            .map_err(|message| {
                err(
                    policy_path(table, path),
                    message.replace("not supported yet", "not supported in policies yet"),
                )
            })?;
            lower_gather_rel(schema, table, path, &shape)
        }
        RelationExpr::Join {
            left,
            right,
            on,
            join_kind,
        } => {
            if *join_kind != RelationJoinKind::Inner {
                return Err(err(
                    policy_path(table, path),
                    "core schema ExistsRel policies only support inner joins",
                ));
            }
            let mut left = lower_exists_rel(schema, table, path, left)?;
            let right = lower_exists_rel(schema, table, path, right)?;
            // Only a Gather on the left feeds the access join below; one on the
            // right would otherwise be dropped, leaving a plain join that
            // authorizes without the reachability check.
            if right.pending_reachable.is_some() {
                return Err(err(
                    policy_path(table, path),
                    "Gather on the right side of a join is not supported in policies yet",
                ));
            }
            let Some(primary_on) = on.first() else {
                return Err(err(
                    policy_path(table, path),
                    "core schema ExistsRel joins require at least one column equality",
                ));
            };
            let source_route = resolve_rel_column_route(table, path, &left, &primary_on.left)?;
            for condition in on {
                let condition_source_route =
                    resolve_rel_column_route(table, path, &left, &condition.left)?;
                if condition_source_route != source_route {
                    return Err(err(
                        policy_path(table, path),
                        "core schema ExistsRel join equalities must use one left-side source",
                    ));
                }
                let target_route = resolve_rel_column_route(table, path, &right, &condition.right)?;
                if !target_route.is_empty() {
                    return Err(err(
                        policy_path(table, path),
                        "core schema ExistsRel join target must be the right relation's root source",
                    ));
                }
            }
            if let Some(pending) = left.pending_reachable.take() {
                if on.len() > 1 {
                    return Err(err(
                        policy_path(table, path),
                        "compound joins from Gather are not supported in policies yet",
                    ));
                }
                if primary_on.left.column != "id" {
                    return Err(err(
                        policy_path(table, path),
                        "core schema ExistsRel reachable joins must join from reachable id",
                    ));
                }
                let right_table = right.table.clone().ok_or_else(|| {
                    err(
                        policy_path(table, path),
                        "core schema ExistsRel reachable access must be a row-producing relation",
                    )
                })?;
                // The protected row is correlated above this join, where the
                // access rows are keyed; a correlation here would be lowered as
                // its placeholder `true`, and an access-side join would be lost.
                if left
                    .filters
                    .iter()
                    .chain(&right.filters)
                    .any(|filter| matches!(filter.value, Some(LoweredRelValue::OuterRow(_))))
                {
                    return Err(err(
                        policy_path(table, path),
                        "Gather access rows correlated with the protected row below their join are not supported in policies yet",
                    ));
                }
                if !right.joins.is_empty() || !left.joins.is_empty() {
                    return Err(err(
                        policy_path(table, path),
                        "Gather access rows joined to further tables are not supported in policies yet",
                    ));
                }
                let mut reachable = crate::query::ReachableVia {
                    access_table: right_table,
                    access_row_column: "__pending_outer_row".to_owned(),
                    access_team_column: primary_on.right.column.clone(),
                    access_team_target: if primary_on.right.column == "id" {
                        JoinTarget::RowId
                    } else {
                        JoinTarget::Column
                    },
                    from: pending.from,
                    access_filters: right
                        .filters
                        .iter()
                        .map(|filter| filter.predicate.clone())
                        .collect(),
                    edge_table: pending.edge_table,
                    edge_member_column: pending.edge_member_column,
                    edge_parent_column: pending.edge_parent_column,
                    edge_filters: pending.edge_filters,
                    bound: pending.bound,
                    seed: pending.seed,
                };
                reachable
                    .access_filters
                    .extend(left.filters.iter().map(|filter| filter.predicate.clone()));
                return Ok(LoweredRel {
                    // Filters above this access join constrain the access rows,
                    // not the scalar frontier produced by Gather.
                    scope_paths: right.scope_paths,
                    table: left.table,
                    filters: Vec::new(),
                    joins: left.joins,
                    outer_correlations: left.outer_correlations,
                    reachable: {
                        let mut reachables = left.reachable;
                        reachables.extend(right.reachable);
                        reachables.push(reachable);
                        reachables
                    },
                    pending_reachable: None,
                });
            }

            let mut correlated_filters = on
                .iter()
                .skip(1)
                .map(|condition| JoinCorrelation {
                    join_column: condition.right.column.clone(),
                    source_column: condition.left.column.clone(),
                })
                .collect::<Vec<_>>();
            let mut direct_outer_correlations = Vec::new();
            let filters = right
                .filters
                .into_iter()
                .filter_map(|filter| match (filter.column, filter.value) {
                    (Some(join_column), Some(LoweredRelValue::OuterRow(source_column))) => {
                        let correlation = JoinCorrelation {
                            join_column,
                            source_column,
                        };
                        correlated_filters.push(correlation.clone());
                        direct_outer_correlations.push(correlation);
                        None
                    }
                    _ => Some(filter.predicate),
                })
                .collect();
            let right_table = right.table.ok_or_else(|| {
                err(
                    policy_path(table, path),
                    "core schema ExistsRel joins require a row-producing right relation",
                )
            })?;
            let mut join_route = source_route;
            let join_index = {
                let mut joins = &mut left.joins;
                for index in &join_route {
                    joins = &mut joins[*index].nested_joins;
                }
                joins.len()
            };
            join_route.push(join_index);
            let mut right_outer_correlations = right
                .outer_correlations
                .into_iter()
                .map(|(route, correlations)| {
                    let mut full_route = join_route.clone();
                    full_route.extend(route);
                    (full_route, correlations)
                })
                .collect::<Vec<_>>();
            if !direct_outer_correlations.is_empty() {
                right_outer_correlations.push((join_route.clone(), direct_outer_correlations));
            }
            let join = JoinVia {
                table: right_table,
                on_column: primary_on.right.column.clone(),
                target: if primary_on.right.column == "id" {
                    JoinTarget::RowId
                } else {
                    JoinTarget::Column
                },
                source_column: Some(primary_on.left.column.clone()),
                source_lookup: None,
                correlated_filters,
                filters,
                nested_joins: right.joins,
            };
            {
                let mut joins = &mut left.joins;
                for index in &join_route[..join_route.len() - 1] {
                    joins = &mut joins[*index].nested_joins;
                }
                joins.push(join);
            }
            left.outer_correlations.extend(right_outer_correlations);
            for (scope, route) in right.scope_paths {
                let route = route.map(|route| {
                    let mut full_route = join_route.clone();
                    full_route.extend(route);
                    full_route
                });
                left.scope_paths
                    .entry(scope)
                    .and_modify(|route| *route = None)
                    .or_insert(route);
            }
            left.reachable.extend(right.reachable);
            Ok(left)
        }
        RelationExpr::Union { .. } => Err(err(
            policy_path(table, path),
            "core schema ExistsRel policies do not support Union yet",
        )),
        RelationExpr::Distinct { .. }
        | RelationExpr::OrderBy { .. }
        | RelationExpr::Offset { .. }
        | RelationExpr::Limit { .. } => Err(unsupported_exists_rel_output_step(table, path)),
    }
}

/// Existence ignores row order and multiplicity, and a row window has no
/// meaning without an order, so these query output steps are not policy syntax.
fn unsupported_exists_rel_output_step(table: &TableName, path: &str) -> SchemaConversionError {
    err(
        policy_path(table, path),
        "core schema ExistsRel policies do not support Distinct, OrderBy, Offset or Limit",
    )
}

/// Policy relation literals are typed public values in their JSON envelope.
fn lower_gather_rel(
    schema: &Schema,
    table: &TableName,
    path: &str,
    shape: &crate::query::RelationGatherShape<'_>,
) -> Result<LoweredRel, SchemaConversionError> {
    let (from, seed) = lower_gather_seed(table, path, &shape.seed)?;
    let step = &shape.step;
    let edge_filters = uncorrelated_gather_filters(
        table,
        path,
        rel_predicates_to_policy(table, path, &step.filters)?,
        "Gather edge filters",
    )?
    .into_iter()
    .map(|filter| filter.predicate)
    .collect();
    let output_table = step.output_table.map(str::to_owned);
    // A scalar frontier has no materialized output table, but its projected
    // FK still identifies the logical source used by scoped joins from Gather.
    // Keep this separate from `table`: setting that would turn the key-only
    // frontier into a row-producing relation and change reachability semantics.
    let output_scope = output_table.clone().or_else(|| {
        schema
            .get(&TableName::new(step.edge_table))?
            .columns
            .columns
            .iter()
            .find(|column| column.name.as_str() == step.parent_column)?
            .references
            .as_ref()
            .map(|table| table.as_str().to_owned())
    });
    let seed = if output_table.as_deref() == Some(seed.table.as_str())
        && seed.user_column.as_deref() == Some("id")
        && seed.team_column == "id"
        && seed.filters.is_empty()
    {
        None
    } else {
        Some(seed)
    };
    Ok(LoweredRel {
        scope_paths: output_scope
            .as_ref()
            .map(|table| (table.clone(), Some(Vec::new())))
            .into_iter()
            .collect(),
        table: output_table,
        filters: Vec::new(),
        joins: Vec::new(),
        outer_correlations: BTreeMap::new(),
        reachable: Vec::new(),
        pending_reachable: Some(PendingReachable {
            from,
            seed,
            edge_table: step.edge_table.to_owned(),
            edge_member_column: step.member_column.clone(),
            edge_parent_column: step.parent_column.clone(),
            edge_filters,
            bound: shape.bound.clone(),
        }),
    })
}

/// Policy seeds start from the session: one seed filter compares a seed
/// column to a claim, and that claim keys the walk.
fn lower_gather_seed(
    table: &TableName,
    path: &str,
    seed: &crate::query::RelationGatherSeed<'_>,
) -> Result<(Operand, crate::query::ReachableSeed), SchemaConversionError> {
    let lowered_filters = uncorrelated_gather_filters(
        table,
        path,
        rel_predicates_to_policy(table, path, &seed.filters)?,
        "Gather seed filters",
    )?;
    let seed_index = lowered_filters
        .iter()
        .position(|filter| {
            matches!(filter.predicate, Predicate::Eq(..))
                && matches!(
                    filter.value,
                    Some(LoweredRelValue::Operand(Operand::Claim(_)))
                )
        })
        .ok_or_else(|| {
            err(
                policy_path(table, path),
                "Gather same-table seeds require one claim-keyed equality filter",
            )
        })?;
    let seed_filter = &lowered_filters[seed_index];
    let Some(user_column) = seed_filter.column.clone() else {
        return Err(err(
            policy_path(table, path),
            "Gather seed claim filter must name a seed-table column",
        ));
    };
    let Some(LoweredRelValue::Operand(Operand::Claim(user_claim))) = seed_filter.value.clone()
    else {
        return Err(err(
            policy_path(table, path),
            "Gather seed claim filter must compare against a claim",
        ));
    };
    let filters = lowered_filters
        .into_iter()
        .enumerate()
        .filter_map(|(index, filter)| (index != seed_index).then_some(filter.predicate))
        .collect();
    Ok((
        Operand::Claim(user_claim.clone()),
        crate::query::ReachableSeed {
            table: seed.table.to_owned(),
            user_column: Some(user_column),
            user_claim: Some(user_claim),
            team_column: seed.team_column.clone(),
            filters,
        },
    ))
}

/// A walk's seed and edge filters cannot join the protected row: lowering
/// such a correlation as its placeholder `true` would drop the restriction
/// and widen the policy, so it is rejected.
fn uncorrelated_gather_filters(
    table: &TableName,
    path: &str,
    filters: Vec<LoweredRelPredicate>,
    what: &str,
) -> Result<Vec<LoweredRelPredicate>, SchemaConversionError> {
    if filters
        .iter()
        .any(|filter| matches!(filter.value, Some(LoweredRelValue::OuterRow(_))))
    {
        return Err(err(
            policy_path(table, path),
            format!("{what} correlated with the protected row are not supported in policies yet"),
        ));
    }
    Ok(filters)
}

fn rel_predicate_to_policy(
    table: &TableName,
    path: &str,
    predicate: &RelationPredicate,
) -> Result<Vec<LoweredRelPredicate>, SchemaConversionError> {
    let conjuncts = crate::query::lower_relation_conjuncts(predicate, &mut |value| {
        rel_value_to_policy_operand(table, path, value).map_err(|error| error.message)
    })
    .map_err(|message| policy_error(table, path, message))?;
    Ok(conjuncts
        .into_iter()
        .map(|conjunct| LoweredRelPredicate {
            predicate: conjunct.predicate,
            column: conjunct.column.map(|column| column.column.clone()),
            value: conjunct.value,
        })
        .collect())
}

fn rel_predicates_to_policy(
    table: &TableName,
    path: &str,
    predicates: &[&RelationPredicate],
) -> Result<Vec<LoweredRelPredicate>, SchemaConversionError> {
    let mut lowered = Vec::new();
    for predicate in predicates {
        lowered.extend(rel_predicate_to_policy(table, path, predicate)?);
    }
    Ok(lowered)
}

fn rel_value_to_policy_operand(
    table: &TableName,
    path: &str,
    value: &RelationValueRef,
) -> Result<LoweredRelValue, SchemaConversionError> {
    match value {
        RelationValueRef::Literal(literal) => Ok(LoweredRelValue::Operand(Operand::Literal(
            crate::query::relation_literal_to_record_value(literal)
                .map_err(|message| policy_error(table, path, message))?,
        ))),
        RelationValueRef::SessionRef(path_segments) => Ok(LoweredRelValue::Operand(
            convert_session_path_operand(table, path, path_segments)?,
        )),
        RelationValueRef::OuterColumn(RelationColumnRef { column, .. }) => {
            Ok(LoweredRelValue::OuterRow(column.clone()))
        }
        RelationValueRef::RowId(RelationRowIdRef::Outer) => {
            Ok(LoweredRelValue::OuterRow("id".to_owned()))
        }
        // A gather step's one frontier equality is consumed by the gather
        // recognizer; any other frontier read has no walk to bind to.
        RelationValueRef::RowId(RelationRowIdRef::Frontier) => Err(err(
            policy_path(table, path),
            "Frontier row-id references outside a gather step are not supported in policies yet",
        )),
        RelationValueRef::RowId(RelationRowIdRef::Current) => Err(err(
            policy_path(table, path),
            "core schema ExistsRel policies do not support Current row-id operands here",
        )),
        RelationValueRef::Param(_) => Err(err(
            policy_path(table, path),
            "core schema ExistsRel policies do not support query parameters",
        )),
        RelationValueRef::FrontierColumn(_) => Err(err(
            policy_path(table, path),
            "core schema ExistsRel policies do not support frontier column operands yet",
        )),
    }
}

/// [`PolicyExpr::InheritsFrom`], expanded: one policy alternative per
/// candidate `T`, each `table_column = table_id(T)` and an existence join
/// on `T` by `T.id = this.<id_column>` whose condition is `T`'s own policy
/// for `operation` (both update clauses for `Update`), lowered as a direct
/// policy of `T`. A candidate without that policy grants nothing. Each
/// alternative is conjoined with every alternative `query` already holds.
#[allow(clippy::too_many_arguments)]
fn append_inherits_from_clause(
    schema: &Schema,
    table: &TableName,
    path: &str,
    query: Query,
    operation: Operation,
    table_column: &str,
    id_column: &str,
    tables: &[String],
    expansion_path: &mut Vec<(String, Operation)>,
) -> Result<Query, SchemaConversionError> {
    let existing = PolicyBranch::alternatives_from_query(query);
    let mut combined = Query::from(table.as_str()).filter(Predicate::Any(Vec::new()));
    for candidate in tables {
        let path = format!("{path}.InheritsFrom[{candidate}]");
        let candidate_name = TableName::new(candidate.clone());
        let candidate_schema = schema.get(&candidate_name).ok_or_else(|| {
            err(
                policy_path(table, &path),
                format!("InheritsFrom names unknown table '{candidate}'"),
            )
        })?;
        let [using, check] = candidate_schema.policies.inherited_clauses(operation);
        let clause = if operation == Operation::Update {
            using.map(|using| PolicyExpr::And(vec![using.clone(), check.unwrap_or(using).clone()]))
        } else {
            using.cloned()
        };
        let Some(clause) = clause else {
            continue;
        };
        let lowered = append_inherited_policy_expanded_fallback(
            schema,
            candidate_schema,
            table,
            &path,
            Query::from(table.as_str()),
            &candidate_name,
            id_column,
            &clause,
            operation,
            expansion_path,
        )?;
        let named = Predicate::Eq(
            Operand::Column(table_column.to_owned()),
            Operand::TableIdentity(candidate.clone()),
        );
        for alternative in PolicyBranch::alternatives_from_query(lowered) {
            for before in &existing {
                combined = combined.policy_branch(PolicyBranch {
                    filters: before
                        .filters
                        .iter()
                        .cloned()
                        .chain(std::iter::once(named.clone()))
                        .chain(alternative.filters.iter().cloned())
                        .collect(),
                    joins: before
                        .joins
                        .iter()
                        .chain(alternative.joins.iter())
                        .cloned()
                        .collect(),
                    reachable: before
                        .reachable
                        .iter()
                        .chain(alternative.reachable.iter())
                        .cloned()
                        .collect(),
                    inherits: before
                        .inherits
                        .iter()
                        .chain(alternative.inherits.iter())
                        .cloned()
                        .collect(),
                });
            }
        }
    }
    Ok(combined)
}

#[allow(clippy::too_many_arguments)]
fn append_inherited_policy(
    schema: &Schema,
    table_schema: &TableSchema,
    table: &TableName,
    path: &str,
    query: Query,
    operation: Operation,
    via_column: &str,
    max_depth: Option<usize>,
    native_select_inherits: bool,
    expansion_path: &mut Vec<(String, Operation)>,
) -> Result<Query, SchemaConversionError> {
    let column = table_schema
        .columns
        .columns
        .iter()
        .find(|column| column.name.as_str() == via_column)
        .ok_or_else(|| {
            err(
                policy_path(table, path),
                format!("INHERITS via_column '{via_column}' was not found"),
            )
        })?;
    let parent_table = column.references.as_ref().ok_or_else(|| {
        err(
            policy_path(table, path),
            format!("INHERITS via_column '{via_column}' has no FK reference"),
        )
    })?;
    let parent_schema = schema.get(parent_table).ok_or_else(|| {
        err(
            policy_path(table, path),
            format!("INHERITS via_column '{via_column}' references unknown table '{parent_table}'"),
        )
    })?;
    let parent_policy = source_operation_policy(parent_schema, operation).ok_or_else(|| {
        err(policy_path(table, path), format!("INHERITS via_column '{via_column}' references table '{parent_table}' without a {operation:?} policy"),
        )
    })?;
    // A top-level SELECT inherit lowers through derivation collapse. When its
    // policy is embedded under INHERITS_REFERENCING, though, an inherit atom
    // would be evaluated against the outer row; expand it into the source join
    // chain instead.
    if operation == Operation::Select && !native_select_inherits {
        if max_depth.is_some() {
            return Err(err(
                policy_path(table, path),
                "bounded SELECT INHERITS under INHERITS_REFERENCING is unsupported because its expanded join chain cannot preserve max_depth",
            ));
        }
        return append_inherited_policy_expanded_fallback(
            schema,
            parent_schema,
            table,
            path,
            query,
            parent_table,
            via_column,
            parent_policy,
            operation,
            expansion_path,
        );
    }

    Ok(match max_depth {
        Some(max_depth) => query.inherits_operation_with_depth(
            via_column,
            convert_inherits_operation(operation),
            max_depth,
        ),
        None => query.inherits_operation(via_column, convert_inherits_operation(operation)),
    })
}

#[allow(clippy::too_many_arguments)]
fn append_inherited_policy_expanded_fallback(
    schema: &Schema,
    parent_schema: &TableSchema,
    table: &TableName,
    path: &str,
    query: Query,
    parent_table: &TableName,
    via_column: &str,
    parent_policy: &PolicyExpr,
    operation: Operation,
    expansion_path: &mut Vec<(String, Operation)>,
) -> Result<Query, SchemaConversionError> {
    let parent_filter = convert_policy_predicate(
        table,
        &format!("{path}.Inherits[{parent_table}]"),
        parent_policy,
    );
    match parent_filter {
        Ok(parent_filter) => {
            Ok(query.join_via_row_id(parent_table.as_str(), via_column, [parent_filter]))
        }
        Err(_) if policy_requires_branch(parent_policy) => {
            let parent_query = convert_expanded_inherited_policy(
                schema,
                parent_schema,
                parent_table,
                &format!("{path}.Inherits[{parent_table}]"),
                parent_policy,
                operation,
                expansion_path,
            )?;
            append_inherited_policy_branches(
                table,
                path,
                query,
                parent_table,
                via_column,
                parent_query,
            )
        }
        Err(err) => Err(err),
    }
}

fn append_inherited_policy_branches(
    table: &TableName,
    path: &str,
    mut query: Query,
    parent_table: &TableName,
    via_column: &str,
    parent_query: Query,
) -> Result<Query, SchemaConversionError> {
    query = query.filter(Predicate::Any(Vec::new()));
    let branches = PolicyBranch::alternatives_from_query(parent_query);

    for (index, branch) in branches.into_iter().enumerate() {
        let branch_query = inherited_parent_branch_to_child_query(
            table,
            path,
            parent_table,
            via_column,
            index,
            branch,
        )?;
        for branch in PolicyBranch::alternatives_from_query(branch_query) {
            query = query.policy_branch(branch);
        }
    }
    Ok(query)
}

fn inherited_parent_branch_to_child_query(
    table: &TableName,
    path: &str,
    parent_table: &TableName,
    via_column: &str,
    index: usize,
    branch: PolicyBranch,
) -> Result<Query, SchemaConversionError> {
    if !branch.reachable.is_empty() {
        return Err(err(
            format!("$.{}.{}.InheritsBranch[{index}]", table.as_str(), path),
            "core schema policies do not support inherited SELECT branches with reachability yet",
        ));
    }
    let mut query = Query::from(table.as_str());
    if !branch.filters.is_empty() {
        query = query.join_via_row_id(parent_table.as_str(), via_column, branch.filters);
    }
    for join in branch.joins {
        let JoinVia {
            table: join_table,
            on_column,
            target,
            source_column,
            source_lookup,
            correlated_filters,
            filters,
            nested_joins,
        } = join;
        let source_column = source_lookup
            .as_ref()
            .map(|lookup| lookup.row_id_source_column.clone())
            .or(source_column);
        query = match target {
            JoinTarget::Uncorrelated => {
                // An independent parent proof still requires the referenced
                // parent row to exist. It cannot authorize a dangling FK.
                query = query.join_via_row_id(parent_table.as_str(), via_column, Vec::new());
                query
                    .joins
                    .push(uncorrelated_exists_join(join_table, filters, nested_joins));
                query
            }
            JoinTarget::Column => {
                if let Some(source_column) = source_column {
                    let source_lookup = JoinSourceLookup {
                        table: parent_table.as_str().to_owned(),
                        row_id_source_column: via_column.to_owned(),
                        value_column: source_column,
                    };
                    let mut query = query;
                    query.joins.push(JoinVia {
                        table: join_table,
                        on_column,
                        target: JoinTarget::Column,
                        source_column: Some(source_lookup.value_column.clone()),
                        source_lookup: Some(source_lookup),
                        correlated_filters,
                        filters,
                        nested_joins,
                    });
                    query
                } else {
                    let mut query = query.join_via_column(
                        join_table,
                        on_column,
                        via_column.to_owned(),
                        filters,
                    );
                    if let Some(last) = query.joins.last_mut() {
                        last.correlated_filters = correlated_filters;
                        last.nested_joins = nested_joins;
                    }
                    query
                }
            }
            JoinTarget::RowId => {
                if let Some(source_column) = source_column {
                    let source_lookup = JoinSourceLookup {
                        table: parent_table.as_str().to_owned(),
                        row_id_source_column: via_column.to_owned(),
                        value_column: source_column,
                    };
                    let mut query = query;
                    query.joins.push(JoinVia {
                        table: join_table,
                        on_column,
                        target: JoinTarget::RowId,
                        source_column: Some(source_lookup.value_column.clone()),
                        source_lookup: Some(source_lookup),
                        correlated_filters,
                        filters,
                        nested_joins,
                    });
                    query
                } else {
                    if join_table != parent_table.as_str() {
                        return Err(err(
                            format!("$.{}.{}.InheritsBranch[{index}]", table.as_str(), path),
                            "core schema policies do not support inherited SELECT row-id joins to non-parent tables yet",
                        ));
                    }
                    let mut query =
                        query.join_via_row_id(join_table, via_column.to_owned(), filters);
                    if let Some(last) = query.joins.last_mut() {
                        last.correlated_filters = correlated_filters;
                        last.nested_joins = nested_joins;
                    }
                    query
                }
            }
        };
    }
    Ok(query)
}

fn convert_policy_predicate(
    table: &TableName,
    path: &str,
    expr: &PolicyExpr,
) -> Result<Predicate, SchemaConversionError> {
    match expr {
        PolicyExpr::True => Ok(Predicate::All(Vec::new())),
        PolicyExpr::False => Ok(Predicate::Any(Vec::new())),
        PolicyExpr::And(exprs) => exprs
            .iter()
            .enumerate()
            .map(|(index, expr)| {
                convert_policy_predicate(table, &format!("{path}.And[{index}]"), expr)
            })
            .collect::<Result<Vec<_>, _>>()
            .map(Predicate::All),
        PolicyExpr::Or(exprs) => exprs
            .iter()
            .enumerate()
            .map(|(index, expr)| {
                convert_policy_predicate(table, &format!("{path}.Or[{index}]"), expr)
            })
            .collect::<Result<Vec<_>, _>>()
            .map(Predicate::Any),
        PolicyExpr::Not(expr) => Ok(Predicate::Not(Box::new(convert_policy_predicate(
            table,
            &format!("{path}.Not"),
            expr,
        )?))),
        PolicyExpr::Cmp { column, op, value } => {
            let column = author_session_column(table, path, column, op, value)?;
            let left = Operand::Column(column.into_owned());
            if matches!(value, PolicyValue::Literal(Value::Null)) {
                // Match `session_where`: equality against the public NULL
                // literal is the ergonomic spelling of a null test.
                match op {
                    CmpOp::Eq => return Ok(Predicate::IsNull(left)),
                    CmpOp::Ne => {
                        return Ok(Predicate::Not(Box::new(Predicate::IsNull(left))));
                    }
                    CmpOp::Lt | CmpOp::Le | CmpOp::Gt | CmpOp::Ge => {}
                }
            }
            let right = convert_policy_operand(table, path, value)?;
            Ok(match op {
                CmpOp::Eq => Predicate::Eq(left, right),
                CmpOp::Ne => Predicate::Ne(left, right),
                CmpOp::Lt => Predicate::Lt(left, right),
                CmpOp::Le => Predicate::Lte(left, right),
                CmpOp::Gt => Predicate::Gt(left, right),
                CmpOp::Ge => Predicate::Gte(left, right),
            })
        }
        PolicyExpr::SessionCmp {
            path: path_segments,
            op,
            value,
        } => {
            let left = convert_session_path_operand(table, path, path_segments)?;
            if matches!(value, Value::Null) {
                match op {
                    CmpOp::Eq => return Ok(Predicate::IsNull(left)),
                    CmpOp::Ne => {
                        return Ok(Predicate::Not(Box::new(Predicate::IsNull(left))));
                    }
                    _ => {}
                }
            }
            let right = Operand::Literal(convert_policy_literal(table, path, value)?);
            Ok(match op {
                CmpOp::Eq => Predicate::Eq(left, right),
                CmpOp::Ne => Predicate::Ne(left, right),
                CmpOp::Lt | CmpOp::Le | CmpOp::Gt | CmpOp::Ge => {
                    return Err(err(
                        policy_path(table, path),
                        "core schema policies only support Eq/Ne SessionCmp operators yet",
                    ));
                }
            })
        }
        PolicyExpr::SessionIsNull { path: segments } => Ok(Predicate::IsNull(
            convert_session_path_operand(table, path, segments)?,
        )),
        PolicyExpr::SessionIsNotNull { path: segments } => Ok(Predicate::Not(Box::new(
            Predicate::IsNull(convert_session_path_operand(table, path, segments)?),
        ))),
        PolicyExpr::IsNull { column } => Ok(Predicate::IsNull(Operand::Column(column.clone()))),
        PolicyExpr::IsNotNull { column } => Ok(Predicate::Not(Box::new(Predicate::IsNull(
            Operand::Column(column.clone()),
        )))),
        PolicyExpr::Contains { column, value } => Ok(Predicate::Contains(
            Operand::Column(column.clone()),
            convert_policy_operand(table, path, value)?,
        )),
        PolicyExpr::In {
            column,
            session_path,
        } => Ok(Predicate::Contains(
            convert_session_path_operand(table, path, session_path)?,
            Operand::Column(column.clone()),
        )),
        PolicyExpr::InList { column, values } => values
            .iter()
            .enumerate()
            .map(|(index, value)| {
                convert_policy_operand(table, &format!("{path}.InList[{index}]"), value)
            })
            .collect::<Result<Vec<_>, _>>()
            .map(|values| Predicate::In(Operand::Column(column.clone()), values)),
        PolicyExpr::SessionContains {
            path: segments,
            value,
        } => Ok(Predicate::Contains(
            convert_session_path_operand(table, path, segments)?,
            Operand::Literal(convert_policy_literal(table, path, value)?),
        )),
        PolicyExpr::SessionInList {
            path: path_segments,
            values,
        } => values
            .iter()
            .enumerate()
            .map(|(index, value)| {
                convert_policy_literal(table, &format!("{path}.SessionInList[{index}]"), value)
                    .map(Operand::Literal)
            })
            .collect::<Result<Vec<_>, _>>()
            .and_then(|values| {
                convert_session_path_operand(table, path, path_segments)
                    .map(|operand| Predicate::In(operand, values))
            }),
        // The lowered form is the query form, read outside any write check,
        // where the node is false (only a unit's write checks evaluate it).
        PolicyExpr::InsertedByThisTransaction => Ok(Predicate::Any(Vec::new())),
        PolicyExpr::InheritsFrom { .. } => Err(err(
            policy_path(table, path),
            "core schema policies support `InheritsFrom` only as a conjunct or disjunct, \
             not as a plain predicate (under `Not`)",
        )),
        PolicyExpr::SelfRead | PolicyExpr::AtVersion(_) => {
            Err(err(policy_path(table, path), HISTORY_ONLY_NODES))
        }
        other => Err(err(
            policy_path(table, path),
            format!("core schema policies do not support {other:?} yet"),
        )),
    }
}

fn convert_policy_operand(
    table: &TableName,
    path: &str,
    value: &PolicyValue,
) -> Result<Operand, SchemaConversionError> {
    match value {
        PolicyValue::SessionRef(path_segments) => {
            convert_session_path_operand(table, path, path_segments)
        }
        PolicyValue::Literal(value) => Ok(Operand::Literal(convert_policy_literal(
            table, path, value,
        )?)),
        // The name, not the identity: the lowering stays a pure function of
        // the schema, and the SQL compiler binds the identity.
        PolicyValue::TableIdentity { table } => Ok(Operand::TableIdentity(table.clone())),
    }
}

/// The column an author record compared with a session value is
/// compared by: `$createdBy` with `session.user` by its account (every
/// identity linked to the account matches), `$createdBy.identity` with
/// `session.identity` as itself. Any other pairing is refused, naming the
/// forms that compare.
fn author_session_column<'a>(
    table: &TableName,
    path: &str,
    column: &'a str,
    op: &CmpOp,
    value: &PolicyValue,
) -> Result<std::borrow::Cow<'a, str>, SchemaConversionError> {
    use std::borrow::Cow;
    let PolicyValue::SessionRef(session) = value else {
        return Ok(Cow::Borrowed(column));
    };
    let ordered = matches!(op, CmpOp::Eq | CmpOp::Ne);
    match author_column_for_session(column, ordered, session, &format!("{op:?}")) {
        Ok(Some(column)) => Ok(Cow::Owned(column)),
        Ok(None) => Ok(Cow::Borrowed(column)),
        Err(message) => Err(err(policy_path(table, path), message)),
    }
}

/// The shared rule for an author record (`$createdBy`, `$updatedBy`,
/// `$deletedBy`, or one's `.identity`) compared with a session path:
/// `Ok(Some(column))` names the column it compares by instead, `Ok(None)`
/// keeps it, and `Err` names the forms that compare. `eq_or_ne` is whether
/// the comparison is Eq or Ne; `op` names it otherwise.
fn author_column_for_session(
    column: &str,
    eq_or_ne: bool,
    session: &[String],
    op: &str,
) -> Result<Option<String>, String> {
    let whole = match column {
        "$createdBy" | "$updatedBy" | "$deletedBy" => true,
        "$createdBy.identity" | "$updatedBy.identity" | "$deletedBy.identity" => false,
        _ => return Ok(None),
    };
    if !eq_or_ne {
        return Err(format!(
            "an author record `{column}` only compares with Eq or Ne, not {op}"
        ));
    }
    let session: Vec<&str> = session.iter().map(String::as_str).collect();
    match (whole, session.as_slice()) {
        (true, ["user"]) => Ok(Some(format!("{column}.account"))),
        (false, ["identity"]) | (_, ["claims", ..]) => Ok(None),
        _ => {
            let record = column.trim_end_matches(".identity");
            Err(format!(
                "comparing `{column}` with `session.{}`: compare `{record}` with \
                 `session.user` (the account) or `{record}.identity` with \
                 `session.identity` (the exact login)",
                session.join(".")
            ))
        }
    }
}

/// Rewrite every author record compared with a session path inside a
/// relation by [`author_column_for_session`], as plain policy comparisons
/// are, so `{ $createdBy: session.user }` reads the same inside a relation.
fn normalize_author_relation(rel: &mut RelationExpr) -> Result<(), String> {
    match rel {
        RelationExpr::TableScan { .. } => Ok(()),
        RelationExpr::Filter { input, predicate } => {
            normalize_author_relation(input)?;
            normalize_author_relation_predicate(predicate)
        }
        RelationExpr::Union { inputs } => inputs
            .iter_mut()
            .try_for_each(|arm| normalize_author_relation(&mut arm.input)),
        RelationExpr::Join { left, right, .. } => {
            normalize_author_relation(left)?;
            normalize_author_relation(right)
        }
        RelationExpr::Gather { seed, step, .. } => {
            normalize_author_relation(seed)?;
            normalize_author_relation(step)
        }
        RelationExpr::Project { input, .. }
        | RelationExpr::Distinct { input, .. }
        | RelationExpr::OrderBy { input, .. }
        | RelationExpr::Offset { input, .. }
        | RelationExpr::Limit { input, .. } => normalize_author_relation(input),
    }
}

/// [`normalize_author_relation`] for one predicate.
fn normalize_author_relation_predicate(predicate: &mut RelationPredicate) -> Result<(), String> {
    match predicate {
        RelationPredicate::Cmp {
            left,
            op,
            right: RelationValueRef::SessionRef(session),
        } => {
            let eq_or_ne = matches!(
                op,
                crate::query::RelationCmpOp::Eq | crate::query::RelationCmpOp::Ne
            );
            if let Some(column) =
                author_column_for_session(&left.column, eq_or_ne, session, &format!("{op:?}"))?
            {
                left.column = column;
            }
            Ok(())
        }
        RelationPredicate::And(children) | RelationPredicate::Or(children) => children
            .iter_mut()
            .try_for_each(normalize_author_relation_predicate),
        RelationPredicate::Not(child) => normalize_author_relation_predicate(child),
        _ => Ok(()),
    }
}

/// The replacement for a session path `session.user` no longer has:
/// `session.user` is the account itself and `session.identity` the exact
/// login.
pub(crate) fn removed_session_path(path: &[String]) -> Option<&'static str> {
    let parts: Vec<&str> = path.iter().map(String::as_str).collect();
    Some(match parts.as_slice() {
        ["user", "account"] => "session.user, which is the account",
        ["user", "identity"] => "session.identity, the exact login",
        ["user", "identity", "issuer"] => "session.identity.issuer",
        ["user", "identity", "subject"] => "session.identity.subject",
        _ => return None,
    })
}

fn convert_session_path_operand(
    table: &TableName,
    path: &str,
    path_segments: &[String],
) -> Result<Operand, SchemaConversionError> {
    if let Some(replacement) = removed_session_path(path_segments) {
        return Err(err(
            policy_path(table, path),
            format!(
                "session.{} was removed: use {replacement}",
                path_segments.join(".")
            ),
        ));
    }
    if let Some(name) = crate::query::author_claim_path_key(path_segments) {
        return Ok(Operand::Claim(name));
    }
    if path_segments.len() == 1 && PUBLIC_USER_SESSION_PATHS.contains(&path_segments[0].as_str()) {
        return Ok(Operand::Claim(DIRECT_USER_CLAIM.to_owned()));
    }
    if path_segments.len() == 1
        && PUBLIC_AUTH_MODE_SESSION_PATHS.contains(&path_segments[0].as_str())
    {
        return Ok(Operand::Claim(DIRECT_AUTH_MODE_CLAIM.to_owned()));
    }
    if path_segments.len() >= 2 && path_segments[0] == "claims" {
        return Ok(Operand::Claim(
            crate::query::provider_claim_path_operand_key(&path_segments[1..]),
        ));
    }
    Err(err(
        policy_path(table, path),
        format!(
            "core schema policies only support session.user, session.identity, session.authMode, and provider claims through session.claims; got session.{}",
            path_segments.join(".")
        ),
    ))
}

fn convert_policy_literal(
    table: &TableName,
    path: &str,
    value: &Value,
) -> Result<RecordValue, SchemaConversionError> {
    // Recurse here so an error names the offending array element's path.
    if let Value::Array(values) = value {
        return values
            .iter()
            .enumerate()
            .map(|(index, value)| {
                convert_policy_literal(table, &format!("{path}.Array[{index}]"), value)
            })
            .collect::<Result<Vec<_>, _>>()
            .map(RecordValue::Array);
    }
    crate::query::public_value_to_record_value(value)
        .map_err(|message| policy_error(table, path, message))
}

/// A shared relation error, worded for policies.
fn policy_error(table: &TableName, path: &str, message: String) -> SchemaConversionError {
    err(
        policy_path(table, path),
        message.replace("not supported yet", "not supported in policies yet"),
    )
}

fn err(path: impl Into<String>, message: impl Into<String>) -> SchemaConversionError {
    SchemaConversionError::new(path, message)
}

/// The error path of `path` within `table`'s policies.
fn policy_path(table: &TableName, path: &str) -> String {
    format!("$.{}.{path}", table.as_str())
}

/// An error about `column` of `table`, reported at `$.<table>.<column>`.
fn column_err(
    table: &TableName,
    column: &str,
    message: impl Into<String>,
) -> SchemaConversionError {
    err(format!("$.{}.{column}", table.as_str()), message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::public_api::policy::{CmpOp, PolicyValue};
    use crate::object::ObjectId;
    use crate::query::RelationProjectColumn;
    use crate::query::provider_claim_operand_key;
    use crate::query::{InheritsOperation, JoinTarget, Operand, Predicate};

    #[test]
    fn rebasing_sibling_routes_accounts_for_the_removed_join() {
        // Joins [a, b, c] with b (index 1) re-rooted: the reversed edge holds [a, c].
        assert_eq!(rebase_sibling_route(&[0], 1, 4), vec![4, 0]);
        assert_eq!(rebase_sibling_route(&[2], 1, 4), vec![4, 1]);
        assert_eq!(rebase_sibling_route(&[2, 3], 1, 4), vec![4, 1, 3]);
    }

    #[test]
    fn rejects_user_columns_in_the_compiler_aggregate_namespace() {
        let schema = SchemaBuilder::new()
            .table(
                TableSchema::builder("metrics")
                    .column("__jazz_aggregate_sum_score", ColumnType::Integer),
            )
            .build();
        let error =
            convert_public_schema(&schema).expect_err("reserved column must fail conversion");
        assert!(
            error
                .to_string()
                .contains("reserved aggregate-output namespace")
        );
    }

    use crate::model::public_api::types::TableSchemaBuilder;
    use crate::model::public_schema::{
        ColumnDescriptor, ColumnType, PolicyExpr, RowDescriptor, Schema, SchemaBuilder,
        TablePolicies, TableSchema,
    };
    use std::path::PathBuf;
    use uuid::Uuid;

    #[test]
    fn rejects_duplicate_top_level_column_names_at_public_compilation() {
        let schema = SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("items")
                    .column("value", ColumnType::Text)
                    .column("value", ColumnType::Integer),
            )
            .build();

        let error = JazzSchema::new(&schema)
            .expect_err("duplicate top-level column names must fail public compilation");
        assert!(
            error.to_string().starts_with("$.items.columns.value: "),
            "expected the duplicate column declaration path, got {error}"
        );
    }

    #[test]
    fn accepts_same_column_name_in_different_tables_at_public_compilation() {
        let schema = SchemaBuilder::new()
            .table(TableSchemaBuilder::new("items").column("value", ColumnType::Text))
            .table(TableSchemaBuilder::new("counts").column("value", ColumnType::Integer))
            .build();

        let compiled =
            JazzSchema::new(&schema).expect("column names may be reused in different tables");
        for (name, column_type) in [
            ("items", StorageColumnType::String),
            ("counts", StorageColumnType::I32),
        ] {
            let table = compiled
                .tables()
                .iter()
                .find(|table| table.name == name)
                .expect("each declared table must compile");
            assert_eq!(table.columns[0].name, "value");
            assert_eq!(table.columns[0].column_type, column_type);
        }
    }

    #[test]
    fn preserves_invalid_counter_error_before_duplicate_column_error_at_public_compilation() {
        for first_column_name in ["other", "value"] {
            let mut schema = SchemaBuilder::new()
                .table(
                    TableSchemaBuilder::new("items")
                        .column(first_column_name, ColumnType::Integer)
                        .column("value", ColumnType::Text),
                )
                .build();
            schema
                .get_mut(&TableName::new("items"))
                .expect("items table is declared")
                .columns
                .columns[1]
                .merge_strategy = Some(ColumnMergeStrategy::Counter);

            let error = JazzSchema::new(&schema)
                .expect_err("a Text column cannot use the Counter merge strategy");
            assert!(
                error
                    .to_string()
                    .starts_with("$.items.value: Counter merge strategy "),
                "expected the existing column path and Counter error with first column \
                 {first_column_name:?}, got {error}"
            );
        }
    }

    fn schema_with_counter_column(column: ColumnDescriptor) -> Schema {
        Schema::from([(
            TableName::new("counters"),
            TableSchema::new(RowDescriptor::new(vec![
                column.merge_strategy(ColumnMergeStrategy::Counter),
            ])),
        )])
    }

    #[test]
    fn converts_counter_merge_strategy_on_integer_columns() {
        let schema =
            schema_with_counter_column(ColumnDescriptor::new("integer_value", ColumnType::Integer));

        let converted =
            convert_public_schema(&schema).expect("integer counter column must convert");

        assert_eq!(
            converted.tables[0].merge_strategy("integer_value"),
            MergeStrategy::Counter
        );
    }

    #[test]
    fn converts_counter_merge_strategy_on_bigint_columns() {
        let schema =
            schema_with_counter_column(ColumnDescriptor::new("bigint_value", ColumnType::BigInt));

        let converted = convert_public_schema(&schema).expect("bigint counter column must convert");

        assert_eq!(
            converted.tables[0].merge_strategy("bigint_value"),
            MergeStrategy::Counter
        );
    }

    #[test]
    fn rejects_counter_merge_strategy_on_nullable_integer_columns_with_exact_path() {
        let cases = [
            (
                ColumnDescriptor::new("nullable_integer", ColumnType::Integer).nullable(),
                "$.counters.nullable_integer: Counter merge strategy is only supported on non-nullable INTEGER or BIGINT columns",
            ),
            (
                ColumnDescriptor::new("nullable_bigint", ColumnType::BigInt).nullable(),
                "$.counters.nullable_bigint: Counter merge strategy is only supported on non-nullable INTEGER or BIGINT columns",
            ),
        ];

        for (column, expected_error) in cases {
            let schema = schema_with_counter_column(column);
            let error = convert_public_schema(&schema)
                .expect_err("nullable counter column must fail conversion");

            assert_eq!(error.to_string(), expected_error);
        }
    }

    #[test]
    fn rejects_counter_merge_strategy_on_non_integer_columns_with_exact_path() {
        let cases = [
            (
                ColumnDescriptor::new("timestamp_value", ColumnType::Timestamp),
                "$.counters.timestamp_value: Counter merge strategy is only supported on non-nullable INTEGER or BIGINT columns",
            ),
            (
                ColumnDescriptor::new("text_value", ColumnType::Text),
                "$.counters.text_value: Counter merge strategy is only supported on non-nullable INTEGER or BIGINT columns",
            ),
            (
                ColumnDescriptor::new("double_value", ColumnType::Double),
                "$.counters.double_value: Counter merge strategy is only supported on non-nullable INTEGER or BIGINT columns",
            ),
            (
                ColumnDescriptor::new(
                    "array_value",
                    ColumnType::Array {
                        element: Box::new(ColumnType::Text),
                    },
                ),
                "$.counters.array_value: Counter merge strategy is only supported on non-nullable INTEGER or BIGINT columns",
            ),
        ];

        for (column, expected_error) in cases {
            let schema = schema_with_counter_column(column);
            let error = convert_public_schema(&schema)
                .expect_err("non-integer counter column must fail conversion");

            assert_eq!(error.to_string(), expected_error);
        }
    }

    #[test]
    fn compiles_branch_columns_with_the_same_name_and_type_across_tables() {
        let todos = TableSchemaBuilder::new("todos")
            .column("workspace_id", ColumnType::Uuid)
            .branch_by("workspace_id")
            .build();
        let notes = TableSchemaBuilder::new("notes")
            .column("workspace_id", ColumnType::Uuid)
            .branch_by("workspace_id")
            .build();
        let schema = Schema::from([
            (TableName::new("todos"), todos),
            (TableName::new("notes"), notes),
        ]);

        let converted = convert_public_schema(&schema).expect("branch columns compile");
        assert_eq!(
            converted
                .tables
                .iter()
                .map(|table| table.branch_by.len())
                .sum::<usize>(),
            2
        );
    }

    #[test]
    fn latest_only_tables_compile_with_their_retention_as_a_compatible_version() {
        let table = |latest: bool| {
            let table = TableSchemaBuilder::new("presence")
                .column("cursor", ColumnType::Json { schema: None })
                .column_with_default("moves", ColumnType::Integer, Value::Integer(0));
            let table = if latest { table.latest_only() } else { table };
            SchemaBuilder::new().table(table).build()
        };
        let full = convert_public_schema(&table(false)).expect("full history compiles");
        let latest = convert_public_schema(&table(true)).expect("latest-only compiles");

        assert_eq!(full.tables()[0].history, HistoryRetention::Full);
        assert_eq!(latest.tables()[0].history, HistoryRetention::Latest);
        assert_ne!(
            full.version_id(),
            latest.version_id(),
            "a store admits a retention change as a version of its own"
        );
        assert_eq!(
            full.compatibility_id(),
            latest.compatibility_id(),
            "retention changes what nodes keep, not how rows are stored"
        );
    }

    #[test]
    fn latest_only_tables_refuse_branches_and_text_merges() {
        let branched = SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("presence")
                    .column("workspace_id", ColumnType::Uuid)
                    .branch_by("workspace_id")
                    .latest_only(),
            )
            .build();
        assert_eq!(
            convert_public_schema(&branched)
                .expect_err("a latest-only table cannot branch")
                .to_string(),
            "$.presence.branchBy: branchBy is not supported on latest-only tables yet: branch \
             views read frozen bases from history"
        );

        let merged = SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("presence")
                    .column("note", ColumnType::Text)
                    .latest_only(),
            )
            .build();
        let mut merged = merged;
        let table = merged.get_mut(&TableName::new("presence")).unwrap();
        table.columns.columns[0].merge_strategy = Some(ColumnMergeStrategy::Markdown);
        assert_eq!(
            convert_public_schema(&merged)
                .expect_err("a latest-only table cannot text-merge")
                .to_string(),
            "$.presence.note: text merging is not supported on latest-only tables yet: Core \
             merges a write with the version its writer saw, which a latest-only table does not \
             keep"
        );
    }

    #[test]
    fn rejects_same_named_branch_columns_with_different_types() {
        let schema = SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("todos")
                    .column("workspace_id", ColumnType::Uuid)
                    .branch_by("workspace_id"),
            )
            .table(
                TableSchemaBuilder::new("notes")
                    .column("workspace_id", ColumnType::Integer)
                    .branch_by("workspace_id"),
            )
            .build();

        let error = convert_public_schema(&schema).expect_err("conflicting types must fail");
        assert!(error.to_string().contains("same type in every table"));
    }

    #[test]
    fn rejects_missing_and_non_key_encodable_branch_columns() {
        let missing_column = SchemaBuilder::new()
            .table(TableSchemaBuilder::new("todos").branch_by("workspace_id"))
            .build();
        assert!(
            convert_public_schema(&missing_column)
                .expect_err("missing column must fail")
                .to_string()
                .contains("unknown branch column")
        );

        let boolean_column = SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("todos")
                    .column("workspace_id", ColumnType::Boolean)
                    .branch_by("workspace_id"),
            )
            .build();
        assert!(
            convert_public_schema(&boolean_column)
                .expect_err("boolean branch column must fail")
                .to_string()
                .contains("fixed-width integer values")
        );
    }

    #[test]
    fn accepts_string_branch_columns() {
        let schema = SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("todos")
                    .column("branch", ColumnType::Text)
                    .branch_by("branch"),
            )
            .build();

        convert_public_schema(&schema).expect("string branch column must compile");
    }

    fn policy_graph_perf_fixture_dir() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../../../packages/jazz-tools/src/testing/fixtures/policy-graph-perf")
    }

    fn policy_graph_perf_fixture_schema() -> Schema {
        let source =
            std::fs::read_to_string(policy_graph_perf_fixture_dir().join("schema-source.json"))
                .expect("read policy graph perf fixture source");
        let source: serde_json::Value =
            serde_json::from_str(&source).expect("parse policy graph perf fixture source");
        let tables: BTreeMap<TableName, TableSchema> =
            serde_json::from_value(source["mergedSchema"].clone())
                .expect("decode policy graph perf public schema fixture");
        tables.into_iter().collect()
    }

    #[test]
    fn converts_policy_graph_perf_source_deterministically() {
        let source = policy_graph_perf_fixture_schema();
        let converted = convert_public_schema(&source).expect("convert policy graph schema");
        let recompiled = convert_public_schema(converted.public_schema())
            .expect("retained public schema recompiles");

        assert_eq!(converted, recompiled);
        assert_eq!(converted.version_id(), recompiled.version_id());
        assert_eq!(&source, converted.public_schema());
    }

    #[test]
    fn converts_supported_columns_references_and_indexes() {
        let schema = SchemaBuilder::new()
            .table(TableSchema::builder("projects").column("name", ColumnType::Text))
            .table(
                TableSchema::builder("todos")
                    .column("title", ColumnType::Text)
                    .column("done", ColumnType::Boolean)
                    .column("created", ColumnType::Timestamp)
                    .column("score", ColumnType::Double)
                    .column("data", ColumnType::Bytea)
                    .fk_column("project_id", "projects")
                    .index_only(["project_id"]),
            )
            .build();

        let converted = convert_public_schema(&schema).unwrap();
        let todos = converted
            .tables
            .iter()
            .find(|table| table.name == "todos")
            .unwrap();
        assert_eq!(
            todos.references.get("project_id").map(String::as_str),
            Some("projects")
        );
        assert!(todos.indexed_columns.contains("project_id"));
        assert_eq!(
            todos
                .columns
                .iter()
                .find(|column| column.name == "done")
                .unwrap()
                .column_type,
            StorageColumnType::Bool
        );
    }

    #[test]
    fn converts_public_integer_as_core_i32_and_column_defaults() {
        let integer_schema = SchemaBuilder::new()
            .table(TableSchema::builder("todos").column("count", ColumnType::Integer))
            .build();
        let integer_table = convert_public_schema(&integer_schema)
            .unwrap()
            .into_runtime()
            .tables
            .into_iter()
            .find(|table| table.name == "todos")
            .unwrap();
        assert_eq!(
            integer_table
                .columns
                .iter()
                .find(|column| column.name == "count")
                .unwrap()
                .column_type,
            StorageColumnType::I32
        );

        let integer_array_schema = SchemaBuilder::new()
            .table(TableSchema::builder("todos").column(
                "partSizes",
                ColumnType::Array {
                    element: Box::new(ColumnType::Integer),
                },
            ))
            .build();
        let integer_array_table = convert_public_schema(&integer_array_schema)
            .unwrap()
            .into_runtime()
            .tables
            .into_iter()
            .find(|table| table.name == "todos")
            .unwrap();
        assert_eq!(
            integer_array_table
                .columns
                .iter()
                .find(|column| column.name == "partSizes")
                .unwrap()
                .column_type,
            StorageColumnType::I32.array_of()
        );

        let numeric_default_schema = SchemaBuilder::new()
            .table(
                TableSchema::builder("numeric_defaults")
                    .column_with_default("integer", ColumnType::Integer, Value::Integer(-7))
                    .column_with_default("bigint", ColumnType::BigInt, Value::Integer(-7))
                    .column_with_default("bigint_literal", ColumnType::BigInt, Value::BigInt(-7))
                    .column_with_default(
                        "integers",
                        ColumnType::Array {
                            element: Box::new(ColumnType::Integer),
                        },
                        Value::Array(vec![Value::Integer(-7), Value::BigInt(8)]),
                    ),
            )
            .build();
        let numeric_default_table = convert_public_schema(&numeric_default_schema)
            .unwrap()
            .into_runtime()
            .tables
            .into_iter()
            .find(|table| table.name == "numeric_defaults")
            .unwrap();
        assert_eq!(
            numeric_default_table
                .columns
                .iter()
                .map(|column| (column.name.as_str(), &column.default))
                .collect::<Vec<_>>(),
            vec![
                ("integer", &Some(RecordValue::I32(-7))),
                ("bigint", &Some(RecordValue::I64(-7))),
                ("bigint_literal", &Some(RecordValue::I64(-7))),
                (
                    "integers",
                    &Some(RecordValue::Array(vec![
                        RecordValue::I32(-7),
                        RecordValue::I32(8),
                    ])),
                ),
            ]
        );

        let default_schema = [(
            TableName::new("todos"),
            TableSchema::new(RowDescriptor::new(vec![
                ColumnDescriptor::new("title", ColumnType::Text)
                    .default(Value::Text("x".to_owned())),
            ])),
        )]
        .into_iter()
        .collect();
        let default_table = convert_public_schema(&default_schema)
            .unwrap()
            .into_runtime()
            .tables
            .into_iter()
            .find(|table| table.name == "todos")
            .unwrap();
        assert_eq!(
            default_table
                .columns
                .iter()
                .find(|column| column.name == "title")
                .unwrap()
                .column_type,
            StorageColumnType::String
        );
        assert_eq!(
            default_table
                .columns
                .iter()
                .find(|column| column.name == "title")
                .unwrap()
                .default,
            Some(RecordValue::String("x".to_owned()))
        );
    }

    #[test]
    fn rejects_undeclared_scalar_enum_text_default_at_table_column_path() {
        let schema = SchemaBuilder::new()
            .table(TableSchema::builder("items").column_with_default(
                "status",
                ColumnType::Enum {
                    variants: vec!["draft".to_owned(), "published".to_owned()],
                },
                Value::Text("archived".to_owned()),
            ))
            .build();

        let error = convert_public_schema(&schema)
            .expect_err("an undeclared scalar enum default must fail conversion");
        let rendered = error.to_string();
        assert!(
            rendered.starts_with("$.items.status: "),
            "expected the table/column error path, got {rendered}"
        );
        assert!(
            rendered.contains("enum default") && rendered.contains("not declared"),
            "expected an undeclared enum default error, got {rendered}"
        );
    }

    #[test]
    fn converts_declared_scalar_enum_text_default_as_string() {
        let schema = SchemaBuilder::new()
            .table(TableSchema::builder("items").column_with_default(
                "status",
                ColumnType::Enum {
                    variants: vec!["draft".to_owned(), "published".to_owned()],
                },
                Value::Text("published".to_owned()),
            ))
            .build();

        let table = convert_public_schema(&schema)
            .expect("a declared scalar enum default must compile")
            .into_runtime()
            .tables
            .into_iter()
            .find(|table| table.name == "items")
            .expect("items table must be present");
        let status = table
            .columns
            .iter()
            .find(|column| column.name == "status")
            .expect("status column must be present");

        assert_eq!(status.column_type, StorageColumnType::String);
        assert_eq!(
            status.default,
            Some(RecordValue::String("published".to_owned()))
        );
    }

    #[test]
    fn retains_generic_mismatch_for_wrong_typed_scalar_enum_default() {
        let schema = SchemaBuilder::new()
            .table(TableSchema::builder("items").column_with_default(
                "status",
                ColumnType::Enum {
                    variants: vec!["draft".to_owned(), "published".to_owned()],
                },
                Value::Integer(1),
            ))
            .build();

        let error = convert_public_schema(&schema)
            .expect_err("a wrong-typed scalar enum default must fail conversion");
        let rendered = error.to_string();
        assert!(
            rendered.starts_with("$.items.status: "),
            "expected the table/column error path, got {rendered}"
        );
        assert!(
            rendered.contains("does not match column type Enum"),
            "expected the generic default mismatch, got {rendered}"
        );
    }

    #[test]
    fn preserves_nullable_and_rejects_required_null_enum_defaults() {
        let nullable_schema = Schema::from([(
            TableName::new("items"),
            TableSchema::new(RowDescriptor::new(vec![
                ColumnDescriptor::new(
                    "nullable_status",
                    ColumnType::Enum {
                        variants: vec!["draft".to_owned(), "published".to_owned()],
                    },
                )
                .nullable()
                .default(Value::Null),
            ])),
        )]);

        let table = convert_public_schema(&nullable_schema)
            .expect("a nullable enum column may retain a null default")
            .into_runtime()
            .tables
            .into_iter()
            .find(|table| table.name == "items")
            .expect("items table must be present");
        let nullable_status = table
            .columns
            .iter()
            .find(|column| column.name == "nullable_status")
            .expect("nullable enum column must be present");
        assert_eq!(nullable_status.default, Some(RecordValue::Nullable(None)));

        let required_schema = Schema::from([(
            TableName::new("items"),
            TableSchema::new(RowDescriptor::new(vec![
                ColumnDescriptor::new(
                    "required_status",
                    ColumnType::Enum {
                        variants: vec!["draft".to_owned(), "published".to_owned()],
                    },
                )
                .default(Value::Null),
            ])),
        )]);
        let error = convert_public_schema(&required_schema)
            .expect_err("a required enum column must reject a null default");
        let rendered = error.to_string();
        assert!(rendered.starts_with("$.items.required_status: "));
        assert!(rendered.contains("null default requires a nullable column"));
    }

    #[test]
    fn converted_public_integer_records_use_four_core_bytes() {
        // Public clients cannot observe core row width directly; this focused
        // conversion/layout check guards the storage-width contract.
        let schema = SchemaBuilder::new()
            .table(TableSchema::builder("metrics").column("score", ColumnType::Integer))
            .build();
        let table = convert_public_schema(&schema)
            .unwrap()
            .into_runtime()
            .tables
            .into_iter()
            .find(|table| table.name == "metrics")
            .unwrap();
        let descriptor = table.history_storage_table().record_schema();
        let values = descriptor
            .fields()
            .iter()
            .map(|field| sample_record_value(&field.value_type))
            .collect::<Vec<_>>();
        let record = descriptor.create(&values).unwrap();
        let score_idx = descriptor.field_index("_app_score").unwrap();
        let score_span = descriptor.field_span(&record, score_idx).unwrap();

        assert_eq!(
            descriptor.bind(&record).get_idx(score_idx).unwrap(),
            RecordValue::Nullable(Some(Box::new(RecordValue::I32(-5))))
        );
        assert_eq!(score_span.end - score_span.start, 5);
        assert_eq!(score_span.end - score_span.start - 1, 4);
    }

    fn sample_record_value(value_type: &jazz_types::records::ValueType) -> RecordValue {
        match value_type {
            jazz_types::records::ValueType::U8 => RecordValue::U8(1),
            jazz_types::records::ValueType::U16 => RecordValue::U16(2),
            jazz_types::records::ValueType::U32 => RecordValue::U32(3),
            jazz_types::records::ValueType::U64 => RecordValue::U64(4),
            jazz_types::records::ValueType::U48 => RecordValue::U48(4),
            jazz_types::records::ValueType::I32 => RecordValue::I32(-5),
            jazz_types::records::ValueType::I64 => RecordValue::I64(-6),
            jazz_types::records::ValueType::F64 => RecordValue::F64(7.0),
            jazz_types::records::ValueType::Bool => RecordValue::Bool(true),
            jazz_types::records::ValueType::String => RecordValue::String("value".to_owned()),
            jazz_types::records::ValueType::Bytes => RecordValue::Bytes(vec![8]),
            jazz_types::records::ValueType::Vector(dimensions) => {
                RecordValue::Bytes(vec![0; 4 * *dimensions as usize])
            }
            jazz_types::records::ValueType::Point => RecordValue::Bytes(vec![0; 16]),
            // Author columns hold dictionary codes.
            value_type if value_type.as_interned().is_some() => RecordValue::U32(0),
            jazz_types::records::ValueType::Internal(_) => {
                panic!("public schemas must not contain internal storage types")
            }
            jazz_types::records::ValueType::Uuid => RecordValue::Uuid(Uuid::from_bytes([9; 16])),
            jazz_types::records::ValueType::EnumTag(_) => RecordValue::EnumTag(0),
            jazz_types::records::ValueType::Tuple(members) => {
                RecordValue::Tuple(members.iter().map(sample_record_value).collect::<Vec<_>>())
            }
            jazz_types::records::ValueType::Array(_) => RecordValue::Array(Vec::new()),
            jazz_types::records::ValueType::Nullable(inner) => {
                RecordValue::Nullable(Some(Box::new(sample_record_value(inner))))
            }
            jazz_types::records::ValueType::Record(descriptor) => {
                RecordValue::Record(jazz_types::records::OwnedRecord::new(
                    descriptor
                        .create(
                            &descriptor
                                .fields()
                                .iter()
                                .map(|field| sample_record_value(&field.value_type))
                                .collect::<Vec<_>>(),
                        )
                        .unwrap(),
                    **descriptor,
                ))
            }
            jazz_types::records::ValueType::Enum(_) => {
                panic!("public schema conversion must not receive whole-row enums")
            }
        }
    }

    #[test]
    fn converts_public_json_as_core_string_storage() {
        let schema = SchemaBuilder::new()
            .table(
                TableSchema::builder("events")
                    .column(
                        "payload",
                        ColumnType::Json {
                            schema: Some(serde_json::json!({
                                "type": "object",
                                "properties": {
                                    "kind": { "type": "string" }
                                }
                            })),
                        },
                    )
                    .nullable_column("metadata", ColumnType::Json { schema: None }),
            )
            .build();

        let table = convert_public_schema(&schema)
            .unwrap()
            .into_runtime()
            .tables
            .into_iter()
            .find(|table| table.name == "events")
            .unwrap();

        assert_eq!(
            table
                .columns
                .iter()
                .find(|column| column.name == "payload")
                .unwrap()
                .column_type,
            StorageColumnType::String
        );
        assert_eq!(
            table
                .columns
                .iter()
                .find(|column| column.name == "payload")
                .unwrap()
                .large_value_kind,
            crate::schema::LargeValueSemanticKind::Json,
            "JSON keeps its logical String type but freezes a distinct physical kind"
        );
        assert_eq!(
            table
                .columns
                .iter()
                .find(|column| column.name == "metadata")
                .unwrap()
                .column_type,
            StorageColumnType::String.nullable()
        );
        assert_eq!(
            table
                .columns
                .iter()
                .find(|column| column.name == "metadata")
                .unwrap()
                .large_value_kind,
            crate::schema::LargeValueSemanticKind::Json
        );
    }

    #[test]
    fn converts_public_bigint_as_core_i64() {
        let schema = SchemaBuilder::new()
            .table(TableSchema::builder("todos").column("count", ColumnType::BigInt))
            .build();

        let table = convert_public_schema(&schema)
            .unwrap()
            .into_runtime()
            .tables
            .into_iter()
            .find(|table| table.name == "todos")
            .unwrap();
        assert_eq!(
            table
                .columns
                .iter()
                .find(|column| column.name == "count")
                .unwrap()
                .column_type,
            StorageColumnType::I64
        );
    }

    #[test]
    fn rejects_unsupported_public_column_types() {
        let schema = SchemaBuilder::new()
            .table(TableSchema::builder("todos").column(
                "payload",
                ColumnType::Row {
                    columns: Box::new(RowDescriptor::new(vec![ColumnDescriptor::new(
                        "title",
                        ColumnType::Text,
                    )])),
                },
            ))
            .build();

        let error = convert_public_schema(&schema).unwrap_err();
        assert_eq!(error.path, "$.todos.payload");
        assert!(error.message.contains("nested Row columns"));
    }

    #[test]
    fn converts_supported_table_policies_to_core_read_and_write_queries() {
        let owner_id = ObjectId::from_uuid(Uuid::nil());
        let schema = SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("todos")
                    .column("title", ColumnType::Text)
                    .column("owner_id", ColumnType::Text)
                    .column("token_id", ColumnType::Uuid)
                    .column("archived", ColumnType::Boolean)
                    .nullable_column("deleted_at", ColumnType::Text)
                    .policies(
                        TablePolicies::new()
                            .with_select(PolicyExpr::And(vec![
                                PolicyExpr::Cmp {
                                    column: "owner_id".to_owned(),
                                    op: CmpOp::Eq,
                                    value: PolicyValue::SessionRef(vec![
                                        "claims".to_owned(),
                                        "sub".to_owned(),
                                    ]),
                                },
                                PolicyExpr::Not(Box::new(PolicyExpr::Cmp {
                                    column: "archived".to_owned(),
                                    op: CmpOp::Eq,
                                    value: PolicyValue::Literal(false.into()),
                                })),
                                PolicyExpr::Or(vec![
                                    PolicyExpr::IsNull {
                                        column: "deleted_at".to_owned(),
                                    },
                                    PolicyExpr::IsNotNull {
                                        column: "deleted_at".to_owned(),
                                    },
                                    PolicyExpr::Cmp {
                                        column: "owner_id".to_owned(),
                                        op: CmpOp::Eq,
                                        value: PolicyValue::SessionRef(vec![
                                            "claims".to_owned(),
                                            "team_id".to_owned(),
                                        ]),
                                    },
                                ]),
                            ]))
                            .with_insert(PolicyExpr::Cmp {
                                column: "token_id".to_owned(),
                                op: CmpOp::Eq,
                                value: PolicyValue::Literal(Value::Uuid(owner_id)),
                            }),
                    ),
            )
            .build();

        let converted = convert_public_schema(&schema).unwrap();
        let todos = converted
            .tables
            .iter()
            .find(|table| table.name == "todos")
            .unwrap();

        assert_eq!(todos.read_policy.as_ref().unwrap().table, "todos");
        assert_eq!(
            todos.read_policy.as_ref().unwrap().filters,
            vec![
                Predicate::Eq(
                    Operand::Column("owner_id".to_owned()),
                    Operand::Claim(DIRECT_USER_ID_CLAIM.to_owned()),
                ),
                Predicate::Not(Box::new(Predicate::Eq(
                    Operand::Column("archived".to_owned()),
                    Operand::Literal(RecordValue::Bool(false)),
                ))),
                Predicate::Any(vec![
                    Predicate::IsNull(Operand::Column("deleted_at".to_owned())),
                    Predicate::Not(Box::new(Predicate::IsNull(Operand::Column(
                        "deleted_at".to_owned(),
                    )))),
                    Predicate::Eq(
                        Operand::Column("owner_id".to_owned()),
                        Operand::Claim(provider_claim_operand_key("team_id")),
                    ),
                ]),
            ]
        );
        assert_eq!(
            todos.write_policies.insert_check.as_ref().unwrap().table,
            "todos"
        );
        assert_eq!(
            todos.write_policies.insert_check.as_ref().unwrap().filters,
            vec![Predicate::Eq(
                Operand::Column("token_id".to_owned()),
                Operand::Literal(RecordValue::Uuid(Uuid::nil())),
            )]
        );
    }

    #[test]
    fn converts_runtime_comparable_policy_literal_categories() {
        let schema = SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("events")
                    .column("occurred_at", ColumnType::Timestamp)
                    .column("ratio", ColumnType::Double)
                    .column("digest", ColumnType::Bytea)
                    .column(
                        "roles",
                        ColumnType::Array {
                            element: Box::new(ColumnType::Text),
                        },
                    )
                    .policies(TablePolicies::new().with_select(PolicyExpr::And(vec![
                        PolicyExpr::eq_literal("occurred_at", Value::Timestamp(1_767_323_045_000)),
                        PolicyExpr::eq_literal("ratio", Value::Double(1.5)),
                        PolicyExpr::eq_literal("digest", Value::Bytea(vec![1, 2, 3])),
                        PolicyExpr::eq_literal(
                            "roles",
                            Value::Array(vec![
                                Value::Text("owner".to_owned()),
                                Value::Text("editor".to_owned()),
                            ]),
                        ),
                    ]))),
            )
            .build();

        let converted =
            convert_public_schema(&schema).expect("runtime-comparable policy literals compile");
        let events = converted
            .tables
            .iter()
            .find(|table| table.name == "events")
            .unwrap();

        assert_eq!(
            events.read_policy.as_ref().unwrap().filters,
            vec![
                Predicate::Eq(
                    Operand::Column("occurred_at".to_owned()),
                    Operand::Literal(RecordValue::U64(1_767_323_045_000)),
                ),
                Predicate::Eq(
                    Operand::Column("ratio".to_owned()),
                    Operand::Literal(RecordValue::F64(1.5)),
                ),
                Predicate::Eq(
                    Operand::Column("digest".to_owned()),
                    Operand::Literal(RecordValue::Bytes(vec![1, 2, 3])),
                ),
                Predicate::Eq(
                    Operand::Column("roles".to_owned()),
                    Operand::Literal(RecordValue::Array(vec![
                        RecordValue::String("owner".to_owned()),
                        RecordValue::String("editor".to_owned()),
                    ])),
                ),
            ]
        );
    }

    #[test]
    fn rejects_non_finite_policy_doubles_at_the_literal_path() {
        for (literal, path_suffix) in [
            (Value::Double(f64::NAN), ""),
            (
                Value::Array(vec![Value::Double(f64::INFINITY)]),
                ".Array[0]",
            ),
        ] {
            let schema = SchemaBuilder::new()
                .table(
                    TableSchemaBuilder::new("events")
                        .column("ratio", ColumnType::Double)
                        .policies(
                            TablePolicies::new()
                                .with_select(PolicyExpr::eq_literal("ratio", literal)),
                        ),
                )
                .build();

            let error =
                convert_public_schema(&schema).expect_err("non-finite double must not compile");
            assert_eq!(
                error.path,
                format!("$.events.policies.select.using{path_suffix}")
            );
            assert_eq!(
                error.message,
                "floating-point literals must be finite numbers"
            );
        }
    }

    #[test]
    fn converts_auth_mode_session_comparison_to_reserved_claim() {
        let schema = SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("messages")
                    .column("body", ColumnType::Text)
                    .policies(TablePolicies::new().with_select(PolicyExpr::SessionCmp {
                        path: vec!["authMode".to_owned()],
                        op: CmpOp::Eq,
                        value: Value::Text("external".to_owned()),
                    })),
            )
            .build();

        let converted = convert_public_schema(&schema).expect("authMode policy should convert");
        let messages = converted
            .tables
            .iter()
            .find(|table| table.name == "messages")
            .unwrap();

        assert_eq!(
            messages.read_policy.as_ref().unwrap().filters,
            vec![Predicate::Eq(
                Operand::Claim("authMode".to_owned()),
                Operand::Literal(RecordValue::String("external".to_owned())),
            )]
        );
    }

    #[test]
    fn magic_author_literals_are_text_while_row_id_literals_remain_uuid() {
        let column_types = BTreeMap::new();
        let mut filters = vec![
            Predicate::Eq(
                Operand::Column("id".to_owned()),
                Operand::Literal(RecordValue::String(
                    "00000000-0000-4000-8000-000000000001".to_owned(),
                )),
            ),
            Predicate::Eq(
                Operand::Column("$createdBy".to_owned()),
                Operand::Literal(RecordValue::String(
                    r#"["https://issuer.example","alice"]"#.to_owned(),
                )),
            ),
            Predicate::Eq(
                Operand::Column("$updatedBy".to_owned()),
                Operand::Literal(RecordValue::String(
                    r#"["https://issuer.example","alice"]"#.to_owned(),
                )),
            ),
        ];

        coerce_predicates_typed_literals("todos", &mut filters, &column_types);

        assert_eq!(
            filters,
            vec![
                Predicate::Eq(
                    Operand::Column("id".to_owned()),
                    Operand::Literal(RecordValue::Uuid(
                        Uuid::parse_str("00000000-0000-4000-8000-000000000001").unwrap()
                    )),
                ),
                Predicate::Eq(
                    Operand::Column("$createdBy".to_owned()),
                    Operand::Literal(RecordValue::String(
                        r#"["https://issuer.example","alice"]"#.to_owned(),
                    )),
                ),
                Predicate::Eq(
                    Operand::Column("$updatedBy".to_owned()),
                    Operand::Literal(RecordValue::String(
                        r#"["https://issuer.example","alice"]"#.to_owned(),
                    )),
                ),
            ]
        );
    }

    #[test]
    fn rejects_bare_sub_session_policy_reference() {
        let schema = SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("todos")
                    .column("owner", ColumnType::Uuid)
                    .policies(TablePolicies::new().with_select(PolicyExpr::Cmp {
                        column: "owner".to_owned(),
                        op: CmpOp::Eq,
                        value: PolicyValue::SessionRef(vec!["sub".to_owned()]),
                    })),
            )
            .build();

        let error = convert_public_schema(&schema)
            .expect_err("JWT sub is not a public policy-session field");
        assert_eq!(error.path, "$.todos.policies.select.using");
        assert!(error.message.contains("got session.sub"));
    }

    // Internal because what it pins is the error's path and rule, which the
    // loader turns into `jazz.permissions.json: tables.<t>.<op>`: a
    // condition refused inside an `exists` (or a reverse inheritance's
    // source policy) is the rule's, not the other table's.
    #[test]
    fn a_refusal_inside_another_tables_condition_names_the_rule() {
        let level_above_3 = PolicyExpr::SessionCmp {
            path: vec!["claims".to_owned(), "level".to_owned()],
            op: CmpOp::Gt,
            value: Value::Integer(3),
        };
        let schema = SchemaBuilder::new()
            .table(TableSchemaBuilder::new("chats").column("name", ColumnType::Text))
            .table(
                TableSchemaBuilder::new("chatMembers")
                    .fk_column("chatId", "chats")
                    .column("userId", ColumnType::Text),
            )
            .table(
                TableSchemaBuilder::new("messages")
                    .fk_column("chatId", "chats")
                    .policies(TablePolicies::new().with_insert(PolicyExpr::Exists {
                        table: "chatMembers".to_owned(),
                        condition: Box::new(PolicyExpr::And(vec![
                            PolicyExpr::Cmp {
                                column: "chatId".to_owned(),
                                op: CmpOp::Eq,
                                value: PolicyValue::SessionRef(vec![
                                    "__jazz_outer_row".to_owned(),
                                    "chatId".to_owned(),
                                ]),
                            },
                            level_above_3.clone(),
                        ])),
                    })),
            )
            .build();
        let error = convert_public_schema(&schema).expect_err("SessionCmp Gt is refused");
        assert_eq!(
            error.path,
            "$.messages.policies.insert.with_check.Exists[1]"
        );
        assert_eq!(error.rule(), Some(("messages", "insert.with_check")));

        // A reverse inheritance's source policy, refused while `documents`
        // (sorted before `zshares`, so converted first) reads it.
        let schema =
            SchemaBuilder::new()
                .table(TableSchemaBuilder::new("documents").policies(
                    TablePolicies::new().with_select(PolicyExpr::InheritsReferencing {
                        operation: Operation::Select,
                        source_table: "zshares".to_owned(),
                        via_column: "documentId".to_owned(),
                        max_depth: None,
                    }),
                ))
                .table(
                    TableSchemaBuilder::new("zshares")
                        .fk_column("documentId", "documents")
                        .policies(TablePolicies::new().with_select(level_above_3)),
                )
                .build();
        let error = convert_public_schema(&schema).expect_err("SessionCmp Gt is refused");
        assert_eq!(
            error.path,
            "$.documents.policies.select.using.InheritsReferencing[zshares]"
        );
        assert_eq!(error.rule(), Some(("documents", "select.using")));

        // A forward inheritance inside that source policy, expanded there:
        // the path is under the policy being expanded (`zshares`'), not the
        // parent's (`zzfolders`), and the rule is still `documents.read`.
        let schema =
            SchemaBuilder::new()
                .table(TableSchemaBuilder::new("documents").policies(
                    TablePolicies::new().with_select(PolicyExpr::InheritsReferencing {
                        operation: Operation::Select,
                        source_table: "zshares".to_owned(),
                        via_column: "documentId".to_owned(),
                        max_depth: None,
                    }),
                ))
                .table(
                    TableSchemaBuilder::new("zshares")
                        .fk_column("documentId", "documents")
                        .fk_column("folderId", "zzfolders")
                        .policies(TablePolicies::new().with_select(PolicyExpr::Inherits {
                            operation: Operation::Select,
                            via_column: "folderId".to_owned(),
                            max_depth: None,
                        })),
                )
                .table(TableSchemaBuilder::new("zzfolders").policies(
                    TablePolicies::new().with_select(PolicyExpr::SessionCmp {
                        path: vec!["claims".to_owned(), "level".to_owned()],
                        op: CmpOp::Gt,
                        value: Value::Integer(3),
                    }),
                ))
                .build();
        let error = convert_public_schema(&schema).expect_err("SessionCmp Gt is refused");
        assert_eq!(
            error.path,
            "$.zshares.policies.select.using.InheritsReferencing[zshares].Inherits[zzfolders]"
        );
        assert_eq!(error.rule(), Some(("documents", "select.using")));
    }

    #[test]
    fn relation_session_references_obey_the_public_policy_contract() {
        let table = TableName::new("todos");
        let path = "policies.select.using";

        let Err(bare_sub) = rel_value_to_policy_operand(
            &table,
            path,
            &RelationValueRef::SessionRef(vec!["sub".to_owned()]),
        ) else {
            panic!("relation policies must not expose JWT sub");
        };
        assert_eq!(bare_sub.path, "$.todos.policies.select.using");
        assert!(bare_sub.message.contains("got session.sub"));

        let user_id = rel_value_to_policy_operand(
            &table,
            path,
            &RelationValueRef::SessionRef(vec!["claims".to_owned(), "sub".to_owned()]),
        )
        .expect("raw provider sub is supported through session.claims");
        assert!(matches!(
            user_id,
            LoweredRelValue::Operand(Operand::Claim(claim)) if claim == DIRECT_USER_ID_CLAIM
        ));

        let user = rel_value_to_policy_operand(
            &table,
            path,
            &RelationValueRef::SessionRef(vec!["user".to_owned()]),
        )
        .expect("user is a supported canonical provenance session field");
        assert!(matches!(
            user,
            LoweredRelValue::Operand(Operand::Claim(claim)) if claim == DIRECT_USER_CLAIM
        ));

        for path_segments in [["user"], ["authMode"], ["auth_mode"]] {
            rel_value_to_policy_operand(
                &table,
                path,
                &RelationValueRef::SessionRef(
                    path_segments.into_iter().map(str::to_owned).collect(),
                ),
            )
            .expect("documented public session aliases are supported");
        }

        let nested_user = rel_value_to_policy_operand(
            &table,
            path,
            &RelationValueRef::SessionRef(vec!["claims".to_owned(), "user".to_owned()]),
        )
        .expect("provider claim `user` coexists under the claims namespace");
        assert!(matches!(nested_user,
            LoweredRelValue::Operand(Operand::Claim(claim)) if claim == provider_claim_operand_key("user")
        ));

        let claim = rel_value_to_policy_operand(
            &table,
            path,
            &RelationValueRef::SessionRef(vec!["claims".to_owned(), "role".to_owned()]),
        )
        .expect("one-level session claims are supported");
        assert!(matches!(
            claim,
            LoweredRelValue::Operand(Operand::Claim(name)) if name == provider_claim_operand_key("role")
        ));
    }

    #[test]
    fn converts_correlated_exists_policy_to_join() {
        let schema = SchemaBuilder::new()
            .table(TableSchemaBuilder::new("chats").column("name", ColumnType::Text))
            .table(
                TableSchemaBuilder::new("chatMembers")
                    .fk_column("chatId", "chats")
                    .column("userId", ColumnType::Text),
            )
            .table(
                TableSchemaBuilder::new("messages")
                    .fk_column("chatId", "chats")
                    .column("text", ColumnType::Text)
                    .policies(TablePolicies::new().with_insert(PolicyExpr::Exists {
                        table: "chatMembers".to_owned(),
                        condition: Box::new(PolicyExpr::And(vec![
                            PolicyExpr::Cmp {
                                column: "chatId".to_owned(),
                                op: CmpOp::Eq,
                                value: PolicyValue::SessionRef(vec![
                                    "__jazz_outer_row".to_owned(),
                                    "chatId".to_owned(),
                                ]),
                            },
                            PolicyExpr::Cmp {
                                column: "userId".to_owned(),
                                op: CmpOp::Eq,
                                value: PolicyValue::SessionRef(vec![
                                    "claims".to_owned(),
                                    "sub".to_owned(),
                                ]),
                            },
                        ])),
                    })),
            )
            .build();

        let converted = convert_public_schema(&schema).unwrap();
        let messages = converted
            .tables
            .iter()
            .find(|table| table.name == "messages")
            .unwrap();
        let policy = messages.write_policies.insert_check.as_ref().unwrap();
        assert!(policy.filters.is_empty());
        assert_eq!(policy.joins.len(), 1);
        let join = &policy.joins[0];
        assert_eq!(join.table, "chatMembers");
        assert_eq!(join.on_column, "chatId");
        assert_eq!(join.target, JoinTarget::Column);
        assert_eq!(join.source_column.as_deref(), Some("chatId"));
        assert_eq!(
            join.filters,
            vec![Predicate::Eq(
                Operand::Column("userId".to_owned()),
                Operand::Claim(DIRECT_USER_ID_CLAIM.to_owned()),
            )]
        );
    }

    // This conversion-boundary test stays internal because its purpose is to
    // prove that legacy public-policy syntax is normalized into the same core
    // join representation as relation-backed policies before any runtime
    // schema can be admitted.
    #[test]
    fn converts_nested_correlated_exists_conjunction_to_independent_joins() {
        let schema = SchemaBuilder::new()
            .table(TableSchemaBuilder::new("canvases"))
            .table(TableSchemaBuilder::new("layers").fk_column("canvas_id", "canvases"))
            .table(
                TableSchemaBuilder::new("canvas_members")
                    .fk_column("canvas_id", "canvases")
                    .column("user_id", ColumnType::Text)
                    .column("role", ColumnType::Text),
            )
            .table(
                TableSchemaBuilder::new("shapes")
                    .fk_column("layer_id", "layers")
                    .fk_column("canvas_id", "canvases")
                    .policies(TablePolicies::new().with_insert(PolicyExpr::Exists {
                        table: "layers".to_owned(),
                        condition: Box::new(PolicyExpr::And(vec![
                            PolicyExpr::Cmp {
                                column: "id".to_owned(),
                                op: CmpOp::Eq,
                                value: PolicyValue::SessionRef(vec![
                                    "__jazz_outer_row".to_owned(),
                                    "layer_id".to_owned(),
                                ]),
                            },
                            PolicyExpr::Cmp {
                                column: "canvas_id".to_owned(),
                                op: CmpOp::Eq,
                                value: PolicyValue::SessionRef(vec![
                                    "__jazz_outer_row".to_owned(),
                                    "canvas_id".to_owned(),
                                ]),
                            },
                            PolicyExpr::Exists {
                                table: "canvas_members".to_owned(),
                                condition: Box::new(PolicyExpr::And(vec![
                                    PolicyExpr::Cmp {
                                        column: "canvas_id".to_owned(),
                                        op: CmpOp::Eq,
                                        value: PolicyValue::SessionRef(vec![
                                            "__jazz_outer_row".to_owned(),
                                            "canvas_id".to_owned(),
                                        ]),
                                    },
                                    PolicyExpr::Cmp {
                                        column: "user_id".to_owned(),
                                        op: CmpOp::Eq,
                                        value: PolicyValue::SessionRef(vec![
                                            "identity".to_owned(),
                                            "subject".to_owned(),
                                        ]),
                                    },
                                    PolicyExpr::Cmp {
                                        column: "role".to_owned(),
                                        op: CmpOp::Eq,
                                        value: PolicyValue::Literal(Value::Text(
                                            "editor".to_owned(),
                                        )),
                                    },
                                ])),
                            },
                        ])),
                    })),
            )
            .build();

        let converted = convert_public_schema(&schema)
            .expect("nested correlated EXISTS conjunction must compile");
        let shapes = converted
            .tables
            .iter()
            .find(|table| table.name == "shapes")
            .unwrap();
        let policy = shapes.write_policies.insert_check.as_ref().unwrap();
        assert_eq!(policy.joins.len(), 2);
        assert_eq!(policy.joins[0].table, "layers");
        assert_eq!(policy.joins[0].source_column.as_deref(), Some("layer_id"));
        assert_eq!(
            policy.joins[0].correlated_filters,
            vec![JoinCorrelation {
                join_column: "canvas_id".to_owned(),
                source_column: "canvas_id".to_owned(),
            }]
        );
        assert_eq!(policy.joins[1].table, "canvas_members");
        assert_eq!(policy.joins[1].on_column, "canvas_id");
        assert_eq!(policy.joins[1].source_column.as_deref(), Some("canvas_id"));
    }

    #[test]
    fn converts_correlated_exists_against_id_to_row_id_join() {
        let schema = SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("chats")
                    .column("name", ColumnType::Text)
                    .column("createdBy", ColumnType::Text)
                    .column("isPublic", ColumnType::Boolean),
            )
            .table(
                TableSchemaBuilder::new("messages")
                    .fk_column("chatId", "chats")
                    .column("createdBy", ColumnType::Text)
                    .column("text", ColumnType::Text)
                    .policies(TablePolicies::new().with_select(PolicyExpr::Exists {
                        table: "chats".to_owned(),
                        condition: Box::new(PolicyExpr::And(vec![
                            PolicyExpr::Cmp {
                                column: "createdBy".to_owned(),
                                op: CmpOp::Eq,
                                value: PolicyValue::SessionRef(vec![
                                    "__jazz_outer_row".to_owned(),
                                    "createdBy".to_owned(),
                                ]),
                            },
                            PolicyExpr::Cmp {
                                column: "id".to_owned(),
                                op: CmpOp::Eq,
                                value: PolicyValue::SessionRef(vec![
                                    "__jazz_outer_row".to_owned(),
                                    "chatId".to_owned(),
                                ]),
                            },
                            PolicyExpr::Cmp {
                                column: "isPublic".to_owned(),
                                op: CmpOp::Eq,
                                value: PolicyValue::Literal(Value::Boolean(true)),
                            },
                        ])),
                    })),
            )
            .build();

        let converted = convert_public_schema(&schema).unwrap();
        let messages = converted
            .tables
            .iter()
            .find(|table| table.name == "messages")
            .unwrap();
        let policy = messages.read_policy.as_ref().unwrap();
        assert!(policy.filters.is_empty());
        assert_eq!(policy.joins.len(), 1);
        let join = &policy.joins[0];
        assert_eq!(join.table, "chats");
        assert_eq!(join.on_column, "id");
        assert_eq!(join.target, JoinTarget::RowId);
        assert_eq!(join.source_column.as_deref(), Some("chatId"));
        assert_eq!(
            join.correlated_filters,
            vec![JoinCorrelation {
                join_column: "createdBy".to_owned(),
                source_column: "createdBy".to_owned(),
            }]
        );
        assert_eq!(
            join.filters,
            vec![Predicate::Eq(
                Operand::Column("isPublic".to_owned()),
                Operand::Literal(RecordValue::Bool(true)),
            )]
        );
    }

    #[test]
    fn converts_or_with_correlated_exists_to_policy_branches() {
        let schema = SchemaBuilder::new()
            .table(TableSchemaBuilder::new("chats").column("isPublic", ColumnType::Boolean))
            .table(
                TableSchemaBuilder::new("chatMembers")
                    .fk_column("chatId", "chats")
                    .column("userId", ColumnType::Text),
            )
            .table(
                TableSchemaBuilder::new("messages")
                    .fk_column("chatId", "chats")
                    .column("isPinned", ColumnType::Boolean)
                    .policies(TablePolicies::new().with_select(PolicyExpr::Or(vec![
                        PolicyExpr::Cmp {
                            column: "isPinned".to_owned(),
                            op: CmpOp::Eq,
                            value: PolicyValue::Literal(Value::Boolean(true)),
                        },
                        PolicyExpr::Exists {
                            table: "chatMembers".to_owned(),
                            condition: Box::new(PolicyExpr::And(vec![
                                PolicyExpr::Cmp {
                                    column: "chatId".to_owned(),
                                    op: CmpOp::Eq,
                                    value: PolicyValue::SessionRef(vec![
                                        "__jazz_outer_row".to_owned(),
                                        "chatId".to_owned(),
                                    ]),
                                },
                                PolicyExpr::Cmp {
                                    column: "userId".to_owned(),
                                    op: CmpOp::Eq,
                                    value: PolicyValue::SessionRef(vec![
                                        "claims".to_owned(),
                                        "sub".to_owned(),
                                    ]),
                                },
                            ])),
                        },
                    ]))),
            )
            .build();

        let converted = convert_public_schema(&schema).unwrap();
        let messages = converted
            .tables
            .iter()
            .find(|table| table.name == "messages")
            .unwrap();
        let policy = messages.read_policy.as_ref().unwrap();
        assert_eq!(policy.filters, vec![Predicate::Any(Vec::new())]);
        assert_eq!(policy.policy_branches.len(), 2);
        assert_eq!(policy.policy_branches[0].joins.len(), 0);
        assert_eq!(policy.policy_branches[1].joins.len(), 1);
        let join = &policy.policy_branches[1].joins[0];
        assert_eq!(join.table, "chatMembers");
        assert_eq!(join.on_column, "chatId");
        assert_eq!(join.source_column.as_deref(), Some("chatId"));
    }

    #[test]
    fn converts_nested_or_with_correlated_exists_under_and_to_policy_branches() {
        let schema = SchemaBuilder::new()
            .table(TableSchemaBuilder::new("rooms").column("archived", ColumnType::Boolean))
            .table(
                TableSchemaBuilder::new("roomParticipants")
                    .fk_column("room_id", "rooms")
                    .column("session_user_id", ColumnType::Text),
            )
            .table(
                TableSchemaBuilder::new("roomMetadata")
                    .fk_column("room_id", "rooms")
                    .column("owner_id", ColumnType::Text)
                    .column("is_admin", ColumnType::Boolean)
                    .policies(TablePolicies::new().with_update(
                        Some(PolicyExpr::And(vec![
                            PolicyExpr::Cmp {
                                column: "owner_id".to_owned(),
                                op: CmpOp::Eq,
                                value: PolicyValue::SessionRef(vec![
                                    "claims".to_owned(),
                                    "sub".to_owned(),
                                ]),
                            },
                            PolicyExpr::And(vec![
                                PolicyExpr::Exists {
                                    table: "rooms".to_owned(),
                                    condition: Box::new(PolicyExpr::And(vec![
                                        PolicyExpr::Cmp {
                                            column: "id".to_owned(),
                                            op: CmpOp::Eq,
                                            value: PolicyValue::SessionRef(vec![
                                                "__jazz_outer_row".to_owned(),
                                                "room_id".to_owned(),
                                            ]),
                                        },
                                        PolicyExpr::Cmp {
                                            column: "archived".to_owned(),
                                            op: CmpOp::Eq,
                                            value: PolicyValue::Literal(Value::Boolean(false)),
                                        },
                                    ])),
                                },
                                PolicyExpr::Or(vec![
                                    PolicyExpr::Cmp {
                                        column: "is_admin".to_owned(),
                                        op: CmpOp::Eq,
                                        value: PolicyValue::Literal(Value::Boolean(true)),
                                    },
                                    PolicyExpr::Exists {
                                        table: "roomParticipants".to_owned(),
                                        condition: Box::new(PolicyExpr::And(vec![
                                            PolicyExpr::Cmp {
                                                column: "room_id".to_owned(),
                                                op: CmpOp::Eq,
                                                value: PolicyValue::SessionRef(vec![
                                                    "__jazz_outer_row".to_owned(),
                                                    "room_id".to_owned(),
                                                ]),
                                            },
                                            PolicyExpr::Cmp {
                                                column: "session_user_id".to_owned(),
                                                op: CmpOp::Eq,
                                                value: PolicyValue::SessionRef(vec![
                                                    "claims".to_owned(),
                                                    "sub".to_owned(),
                                                ]),
                                            },
                                        ])),
                                    },
                                ]),
                            ]),
                        ])),
                        PolicyExpr::True,
                    )),
            )
            .build();

        let converted = convert_public_schema(&schema).unwrap();
        let metadata = converted
            .tables
            .iter()
            .find(|table| table.name == "roomMetadata")
            .unwrap();
        let policy = metadata.write_policies.update_using.as_ref().unwrap();

        assert_eq!(policy.filters, vec![Predicate::Any(Vec::new())]);
        assert_eq!(policy.policy_branches.len(), 2);
        assert_eq!(policy.policy_branches[0].joins.len(), 1);
        assert_eq!(policy.policy_branches[0].joins[0].table, "rooms");
        assert_eq!(policy.policy_branches[1].joins.len(), 2);
        assert_eq!(policy.policy_branches[1].joins[0].table, "rooms");
        assert_eq!(policy.policy_branches[1].joins[1].table, "roomParticipants");
    }

    #[test]
    fn converts_chat_public_or_membership_select_policy_to_branches() {
        let schema = SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("chats")
                    .column("title", ColumnType::Text)
                    .column("visibility", ColumnType::Text)
                    .column("owner_id", ColumnType::Text)
                    .policies(TablePolicies::new().with_select(PolicyExpr::Or(vec![
                        PolicyExpr::Cmp {
                            column: "visibility".to_owned(),
                            op: CmpOp::Eq,
                            value: PolicyValue::Literal(Value::Text("public".to_owned())),
                        },
                        PolicyExpr::Exists {
                            table: "chat_members".to_owned(),
                            condition: Box::new(PolicyExpr::And(vec![
                                PolicyExpr::Cmp {
                                    column: "chat_id".to_owned(),
                                    op: CmpOp::Eq,
                                    value: PolicyValue::SessionRef(vec![
                                        "__jazz_outer_row".to_owned(),
                                        "id".to_owned(),
                                    ]),
                                },
                                PolicyExpr::Cmp {
                                    column: "user_id".to_owned(),
                                    op: CmpOp::Eq,
                                    value: PolicyValue::SessionRef(vec![
                                        "claims".to_owned(),
                                        "sub".to_owned(),
                                    ]),
                                },
                            ])),
                        },
                    ]))),
            )
            .table(
                TableSchemaBuilder::new("chat_members")
                    .fk_column("chat_id", "chats")
                    .column("user_id", ColumnType::Text),
            )
            .build();

        let converted = convert_public_schema(&schema).unwrap();
        let chats = converted
            .tables
            .iter()
            .find(|table| table.name == "chats")
            .unwrap();
        let policy = chats.read_policy.as_ref().unwrap();
        assert_eq!(policy.filters, vec![Predicate::Any(Vec::new())]);
        assert_eq!(policy.policy_branches.len(), 2);
        assert_eq!(
            policy.policy_branches[0].filters,
            vec![Predicate::Eq(
                Operand::Column("visibility".to_owned()),
                Operand::Literal(RecordValue::String("public".to_owned())),
            )]
        );
        assert_eq!(policy.policy_branches[0].joins.len(), 0);
        assert_eq!(policy.policy_branches[1].filters.len(), 0);
        assert_eq!(policy.policy_branches[1].joins.len(), 1);
        let join = &policy.policy_branches[1].joins[0];
        assert_eq!(join.table, "chat_members");
        assert_eq!(join.on_column, "chat_id");
        assert_eq!(join.source_column.as_deref(), Some("id"));
        assert_eq!(
            join.filters,
            vec![Predicate::Eq(
                Operand::Column("user_id".to_owned()),
                Operand::Claim(provider_claim_operand_key("sub")),
            )]
        );
    }

    #[test]
    fn rejects_unknown_session_root() {
        let schema = SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("todos")
                    .column("title", ColumnType::Text)
                    .policies(
                        TablePolicies::new().with_select(PolicyExpr::SessionContains {
                            path: vec!["roles".to_owned()],
                            value: "admin".into(),
                        }),
                    ),
            )
            .build();

        let error = convert_public_schema(&schema).unwrap_err();
        assert!(error.to_string().starts_with(
            "$.todos.policies.select.using: core schema policies only support session.user"
        ));
    }

    #[test]
    fn preserves_unbounded_inherited_select_as_native_atom() {
        let schema = SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("folders")
                    .column(
                        "owners",
                        ColumnType::Array {
                            element: Box::new(ColumnType::Text),
                        },
                    )
                    .policies(TablePolicies::new().with_select(PolicyExpr::Contains {
                        column: "owners".to_owned(),
                        value: PolicyValue::SessionRef(vec!["claims".to_owned(), "sub".to_owned()]),
                    })),
            )
            .table(
                TableSchemaBuilder::new("documents")
                    .nullable_fk_column("folder_id", "folders")
                    .policies(TablePolicies::new().with_select(PolicyExpr::Inherits {
                        operation: Operation::Select,
                        via_column: "folder_id".to_owned(),
                        max_depth: None,
                    })),
            )
            .build();

        let converted = convert_public_schema(&schema).unwrap();
        let documents = converted
            .tables
            .iter()
            .find(|table| table.name == "documents")
            .unwrap();
        let policy = documents.read_policy.as_ref().unwrap();
        assert!(policy.filters.is_empty());
        assert!(policy.joins.is_empty());
        assert_eq!(policy.inherits.len(), 1);
        assert_eq!(policy.inherits[0].parent_column, "folder_id");
        assert_eq!(policy.inherits[0].operation, InheritsOperation::Select);
    }

    #[test]
    fn preserves_inherits_nested_under_a_conjunction() {
        let schema = SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("folders")
                    .column("name", ColumnType::Text)
                    .policies(TablePolicies::new().with_select(PolicyExpr::True)),
            )
            .table(
                TableSchemaBuilder::new("documents")
                    .column("published", ColumnType::Boolean)
                    .nullable_fk_column("folder_id", "folders")
                    .policies(TablePolicies::new().with_select(PolicyExpr::And(vec![
                        PolicyExpr::Cmp {
                            column: "published".to_owned(),
                            op: CmpOp::Eq,
                            value: PolicyValue::Literal(Value::Boolean(true)),
                        },
                        PolicyExpr::And(vec![PolicyExpr::Inherits {
                            operation: Operation::Select,
                            via_column: "folder_id".to_owned(),
                            max_depth: None,
                        }]),
                    ]))),
            )
            .build();

        let converted = convert_public_schema(&schema).unwrap();
        let documents = converted
            .tables
            .iter()
            .find(|table| table.name == "documents")
            .unwrap();
        let policy = documents.read_policy.as_ref().unwrap();
        assert_eq!(
            policy.filters,
            vec![Predicate::Eq(
                Operand::Column("published".to_owned()),
                Operand::Literal(RecordValue::Bool(true)),
            )]
        );
        assert_eq!(policy.inherits.len(), 1);
        assert_eq!(policy.inherits[0].parent_column, "folder_id");
        assert_eq!(policy.inherits[0].operation, InheritsOperation::Select);
    }

    #[test]
    fn preserves_depth_limited_inherited_select_as_native_atom() {
        let schema = SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("teams")
                    .column("name", ColumnType::Text)
                    .column("kind", ColumnType::Text)
                    .policies(TablePolicies::new().with_select(PolicyExpr::And(vec![
                        PolicyExpr::In {
                            column: "id".to_owned(),
                            session_path: vec!["claims".to_owned(), "team_ids".to_owned()],
                        },
                        PolicyExpr::InList {
                            column: "kind".to_owned(),
                            values: vec![
                                PolicyValue::Literal(Value::Text("individual".to_owned())),
                                PolicyValue::Literal(Value::Text("manual".to_owned())),
                            ],
                        },
                    ]))),
            )
            .table(
                TableSchemaBuilder::new("team_access_edges")
                    .fk_column("target_team", "teams")
                    .column("grant_role", ColumnType::Text)
                    .policies(TablePolicies::new().with_select(PolicyExpr::Inherits {
                        operation: Operation::Select,
                        via_column: "target_team".to_owned(),
                        max_depth: Some(32),
                    })),
            )
            .build();

        let converted = convert_public_schema(&schema).unwrap();
        let access_edges = converted
            .tables
            .iter()
            .find(|table| table.name == "team_access_edges")
            .unwrap();
        let policy = access_edges.read_policy.as_ref().unwrap();
        assert!(policy.filters.is_empty());
        assert!(policy.joins.is_empty());
        assert_eq!(policy.inherits.len(), 1);
        assert_eq!(policy.inherits[0].parent_column, "target_team");
        assert_eq!(policy.inherits[0].operation, InheritsOperation::Select);
        assert_eq!(policy.inherits[0].max_depth, Some(32));
    }

    #[test]
    fn preserves_empty_in_list_as_in_predicate() {
        let schema = SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("teams")
                    .column("kind", ColumnType::Text)
                    .policies(TablePolicies::new().with_select(PolicyExpr::InList {
                        column: "kind".to_owned(),
                        values: Vec::new(),
                    })),
            )
            .build();

        let converted = convert_public_schema(&schema).unwrap();
        let teams = converted
            .tables
            .iter()
            .find(|table| table.name == "teams")
            .unwrap();
        let policy = teams.read_policy.as_ref().unwrap();
        assert_eq!(
            policy.filters,
            vec![Predicate::In(
                Operand::Column("kind".to_owned()),
                Vec::new()
            )]
        );
    }

    #[test]
    fn converts_session_in_list_to_claim_membership_predicate() {
        let legacy_role_id = ObjectId::from_uuid(
            uuid::Uuid::parse_str("89d1af9b-6877-44d5-b214-7f9f95800a3d").unwrap(),
        );
        let schema = SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("messages")
                    .column("body", ColumnType::Text)
                    .policies(TablePolicies::new().with_select(PolicyExpr::SessionInList {
                        path: vec!["claims".to_owned(), "role".to_owned()],
                        values: vec![
                            Value::Text(legacy_role_id.uuid().to_string()),
                            Value::Text("member".to_owned()),
                        ],
                    })),
            )
            .build();

        let converted = convert_public_schema(&schema).unwrap();
        let messages = converted
            .tables
            .iter()
            .find(|table| table.name == "messages")
            .unwrap();
        let policy = messages.read_policy.as_ref().unwrap();
        assert_eq!(
            policy.filters,
            vec![Predicate::In(
                Operand::Claim(provider_claim_operand_key("role")),
                vec![
                    Operand::Literal(RecordValue::String(legacy_role_id.uuid().to_string())),
                    Operand::Literal(RecordValue::String("member".to_owned())),
                ],
            )]
        );
    }

    #[test]
    fn converts_session_eq_cmp_to_claim_equality_predicate() {
        let schema = SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("messages")
                    .column("body", ColumnType::Text)
                    .policies(TablePolicies::new().with_select(PolicyExpr::SessionCmp {
                        path: vec!["claims".to_owned(), "role".to_owned()],
                        op: CmpOp::Eq,
                        value: Value::Text("admin".to_owned()),
                    })),
            )
            .build();

        let converted = convert_public_schema(&schema).unwrap();
        let messages = converted
            .tables
            .iter()
            .find(|table| table.name == "messages")
            .unwrap();
        let policy = messages.read_policy.as_ref().unwrap();
        assert_eq!(
            policy.filters,
            vec![Predicate::Eq(
                Operand::Claim(provider_claim_operand_key("role")),
                Operand::Literal(RecordValue::String("admin".to_owned())),
            )]
        );
    }

    #[test]
    fn converts_enum_policy_literals_as_text_for_native_schema_parity() {
        let legacy_role_id = ObjectId::from_uuid(
            uuid::Uuid::parse_str("0cae56e7-0f54-421c-ba8b-54fcbfec8dd2").unwrap(),
        );
        let schema = SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("access_edges")
                    .column(
                        "grant_role",
                        ColumnType::Enum {
                            variants: vec![
                                "EDITOR".to_owned(),
                                "MANAGER".to_owned(),
                                "VIEWER".to_owned(),
                            ],
                        },
                    )
                    .policies(TablePolicies::new().with_select(PolicyExpr::InList {
                        column: "grant_role".to_owned(),
                        values: vec![
                            PolicyValue::Literal(Value::Text("VIEWER".to_owned())),
                            PolicyValue::Literal(Value::Uuid(legacy_role_id)),
                        ],
                    })),
            )
            .build();

        let converted = convert_public_schema(&schema).unwrap();
        let access_edges = converted
            .tables
            .iter()
            .find(|table| table.name == "access_edges")
            .unwrap();
        let policy = access_edges.read_policy.as_ref().unwrap();
        assert_eq!(
            policy.filters,
            vec![Predicate::In(
                Operand::Column("grant_role".to_owned()),
                vec![
                    Operand::Literal(RecordValue::String("VIEWER".to_owned())),
                    Operand::Literal(RecordValue::Uuid(*legacy_role_id.uuid())),
                ],
            )]
        );
    }

    #[test]
    fn lowers_projected_gather_seed_from_membership_hop() {
        let seed = RelationExpr::Project {
            input: Box::new(RelationExpr::Join {
                left: Box::new(RelationExpr::Filter {
                    input: Box::new(RelationExpr::TableScan {
                        table: "team_entry".into(),
                        alias: None,
                    }),
                    predicate: RelationPredicate::Cmp {
                        left: RelationColumnRef {
                            scope: None,
                            column: "team_id".to_owned(),
                        },
                        op: RelationCmpOp::Eq,
                        right: RelationValueRef::SessionRef(vec![
                            "claims".to_owned(),
                            "sub".to_owned(),
                        ]),
                    },
                }),
                right: Box::new(RelationExpr::TableScan {
                    table: "teams".into(),
                    alias: Some("target".to_owned()),
                }),
                on: vec![RelationJoinCondition {
                    left: RelationColumnRef {
                        scope: None,
                        column: "target".to_owned(),
                    },
                    right: RelationColumnRef {
                        scope: Some("target".to_owned()),
                        column: "id".to_owned(),
                    },
                }],
                join_kind: RelationJoinKind::Inner,
            }),
            columns: vec![RelationProjectColumn {
                alias: "id".to_owned(),
                expr: RelationProjectExpr::Column(RelationColumnRef {
                    scope: Some("target".to_owned()),
                    column: "id".to_owned(),
                }),
            }],
        };

        let step = RelationExpr::Project {
            input: Box::new(RelationExpr::Filter {
                input: Box::new(RelationExpr::TableScan {
                    table: "teams".into(),
                    alias: None,
                }),
                predicate: RelationPredicate::Cmp {
                    left: RelationColumnRef::unscoped("id"),
                    op: RelationCmpOp::Eq,
                    right: RelationValueRef::RowId(RelationRowIdRef::Frontier),
                },
            }),
            columns: vec![RelationProjectColumn {
                alias: "id".to_owned(),
                expr: RelationProjectExpr::Column(RelationColumnRef::unscoped("parent")),
            }],
        };
        let current_row = RelationKeyRef::RowId(RelationRowIdRef::Current);
        let bound = RecursionBound::MaxDepth(4);
        let shape = crate::query::recognize_relation_gather(
            &seed,
            &step,
            &current_row,
            &bound,
            std::slice::from_ref(&current_row),
        )
        .unwrap();
        let (_from, lowered) =
            lower_gather_seed(&TableName::new("resources"), "policy", &shape.seed).unwrap();
        assert_eq!(lowered.table, "team_entry");
        assert_eq!(lowered.user_column.as_deref(), Some("team_id"));
        assert_eq!(lowered.user_claim.as_deref(), Some(DIRECT_USER_ID_CLAIM));
        assert_eq!(lowered.team_column, "target");
    }

    #[test]
    fn delete_inheritance_requires_an_explicit_parent_delete_policy() {
        let owner_policy = PolicyExpr::Cmp {
            column: "owner_id".to_owned(),
            op: CmpOp::Eq,
            value: PolicyValue::SessionRef(vec!["claims".to_owned(), "sub".to_owned()]),
        };
        let schema = SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("documents")
                    .column("owner_id", ColumnType::Text)
                    .policies(
                        TablePolicies::new().with_update(Some(owner_policy), PolicyExpr::True),
                    ),
            )
            .table(
                TableSchemaBuilder::new("attachments")
                    .fk_column("document_id", "documents")
                    .policies(TablePolicies::new().with_insert(PolicyExpr::Inherits {
                        operation: Operation::Delete,
                        via_column: "document_id".to_owned(),
                        max_depth: None,
                    })),
            )
            .build();

        let error = convert_public_schema(&schema)
            .expect_err("UPDATE must not supply an inherited DELETE grant");
        assert_eq!(error.path, "$.attachments.policies.insert.with_check");
        assert_eq!(
            error.message,
            "INHERITS via_column 'document_id' references table 'documents' without a Delete policy"
        );
    }

    #[test]
    fn preserves_operation_specific_inherits_for_complex_child_write_policy() {
        let schema = SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("parents")
                    .column("owner_id", ColumnType::Text)
                    .policies(TablePolicies::new().with_update(
                        Some(PolicyExpr::Or(vec![
                            PolicyExpr::Cmp {
                                column: "owner_id".to_owned(),
                                op: CmpOp::Eq,
                                value: PolicyValue::SessionRef(vec![
                                    "claims".to_owned(),
                                    "sub".to_owned(),
                                ]),
                            },
                            PolicyExpr::Exists {
                                table: "parent_admins".to_owned(),
                                condition: Box::new(PolicyExpr::And(vec![
                                    PolicyExpr::Cmp {
                                        column: "parent_id".to_owned(),
                                        op: CmpOp::Eq,
                                        value: PolicyValue::SessionRef(vec![
                                            "__jazz_outer_row".to_owned(),
                                            "id".to_owned(),
                                        ]),
                                    },
                                    PolicyExpr::Cmp {
                                        column: "user_id".to_owned(),
                                        op: CmpOp::Eq,
                                        value: PolicyValue::SessionRef(vec![
                                            "claims".to_owned(),
                                            "sub".to_owned(),
                                        ]),
                                    },
                                ])),
                            },
                        ])),
                        PolicyExpr::True,
                    )),
            )
            .table(
                TableSchemaBuilder::new("children")
                    .fk_column("parent_id", "parents")
                    .policies(TablePolicies::new().with_insert(PolicyExpr::Inherits {
                        operation: Operation::Update,
                        via_column: "parent_id".to_owned(),
                        max_depth: None,
                    })),
            )
            .table(
                TableSchemaBuilder::new("parent_admins")
                    .fk_column("parent_id", "parents")
                    .column("user_id", ColumnType::Text),
            )
            .build();

        let converted = convert_public_schema(&schema).unwrap();
        let children = converted
            .tables
            .iter()
            .find(|table| table.name == "children")
            .unwrap();
        let inherits = &children
            .write_policies
            .insert_check
            .as_ref()
            .unwrap()
            .inherits[0];
        assert_eq!(inherits.parent_column, "parent_id");
        assert_eq!(inherits.operation, InheritsOperation::Update);
    }

    #[test]
    fn preserves_insert_inherits_when_parent_select_uses_seeded_reachability() {
        let schema = SchemaBuilder::new()
            .table(TableSchemaBuilder::new("teams").column("identity_key", ColumnType::Text))
            .table(
                TableSchemaBuilder::new("team_team_edges")
                    .fk_column("child_team", "teams")
                    .fk_column("parent_team", "teams"),
            )
            .table(TableSchemaBuilder::new("resources"))
            .table(
                TableSchemaBuilder::new("resource_access_edges")
                    .fk_column("resource", "resources")
                    .fk_column("team", "teams"),
            )
            .table(
                TableSchemaBuilder::new("children")
                    .fk_column("resource_id", "resources")
                    .policies(TablePolicies::new().with_insert(PolicyExpr::Inherits {
                        operation: Operation::Select,
                        via_column: "resource_id".to_owned(),
                        max_depth: None,
                    })),
            )
            .build();

        let seed = RelationExpr::Project {
            input: Box::new(RelationExpr::Filter {
                input: Box::new(RelationExpr::TableScan {
                    table: "teams".into(),
                    alias: None,
                }),
                predicate: RelationPredicate::Cmp {
                    left: RelationColumnRef {
                        scope: None,
                        column: "identity_key".to_owned(),
                    },
                    op: RelationCmpOp::Eq,
                    right: RelationValueRef::SessionRef(vec![
                        "claims".to_owned(),
                        "sub".to_owned(),
                    ]),
                },
            }),
            columns: vec![RelationProjectColumn {
                alias: "id".to_owned(),
                expr: RelationProjectExpr::Column(RelationColumnRef {
                    scope: None,
                    column: "id".to_owned(),
                }),
            }],
        };
        let step = RelationExpr::Project {
            input: Box::new(RelationExpr::Join {
                left: Box::new(RelationExpr::Filter {
                    input: Box::new(RelationExpr::TableScan {
                        table: "team_team_edges".into(),
                        alias: None,
                    }),
                    predicate: RelationPredicate::Cmp {
                        left: RelationColumnRef {
                            scope: None,
                            column: "child_team".to_owned(),
                        },
                        op: RelationCmpOp::Eq,
                        right: RelationValueRef::RowId(RelationRowIdRef::Frontier),
                    },
                }),
                right: Box::new(RelationExpr::TableScan {
                    table: "teams".into(),
                    alias: None,
                }),
                on: vec![RelationJoinCondition {
                    left: RelationColumnRef {
                        scope: None,
                        column: "parent_team".to_owned(),
                    },
                    right: RelationColumnRef {
                        scope: None,
                        column: "id".to_owned(),
                    },
                }],
                join_kind: RelationJoinKind::Inner,
            }),
            columns: vec![RelationProjectColumn {
                alias: "id".to_owned(),
                expr: RelationProjectExpr::Column(RelationColumnRef {
                    scope: Some("teams".to_owned()),
                    column: "id".to_owned(),
                }),
            }],
        };
        let access_rel = RelationExpr::Filter {
            input: Box::new(RelationExpr::Join {
                left: Box::new(RelationExpr::Gather {
                    seed: Box::new(seed),
                    step: Box::new(step),
                    frontier_key: RelationKeyRef::RowId(RelationRowIdRef::Current),
                    bound: RecursionBound::MaxDepth(8),
                    dedupe_key: vec![RelationKeyRef::RowId(RelationRowIdRef::Current)],
                }),
                right: Box::new(RelationExpr::TableScan {
                    table: "resource_access_edges".into(),
                    alias: Some("access".to_owned()),
                }),
                on: vec![RelationJoinCondition {
                    left: RelationColumnRef {
                        scope: None,
                        column: "id".to_owned(),
                    },
                    right: RelationColumnRef {
                        scope: Some("access".to_owned()),
                        column: "team".to_owned(),
                    },
                }],
                join_kind: RelationJoinKind::Inner,
            }),
            predicate: RelationPredicate::Cmp {
                left: RelationColumnRef {
                    scope: Some("access".to_owned()),
                    column: "resource".to_owned(),
                },
                op: RelationCmpOp::Eq,
                right: RelationValueRef::RowId(RelationRowIdRef::Outer),
            },
        };

        let mut schema = schema;
        schema
            .get_mut(&TableName::new("resources"))
            .unwrap()
            .policies
            .select
            .using = Some(PolicyExpr::ExistsRel { rel: access_rel });

        let converted = convert_public_schema(&schema).unwrap();
        let children = converted
            .tables
            .iter()
            .find(|table| table.name == "children")
            .unwrap();
        let inherits = &children
            .write_policies
            .insert_check
            .as_ref()
            .unwrap()
            .inherits[0];
        assert_eq!(inherits.parent_column, "resource_id");
        assert_eq!(inherits.operation, InheritsOperation::Select);
    }

    #[test]
    fn preserves_inherited_select_branch_parent_policy_as_native_atom() {
        let schema = SchemaBuilder::new()
            .table(TableSchemaBuilder::new("chats").column("name", ColumnType::Text))
            .table(
                TableSchemaBuilder::new("chatMembers")
                    .fk_column("chatId", "chats")
                    .column("userId", ColumnType::Text),
            )
            .table(
                TableSchemaBuilder::new("messages")
                    .fk_column("chatId", "chats")
                    .policies(TablePolicies::new().with_select(PolicyExpr::Exists {
                        table: "chatMembers".to_owned(),
                        condition: Box::new(PolicyExpr::And(vec![
                            PolicyExpr::Cmp {
                                column: "chatId".to_owned(),
                                op: CmpOp::Eq,
                                value: PolicyValue::SessionRef(vec![
                                    "__jazz_outer_row".to_owned(),
                                    "chatId".to_owned(),
                                ]),
                            },
                            PolicyExpr::Cmp {
                                column: "userId".to_owned(),
                                op: CmpOp::Eq,
                                value: PolicyValue::SessionRef(vec![
                                    "claims".to_owned(),
                                    "sub".to_owned(),
                                ]),
                            },
                        ])),
                    })),
            )
            .table(
                TableSchemaBuilder::new("reactions")
                    .fk_column("messageId", "messages")
                    .policies(TablePolicies::new().with_select(PolicyExpr::Inherits {
                        operation: Operation::Select,
                        via_column: "messageId".to_owned(),
                        max_depth: None,
                    })),
            )
            .build();

        let converted = convert_public_schema(&schema).unwrap();
        let reactions = converted
            .tables
            .iter()
            .find(|table| table.name == "reactions")
            .unwrap();
        let policy = reactions.read_policy.as_ref().unwrap();
        assert!(policy.policy_branches.is_empty());
        assert!(policy.joins.is_empty());
        assert_eq!(policy.inherits.len(), 1);
        assert_eq!(policy.inherits[0].parent_column, "messageId");
        assert_eq!(policy.inherits[0].operation, InheritsOperation::Select);
    }

    #[test]
    fn preserves_nested_inherited_select_branch_parent_policy_as_native_atom() {
        let schema = SchemaBuilder::new()
            .table(TableSchemaBuilder::new("chats").column("name", ColumnType::Text))
            .table(
                TableSchemaBuilder::new("chatMembers")
                    .fk_column("chatId", "chats")
                    .column("userId", ColumnType::Text),
            )
            .table(
                TableSchemaBuilder::new("canvases")
                    .fk_column("chatId", "chats")
                    .policies(TablePolicies::new().with_select(PolicyExpr::Exists {
                        table: "chatMembers".to_owned(),
                        condition: Box::new(PolicyExpr::And(vec![
                            PolicyExpr::Cmp {
                                column: "chatId".to_owned(),
                                op: CmpOp::Eq,
                                value: PolicyValue::SessionRef(vec![
                                    "__jazz_outer_row".to_owned(),
                                    "chatId".to_owned(),
                                ]),
                            },
                            PolicyExpr::Cmp {
                                column: "userId".to_owned(),
                                op: CmpOp::Eq,
                                value: PolicyValue::SessionRef(vec![
                                    "claims".to_owned(),
                                    "sub".to_owned(),
                                ]),
                            },
                        ])),
                    })),
            )
            .table(
                TableSchemaBuilder::new("strokes")
                    .fk_column("canvasId", "canvases")
                    .policies(TablePolicies::new().with_select(PolicyExpr::Inherits {
                        operation: Operation::Select,
                        via_column: "canvasId".to_owned(),
                        max_depth: None,
                    })),
            )
            .build();

        let converted = convert_public_schema(&schema).unwrap();
        let strokes = converted
            .tables
            .iter()
            .find(|table| table.name == "strokes")
            .unwrap();
        let policy = strokes.read_policy.as_ref().unwrap();
        assert!(policy.policy_branches.is_empty());
        assert!(policy.joins.is_empty());
        assert_eq!(policy.inherits.len(), 1);
        assert_eq!(policy.inherits[0].parent_column, "canvasId");
        assert_eq!(policy.inherits[0].operation, InheritsOperation::Select);
    }

    #[test]
    fn converts_reverse_inherited_select_to_source_table_join() {
        let schema = SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("attachments")
                    .fk_column("fileId", "files")
                    .column("ownerId", ColumnType::Text)
                    .policies(TablePolicies::new().with_select(PolicyExpr::Cmp {
                        column: "ownerId".to_owned(),
                        op: CmpOp::Eq,
                        value: PolicyValue::SessionRef(vec!["claims".to_owned(), "sub".to_owned()]),
                    })),
            )
            .table(
                TableSchemaBuilder::new("files")
                    .column("name", ColumnType::Text)
                    .policies(
                        TablePolicies::new().with_select(PolicyExpr::InheritsReferencing {
                            operation: Operation::Select,
                            source_table: "attachments".to_owned(),
                            via_column: "fileId".to_owned(),
                            max_depth: None,
                        }),
                    ),
            )
            .build();

        let converted = convert_public_schema(&schema).unwrap();
        let files = converted
            .tables
            .iter()
            .find(|table| table.name == "files")
            .unwrap();
        let policy = files.read_policy.as_ref().unwrap();
        assert!(policy.filters.is_empty());
        assert_eq!(policy.joins.len(), 1);
        let join = &policy.joins[0];
        assert_eq!(join.table, "attachments");
        assert_eq!(join.on_column, "fileId");
        assert_eq!(join.target, JoinTarget::Column);
        assert_eq!(join.source_column, None);
        assert_eq!(
            join.filters,
            vec![Predicate::Eq(
                Operand::Column("ownerId".to_owned()),
                Operand::Claim(DIRECT_USER_ID_CLAIM.to_owned()),
            )]
        );
    }

    #[test]
    fn converts_reverse_inherited_select_with_nested_source_policy() {
        let schema = SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("teams")
                    .column("ownerId", ColumnType::Text)
                    .policies(TablePolicies::new().with_select(PolicyExpr::Cmp {
                        column: "ownerId".to_owned(),
                        op: CmpOp::Eq,
                        value: PolicyValue::SessionRef(vec!["claims".to_owned(), "sub".to_owned()]),
                    })),
            )
            .table(
                TableSchemaBuilder::new("attachments")
                    .fk_column("fileId", "files")
                    .fk_column("teamId", "teams")
                    .policies(TablePolicies::new().with_select(PolicyExpr::Inherits {
                        operation: Operation::Select,
                        via_column: "teamId".to_owned(),
                        max_depth: None,
                    })),
            )
            .table(
                TableSchemaBuilder::new("files")
                    .column("name", ColumnType::Text)
                    .policies(
                        TablePolicies::new().with_select(PolicyExpr::InheritsReferencing {
                            operation: Operation::Select,
                            source_table: "attachments".to_owned(),
                            via_column: "fileId".to_owned(),
                            max_depth: None,
                        }),
                    ),
            )
            .build();

        let converted = convert_public_schema(&schema).unwrap();
        let files = converted
            .tables
            .iter()
            .find(|table| table.name == "files")
            .unwrap();
        let policy = files.read_policy.as_ref().unwrap();
        assert_eq!(policy.policy_branches.len(), 1);
        let branch = &policy.policy_branches[0];
        assert_eq!(branch.joins.len(), 1);
        let attachment_join = &branch.joins[0];
        assert_eq!(attachment_join.table, "attachments");
        assert_eq!(attachment_join.on_column, "fileId");
        assert_eq!(attachment_join.nested_joins.len(), 1);
        let team_join = &attachment_join.nested_joins[0];
        assert_eq!(team_join.table, "teams");
        assert_eq!(team_join.target, JoinTarget::RowId);
        assert_eq!(team_join.source_column.as_deref(), Some("teamId"));
        assert_eq!(
            team_join.filters,
            vec![Predicate::Eq(
                Operand::Column("ownerId".to_owned()),
                Operand::Claim(DIRECT_USER_ID_CLAIM.to_owned()),
            )]
        );
    }

    // This conversion-boundary test is intentionally internal: the important
    // contract is that an unrepresentable public policy is rejected before it
    // can be published as a native schema with different traversal semantics.
    #[test]
    fn rejects_depth_limited_inherited_select_in_reverse_source_policy() {
        let schema = SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("teams")
                    .policies(TablePolicies::new().with_select(PolicyExpr::True)),
            )
            .table(
                TableSchemaBuilder::new("attachments")
                    .fk_column("fileId", "files")
                    .fk_column("teamId", "teams")
                    .policies(TablePolicies::new().with_select(PolicyExpr::Inherits {
                        operation: Operation::Select,
                        via_column: "teamId".to_owned(),
                        max_depth: Some(1),
                    })),
            )
            .table(
                TableSchemaBuilder::new("files").policies(TablePolicies::new().with_select(
                    PolicyExpr::InheritsReferencing {
                        operation: Operation::Select,
                        source_table: "attachments".to_owned(),
                        via_column: "fileId".to_owned(),
                        max_depth: None,
                    },
                )),
            )
            .build();

        let error = convert_public_schema(&schema).unwrap_err();
        assert!(error.to_string().contains(
            "bounded SELECT INHERITS under INHERITS_REFERENCING is unsupported because its expanded join chain cannot preserve max_depth"
        ));
    }

    #[test]
    fn converts_exists_rel_gather_seeded_reachability_to_core_query() {
        let schema = SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("resources")
                    .column("label", ColumnType::Text)
                    .policies(TablePolicies::new().with_select(PolicyExpr::ExistsRel {
                        rel: RelationExpr::Filter {
                            input: Box::new(RelationExpr::Join {
                                left: Box::new(RelationExpr::Gather {
                                    seed: Box::new(RelationExpr::Project {
                                        input: Box::new(RelationExpr::Filter {
                                            input: Box::new(RelationExpr::TableScan {
                                                table: "user_team_edges".into(),
                                                alias: None,
                                            }),
                                            predicate: RelationPredicate::Cmp {
                                                left: RelationColumnRef {
                                                    scope: Some("user_team_edges".to_owned()),
                                                    column: "user_id".to_owned(),
                                                },
                                                op: RelationCmpOp::Eq,
                                                right: RelationValueRef::SessionRef(vec![
                                                    "claims".to_owned(),
                                                    "sub".to_owned(),
                                                ]),
                                            },
                                        }),
                                        columns: vec![RelationProjectColumn {
                                            alias: "id".to_owned(),
                                            expr: RelationProjectExpr::Column(RelationColumnRef {
                                                scope: Some("user_team_edges".to_owned()),
                                                column: "team".to_owned(),
                                            }),
                                        }],
                                    }),
                                    step: Box::new(RelationExpr::Project {
                                        input: Box::new(RelationExpr::Filter {
                                            input: Box::new(RelationExpr::TableScan {
                                                table: "team_team_edges".into(),
                                                alias: None,
                                            }),
                                            predicate: RelationPredicate::And(vec![
                                                RelationPredicate::Cmp {
                                                    left: RelationColumnRef {
                                                        scope: Some("team_team_edges".to_owned()),
                                                        column: "child_team".to_owned(),
                                                    },
                                                    op: RelationCmpOp::Eq,
                                                    right: RelationValueRef::RowId(
                                                        RelationRowIdRef::Frontier,
                                                    ),
                                                },
                                                RelationPredicate::Cmp {
                                                    left: RelationColumnRef {
                                                        scope: Some("team_team_edges".to_owned()),
                                                        column: "enabled".to_owned(),
                                                    },
                                                    op: RelationCmpOp::Eq,
                                                    right: RelationValueRef::literal(
                                                        Value::Boolean(true),
                                                    ),
                                                },
                                            ]),
                                        }),
                                        columns: vec![RelationProjectColumn {
                                            alias: "id".to_owned(),
                                            expr: RelationProjectExpr::Column(RelationColumnRef {
                                                scope: Some("team_team_edges".to_owned()),
                                                column: "parent_team".to_owned(),
                                            }),
                                        }],
                                    }),
                                    frontier_key: RelationKeyRef::RowId(RelationRowIdRef::Current),
                                    bound: RecursionBound::MaxDepth(8),
                                    dedupe_key: vec![RelationKeyRef::RowId(
                                        RelationRowIdRef::Current,
                                    )],
                                }),
                                right: Box::new(RelationExpr::TableScan {
                                    table: "resource_access_edges".into(),
                                    alias: Some("access".to_owned()),
                                }),
                                on: vec![RelationJoinCondition {
                                    left: RelationColumnRef {
                                        scope: None,
                                        column: "id".to_owned(),
                                    },
                                    right: RelationColumnRef {
                                        scope: Some("access".to_owned()),
                                        column: "team".to_owned(),
                                    },
                                }],
                                join_kind: RelationJoinKind::Inner,
                            }),
                            predicate: RelationPredicate::And(vec![
                                RelationPredicate::Cmp {
                                    left: RelationColumnRef {
                                        scope: Some("access".to_owned()),
                                        column: "resource".to_owned(),
                                    },
                                    op: RelationCmpOp::Eq,
                                    right: RelationValueRef::RowId(RelationRowIdRef::Outer),
                                },
                                RelationPredicate::Cmp {
                                    left: RelationColumnRef {
                                        scope: Some("access".to_owned()),
                                        column: "grant_role".to_owned(),
                                    },
                                    op: RelationCmpOp::Eq,
                                    right: RelationValueRef::literal(Value::Text(
                                        "viewer".to_owned(),
                                    )),
                                },
                            ]),
                        },
                    })),
            )
            .table(TableSchemaBuilder::new("teams"))
            .table(
                TableSchemaBuilder::new("user_team_edges")
                    .column("user_id", ColumnType::Uuid)
                    .fk_column("team", "teams"),
            )
            .table(
                TableSchemaBuilder::new("team_team_edges")
                    .fk_column("child_team", "teams")
                    .fk_column("parent_team", "teams")
                    .column("enabled", ColumnType::Boolean),
            )
            .table(
                TableSchemaBuilder::new("resource_access_edges")
                    .fk_column("resource", "resources")
                    .fk_column("team", "teams")
                    .column("grant_role", ColumnType::Text),
            )
            .build();

        let converted = convert_public_schema(&schema).unwrap();
        let resources = converted
            .tables
            .iter()
            .find(|table| table.name == "resources")
            .unwrap();
        let reachable = &resources.read_policy.as_ref().unwrap().reachable[0];
        assert_eq!(reachable.access_table, "resource_access_edges");
        assert_eq!(reachable.access_row_column, "resource");
        assert_eq!(reachable.access_team_column, "team");
        assert_eq!(reachable.edge_table, "team_team_edges");
        assert_eq!(reachable.edge_member_column, "child_team");
        assert_eq!(reachable.edge_parent_column, "parent_team");
        assert_eq!(
            reachable.edge_filters,
            vec![Predicate::Eq(
                Operand::Column("enabled".to_owned()),
                Operand::Literal(jazz_types::records::Value::Bool(true)),
            )]
        );
        assert_eq!(reachable.bound, crate::query::RecursionBound::MaxDepth(8));
        assert_eq!(
            reachable.access_filters,
            vec![Predicate::Eq(
                Operand::Column("grant_role".to_owned()),
                Operand::Literal(jazz_types::records::Value::String("viewer".to_owned())),
            )]
        );
        let seed = reachable.seed.as_ref().unwrap();
        assert_eq!(seed.table, "user_team_edges");
        assert_eq!(seed.user_column.as_deref(), Some("user_id"));
        assert_eq!(seed.user_claim.as_deref(), Some(DIRECT_USER_ID_CLAIM));
        assert_eq!(seed.team_column, "team");
    }

    /// An address names one row: an `InheritsFrom` in a table's own policy
    /// whose `id_column` or `table_column` is one of that table's array
    /// columns is refused as not scalar, at its own path and
    /// under `Or`; the scalar pair passes.
    ///
    /// ```text
    /// members.insert = IF(scopeId, identifiers: [uuid])          ✗
    /// members.insert = false ∨ IF(scopeIds: [uuid], identifier)  ✗
    /// members.insert = IF(scopeId, identifier)                   ✓
    /// ```
    ///
    /// A unit test: only Jazz's system tables may hold an `InheritsFrom`,
    /// and the registered fragment has scalar address columns alone, so no
    /// deployable schema reaches these top-level paths. The integration
    /// tests in `inherits_from_refusals.rs` reach the check inside an
    /// `exists` on an app table.
    #[test]
    fn a_top_level_inherits_from_with_a_non_scalar_address_column_is_refused() {
        let uuids = || ColumnType::Array {
            element: Box::new(ColumnType::Uuid),
        };
        let address = |table_column: &str, id_column: &str| PolicyExpr::InheritsFrom {
            operation: Operation::Select,
            table_column: table_column.to_owned(),
            id_column: id_column.to_owned(),
            tables: vec!["projects".to_owned()],
            branch_column: None,
        };
        let members = |check: PolicyExpr| {
            SchemaBuilder::new()
                .table(
                    TableSchemaBuilder::new("projects")
                        .column("name", ColumnType::Text)
                        .policies(TablePolicies::new().with_select(PolicyExpr::True)),
                )
                .table(
                    TableSchemaBuilder::new("__e2ee_members")
                        .column("scopeId", ColumnType::Uuid)
                        .column("identifier", ColumnType::Uuid)
                        .column("identifiers", uuids())
                        .column("scopeIds", uuids())
                        .policies(
                            TablePolicies::new()
                                .with_select(PolicyExpr::True)
                                .with_insert(check),
                        ),
                )
                .build()
        };
        let insert = "$.__e2ee_members.policies.insert.with_check";

        check_deployable_policies(&members(address("scopeId", "identifier")))
            .expect("a scalar address passes");
        for (check, path, column) in [
            (
                address("scopeId", "identifiers"),
                format!("{insert}.InheritsFrom.id_column"),
                "identifiers",
            ),
            (
                PolicyExpr::Or(vec![PolicyExpr::False, address("scopeIds", "identifier")]),
                format!("{insert}.Or[1].InheritsFrom.table_column"),
                "scopeIds",
            ),
        ] {
            let error = check_deployable_policies(&members(check)).expect_err("refused");
            assert_eq!(error.path, path, "{error}");
            assert!(
                error
                    .message()
                    .contains(&format!("must be a scalar column, but `{column}` is not")),
                "{error}"
            );
        }
    }
}

/// Specialised index declarations (SPEC 20.1): validation, ids and the
/// declaration encoding. Lower-level than the black-box tests in
/// `crates/jazz/tests`: ids and encodings are byte contracts, pinned here.
#[cfg(test)]
mod specialised_index_tests {
    use super::*;
    use crate::model::public_api::types::{
        SchemaBuilder, SchemaHash, TableSchemaBuilder, TextField, VectorMetric,
    };

    fn notes(with: impl FnOnce(TableSchemaBuilder) -> TableSchemaBuilder) -> Schema {
        let table = TableSchemaBuilder::new("notes")
            .column("title", ColumnType::Text)
            .nullable_column("body", ColumnType::Text)
            .column("embedding", ColumnType::Vector { dimensions: 3 })
            .column("lat", ColumnType::Double)
            .column("lng", ColumnType::Double)
            .column("location", ColumnType::Point)
            .column("stars", ColumnType::Integer);
        SchemaBuilder::new().table(with(table)).build()
    }

    fn all_kinds(table: TableSchemaBuilder) -> TableSchemaBuilder {
        table
            .text_index(
                "search",
                [("title", 4), ("body", 1)],
                "jazz-text/1:en",
                true,
            )
            .vector_index("similar", "embedding", VectorMetric::Cosine)
            .geo_index("place", "location")
    }

    fn refusal(with: impl FnOnce(TableSchemaBuilder) -> TableSchemaBuilder) -> String {
        convert_public_schema(&notes(with))
            .expect_err("the declaration is refused")
            .to_string()
    }

    /// A schema without specialised indexes keeps the ids it had before
    /// they existed: its runtime version id, compatibility id and public
    /// `SchemaHash` are pinned to the values the base commit computes.
    #[test]
    fn ids_without_specialised_indexes_are_unchanged() {
        let schema = SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("title", ColumnType::Text)
                    .nullable_column("body", ColumnType::Text)
                    .column("embedding", ColumnType::Bytea)
                    .column("lat", ColumnType::Double)
                    .column("lng", ColumnType::Double)
                    .column("stars", ColumnType::Integer),
            )
            .build();
        let converted = convert_public_schema(&schema).unwrap();
        assert_eq!(
            converted.version_id().0.to_string(),
            "79947f8f-1d52-5066-ae92-8630785fa04d",
            "version id"
        );
        assert_eq!(
            converted.compatibility_id().0.to_string(),
            "56c2431b-dc46-53a2-850c-2ea08846f089",
            "compatibility id"
        );
        assert_eq!(
            SchemaHash::compute(&schema).to_hex(),
            "e2c1d294a9158cd1a514ff903b35f39b18915df70cae62c2ae0d77372fbcd6df",
            "SchemaHash"
        );
    }

    /// Adding, changing or dropping a specialised index is a new version
    /// with the same compatibility id: rows are stored and synced as before.
    #[test]
    fn specialised_indexes_are_part_of_the_version_id_only() {
        let plain = convert_public_schema(&notes(|table| table)).unwrap();
        let indexed = convert_public_schema(&notes(all_kinds)).unwrap();
        let reweighted = convert_public_schema(&notes(|table| {
            table.text_index("search", [("title", 5)], "jazz-text/1:en", true)
        }))
        .unwrap();
        assert_ne!(plain.version_id(), indexed.version_id());
        assert_ne!(indexed.version_id(), reweighted.version_id());
        assert_eq!(plain.compatibility_id(), indexed.compatibility_id());
        assert_eq!(plain.compatibility_id(), reweighted.compatibility_id());
        assert_ne!(
            SchemaHash::compute(&notes(|table| table)),
            SchemaHash::compute(&notes(all_kinds))
        );
        // Declaration order does not matter: indexes are kept by name.
        let reordered = notes(|table| {
            table
                .geo_index("place", "location")
                .vector_index("similar", "embedding", VectorMetric::Cosine)
                .text_index(
                    "search",
                    [("body", 1), ("title", 4)],
                    "jazz-text/1:en",
                    true,
                )
        });
        let expected = notes(all_kinds);
        assert_eq!(
            convert_public_schema(&reordered).unwrap().version_id(),
            convert_public_schema(&expected).unwrap().version_id()
        );
        assert_eq!(
            SchemaHash::compute(&reordered),
            SchemaHash::compute(&expected)
        );
        assert_eq!(
            indexed.tables()[0]
                .specialised_indexes
                .iter()
                .map(|index| index.name.as_str())
                .collect::<Vec<_>>(),
            ["place", "search", "similar"]
        );
    }

    /// A text field's weight and reference length are part of its
    /// declaration: changing either is a new version (the index rebuilds),
    /// while a bare weight means the default length of 32.
    #[test]
    fn a_text_fields_weight_and_length_are_its_identity() {
        let with = |field: TextField| {
            convert_public_schema(&notes(|table| {
                table.text_index("search", [("title", field)], "jazz-text/1:en", false)
            }))
            .unwrap()
            .version_id()
        };
        let bare = convert_public_schema(&notes(|table| {
            table.text_index("search", [("title", 4)], "jazz-text/1:en", false)
        }))
        .unwrap()
        .version_id();
        assert_eq!(
            bare,
            with(TextField {
                weight: 4,
                length: 32
            })
        );
        assert_ne!(
            bare,
            with(TextField {
                weight: 4,
                length: 256
            })
        );
        assert_ne!(
            bare,
            with(TextField {
                weight: 5,
                length: 32
            })
        );
    }

    /// `jazz-ix-decl/1` is a durable encoding (the `_jazz_ix.decl` bytes
    /// and part of schema ids): pinned per kind.
    #[test]
    fn declaration_bytes_are_pinned() {
        let schema = notes(all_kinds);
        let table = &schema[&TableName::new("notes")];
        let hex = |name: &str| {
            let index = table
                .specialised_indexes
                .iter()
                .find(|index| index.name == name)
                .unwrap();
            ::hex::encode(index.canonical_bytes())
        };
        assert_eq!(
            hex("search"),
            "000000000000000e6a617a7a2d69782d6465636c2f3100000000000000067365617263680000000000000000020000000000000004626f647901002000000000000000057469746c65040020000000000000000e6a617a7a2d746578742f313a656e0100"
        );
        assert_eq!(
            hex("similar"),
            "000000000000000e6a617a7a2d69782d6465636c2f31000000000000000773696d696c6172010000000000000009656d62656464696e67000000"
        );
        assert_eq!(
            hex("place"),
            "000000000000000e6a617a7a2d69782d6465636c2f310000000000000005706c6163650200000000000000086c6f636174696f6e00"
        );
    }

    /// `SPEC/fixtures/ix/decl-v1.json` pins `jazz-ix-decl/1` (SPEC 20.1):
    /// each case's declaration, its canonical bytes and their SHA-256 (the
    /// hash a search names). `JAZZ_UPDATE_FIXTURES=1` rewrites it.
    #[test]
    fn declaration_fixture_is_what_the_encoder_writes() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../SPEC/fixtures/ix/decl-v1.json"
        );
        let index = |name: &str, kind: SpecialisedIndexKind, server_only: bool| SpecialisedIndex {
            name: name.into(),
            kind,
            server_only,
        };
        let cases = [
            (
                "text, two fields, a declared length, prefix",
                index(
                    "search",
                    SpecialisedIndexKind::Text {
                        fields: std::collections::BTreeMap::from([
                            (
                                "body".to_owned(),
                                TextField {
                                    weight: 1,
                                    length: 256,
                                },
                            ),
                            ("title".to_owned(), TextField::weight(4)),
                        ]),
                        analyzer: "jazz-text/1:en".into(),
                        prefix: true,
                    },
                    false,
                ),
            ),
            (
                "vector, l2",
                index(
                    "similar",
                    SpecialisedIndexKind::Vector {
                        column: "embedding".into(),
                        metric: VectorMetric::L2,
                        ann: crate::model::public_api::types::VectorAnn::Exact,
                    },
                    false,
                ),
            ),
            (
                "geo, server-only",
                index(
                    "place",
                    SpecialisedIndexKind::Geo {
                        column: "location".into(),
                    },
                    true,
                ),
            ),
        ];
        let written = serde_json::json!({
            "encoding": "jazz-ix-decl/1",
            "columns": "a declaration is hashed with its columns' stored names (SPEC 20.4), \
                        so a rename-only migration changes no hash",
            "cases": cases.iter().map(|(about, index)| serde_json::json!({
                "about": about,
                "declaration": index,
                "bytes_hex": ::hex::encode(index.canonical_bytes()),
                "sha256_hex": ::hex::encode(index.declaration_hash()),
            })).collect::<Vec<_>>(),
        });
        let text = serde_json::to_string_pretty(&written).unwrap() + "\n";
        if std::env::var_os("JAZZ_UPDATE_FIXTURES").is_some() {
            std::fs::write(path, &text).unwrap();
        }
        let committed: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(path).expect("fixture")).unwrap();
        assert_eq!(committed, written);
        for case in committed["cases"].as_array().unwrap() {
            let index: SpecialisedIndex =
                serde_json::from_value(case["declaration"].clone()).unwrap();
            assert_eq!(::hex::encode(index.canonical_bytes()), case["bytes_hex"]);
        }
    }

    /// Every declaration error names the table, the index and the option.
    #[test]
    fn invalid_declarations_are_refused_with_their_path() {
        assert_eq!(
            refusal(|t| t.text_index("Search", [("title", 1)], "jazz-text/1:en", false)),
            "$.notes.specialised_indexes.Search: a specialised index name is [a-z][a-z0-9_]*, at \
             most 32 bytes"
        );
        assert_eq!(
            refusal(|t| t.text_index(&"s".repeat(33), [("title", 1)], "jazz-text/1:en", false))
                .split(':')
                .nth(1)
                .unwrap()
                .trim(),
            "a specialised index name is [a-z][a-z0-9_]*, at most 32 bytes"
        );
        assert_eq!(
            refusal(|t| t
                .text_index("search", [("title", 1)], "jazz-text/1:en", false)
                .geo_index("search", "location")),
            "$.notes.specialised_indexes.search: two specialised indexes with the same name"
        );
        assert_eq!(
            refusal(|t| t.text_index::<u8>("search", [], "jazz-text/1:en", false)),
            "$.notes.specialised_indexes.search.text: a text index needs at least one field"
        );
        assert_eq!(
            refusal(|t| t.text_index("search", [("missing", 1)], "jazz-text/1:en", false)),
            "$.notes.specialised_indexes.search.text.missing: table notes has no column `missing`"
        );
        assert_eq!(
            refusal(|t| t.text_index("search", [("stars", 1)], "jazz-text/1:en", false)),
            "$.notes.specialised_indexes.search.text.stars: a text index field must be a string \
             column"
        );
        for weight in [0, 16] {
            assert_eq!(
                refusal(|t| t.text_index("search", [("title", weight)], "jazz-text/1:en", false)),
                "$.notes.specialised_indexes.search.text.title: a field weight is an integer from \
                 1 to 15"
            );
        }
        for length in [0, 4097] {
            assert_eq!(
                refusal(|t| t.text_index(
                    "search",
                    [("title", TextField { weight: 1, length })],
                    "jazz-text/1:en",
                    false
                )),
                "$.notes.specialised_indexes.search.text.title.length: a field's reference length \
                 is an integer from 1 to 4096"
            );
        }
        assert_eq!(
            refusal(|t| t.text_index("search", [("title", 1)], "jazz-text/2:en", false)),
            "$.notes.specialised_indexes.search.analyzer: unknown analyzer `jazz-text/2:en`; \
             analyzers are jazz-text/1:en, jazz-text/1:simple"
        );
        assert_eq!(
            refusal(|t| t.vector_index("similar", "title", VectorMetric::L2)),
            "$.notes.specialised_indexes.similar.vector: a vector index needs a vector column"
        );
        assert_eq!(
            refusal(|t| t.geo_index("place", "lat")),
            "$.notes.specialised_indexes.place.geo: a geo index needs a point column"
        );
        let mut server_only = notes(|t| t.geo_index("place", "location"));
        server_only
            .get_mut(&TableName::new("notes"))
            .unwrap()
            .specialised_indexes[0]
            .server_only = true;
        assert_eq!(
            convert_public_schema(&server_only)
                .expect_err("not supported yet")
                .to_string(),
            "$.notes.specialised_indexes.place.serverOnly: serverOnly indexes are not supported yet"
        );
        assert_eq!(
            refusal(|t| t.index_only(["embedding"])),
            "$.notes.indexed_columns.embedding: a vector column has no B-tree index; declare a \
             `vector` index to search it"
        );
    }
}
