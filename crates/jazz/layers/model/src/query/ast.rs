/// Holds the place of a variant that was removed from a serialized enum, so
/// the variants after it keep their positional (postcard) tags. It has no
/// values: nothing can build one, and decoding one is refused.
///
/// Predicates held payload-enum matches here until 2.0.0-alpha.66, when
/// enums with payloads were removed (jazz#5758).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum RemovedVariant {}

impl serde::Serialize for RemovedVariant {
    fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
        match *self {}
    }
}

impl<'de> serde::Deserialize<'de> for RemovedVariant {
    fn deserialize<D: serde::Deserializer<'de>>(_: D) -> Result<Self, D::Error> {
        Err(serde::de::Error::custom(
            "this variant was removed (payload-enum matches, removed in 2.0.0-alpha.66)",
        ))
    }
}

/// Namespace used for query shape and binding UUIDv5 ids.
const QUERY_NAMESPACE: uuid::Uuid = uuid::uuid!("5d39e9ed-88f3-5b58-b8db-8786b02f5d2f");

/// Query AST shared by bindings, replicas and the SQL compiler.
#[derive(Clone, Debug, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(remote = "Self")]
pub struct Query {
    /// Root table.
    pub table: String,
    /// Conjunctive filters. Flat-join filters may address a source-qualified
    /// column and are evaluated on that source before the inner join.
    pub filters: Vec<Predicate>,
    /// Junction traversals.
    pub joins: Vec<JoinVia>,
    /// Flat relational output. This is deliberately distinct from `joins`:
    /// `JoinVia` is an existential traversal, while a flat join emits every
    /// matching source tuple.
    #[serde(default)]
    pub flat_join: Option<FlatJoin>,
    /// Policy-only disjunctive branches.
    #[serde(default)]
    pub policy_branches: Vec<PolicyBranch>,
    /// Recursive reachability traversals.
    pub reachable: Vec<ReachableVia>,
    /// Parent-policy inheritance atoms.
    #[serde(default)]
    pub inherits: Vec<InheritsVia>,
    /// Included reference paths.
    pub includes: Vec<Include>,
    /// Correlated arrays assembled into recursive values by the output terminal.
    #[serde(default)]
    pub array_subqueries: Vec<ArraySubquery>,
    /// Selected application columns. Row id is always included.
    #[serde(default)]
    pub select: Option<Vec<String>>,
    /// Result-level ordering keys, applied in order before pagination.
    #[serde(default)]
    pub order_by: Vec<OrderBy>,
    /// Result-level aggregate output. Boxed so a non-aggregate `Query` (the
    /// common case) stays small — this flows into `SyncMessage`, so its size
    /// is on the sync hot path.
    #[serde(default)]
    pub aggregate: Option<Box<AggregateQuery>>,
    /// Maximum number of rows.
    #[serde(default)]
    pub limit: Option<usize>,
    /// Number of rows to skip after filtering.
    #[serde(default)]
    pub offset: usize,
    /// Retained output-changing relation facade. This is normalized directly
    /// into the row-set algebra; `table` remains the real-row materialization
    /// table for the result.
    #[serde(default, with = "relation_query_wire")]
    pub relation: Option<RelationQuery>,
    /// Selected columns read only in part (SPEC 19.12): each reads only the
    /// chunks its range or pointer covers. Root rows only.
    #[serde(default)]
    pub partial: Vec<PartialSelect>,
    /// Resume after this position in the row order.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<Box<Cursor>>,
}

/// Saved row ID, order values and branch columns, keyed by their public names.
pub type Cursor = BTreeMap<String, Value>;

impl Query {
    /// Columns that can distinguish rows after applying equality filters.
    pub fn cursor_columns<'a>(&'a self, branch_by: &'a [String]) -> impl Iterator<Item = &'a str> {
        let mut order = self.order_by.as_slice();
        if branch_by.is_empty() && let Some(id) = order.iter().position(|key| key.column == "id") {
            order = &order[..id];
        }
        let fixed = |name: &str| {
            self.filters.iter().any(|filter| match filter {
                Predicate::Eq(Operand::Column(column), Operand::Literal(_) | Operand::Param(_))
                | Predicate::IsNull(Operand::Column(column)) => column == name,
                _ => false,
            })
        };
        order
            .iter()
            .map(|key| key.column.as_str())
            .filter(move |name| !fixed(name))
            .chain(std::iter::once("id"))
            .chain(branch_by.iter().map(String::as_str))
    }

    /// A cursor addresses a row of the root table.
    pub fn validate_cursor_shape(&self) -> Result<(), QueryError> {
        if self.after.is_some()
            && (self.aggregate.is_some()
                || self.flat_join.is_some()
                || self.relation.is_some()
                || self.uses_history())
        {
            return Err(QueryError::UnsupportedRelationQuery(
                "cursor pagination requires a table query".into(),
            ));
        }
        Ok(())
    }
}

/// A selected column read only in part.
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub struct PartialSelect {
    /// The selected column.
    pub column: String,
    /// The part of it read.
    pub part: Part,
}

/// What part of a large-capable value a selection reads. Ranges are
/// half-open `[from, to)`.
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub enum Part {
    /// Bytes of a bytes column.
    Bytes {
        /// First bytes offset read.
        from: u64,
        /// Offset just past the last read.
        to: u64,
    },
    /// UTF-16 code units of a text column.
    TextUtf16 {
        /// First UTF-16 code units offset read.
        from: u64,
        /// Offset just past the last read.
        to: u64,
    },
    /// UTF-8 bytes of a text column, on code point boundaries.
    TextUtf8 {
        /// First UTF-8 bytes offset read.
        from: u64,
        /// Offset just past the last read.
        to: u64,
    },
    /// The subtree at an RFC 6901 pointer of a JSON column.
    JsonPointer(String),
}

impl Part {
    /// The UTF-8 byte range `range` of a text column ([`Part::TextUtf8`]):
    /// offsets are `str` indices, and a range that splits a code point is
    /// refused.
    pub fn text(range: std::ops::Range<usize>) -> Self {
        Self::TextUtf8 {
            from: range.start as u64,
            to: range.end as u64,
        }
    }

    /// The byte range `range` of a bytes column ([`Part::Bytes`]).
    pub fn bytes(range: std::ops::Range<usize>) -> Self {
        Self::Bytes {
            from: range.start as u64,
            to: range.end as u64,
        }
    }
}

/// Human-readable query JSON retains the relation tree. Non-human serializers
/// carry the typed Postcard relation tree.
pub mod relation_query_wire {
    use super::{
        relation_query_from_wire, relation_query_to_wire, RelationQuery, WireRelationQuery,
    };
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    #[doc(hidden)]
    pub(crate) fn serialize<S>(value: &Option<RelationQuery>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        if serializer.is_human_readable() {
            return value.serialize(serializer);
        }
        value
            .as_ref()
            .map(relation_query_to_wire)
            .transpose()
            .map_err(serde::ser::Error::custom)?
            .serialize(serializer)
    }

    #[doc(hidden)]
    pub(crate) fn deserialize<'de, D>(deserializer: D) -> Result<Option<RelationQuery>, D::Error>
    where
        D: Deserializer<'de>,
    {
        if deserializer.is_human_readable() {
            return Option::<RelationQuery>::deserialize(deserializer);
        }
        Option::<WireRelationQuery>::deserialize(deserializer)?
            .map(|wire| relation_query_from_wire(wire).map_err(serde::de::Error::custom))
            .transpose()
    }

    #[doc(hidden)]
    pub fn serialize_required<S>(value: &RelationQuery, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        if serializer.is_human_readable() {
            value.serialize(serializer)
        } else {
            relation_query_to_wire(value)
                .map_err(serde::ser::Error::custom)?
                .serialize(serializer)
        }
    }
    #[doc(hidden)]
    pub fn deserialize_required<'de, D>(deserializer: D) -> Result<RelationQuery, D::Error>
    where
        D: Deserializer<'de>,
    {
        if deserializer.is_human_readable() {
            RelationQuery::deserialize(deserializer)
        } else {
            relation_query_from_wire(WireRelationQuery::deserialize(deserializer)?)
                .map_err(serde::de::Error::custom)
        }
    }
}

/// Output-changing relational join syntax.
///
/// Sources are ordered: the query root is position zero and every `sources`
/// entry contributes one later position to the output occurrence identity.
#[derive(Clone, Debug, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct FlatJoin {
    /// Optional public name for the root source.
    pub root_alias: Option<String>,
    /// Joined sources in declared order.
    pub sources: Vec<FlatJoinSource>,
}

/// One source introduced by a [`FlatJoin`].
#[derive(Clone, Debug, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct FlatJoinSource {
    /// Source table.
    pub table: String,
    /// Effective source name used by qualified fields.
    pub alias: Option<String>,
    /// Equality from the accumulated left tuple to this source.
    pub on: FlatJoinOn,
}

/// Qualified equality predicate for one flat-join source.
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub struct FlatJoinOn {
    /// Qualified field in the accumulated left tuple.
    pub left: String,
    /// Qualified field in the right source.
    pub right: String,
}

/// Output-changing relation query used by alpha-compatible `hopTo`/`gather`.
///
/// This is facade syntax only. The compiler boundary must normalize relation
/// queries into the same row-set shape as ordinary queries before execution;
/// relation queries must not grow a separate validated/cache/runtime identity.
#[allow(missing_docs)]
#[derive(Clone, Debug, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct RelationQuery {
    pub rel: RelationExpr,
}

#[allow(missing_docs)]
#[derive(Clone, Debug, PartialEq, serde::Deserialize, serde::Serialize)]
pub enum RelationExpr {
    TableScan {
        table: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        alias: Option<String>,
    },
    Filter {
        input: Box<RelationExpr>,
        predicate: RelationPredicate,
    },
    Union {
        inputs: Vec<RelationUnionArm>,
    },
    Join {
        left: Box<RelationExpr>,
        right: Box<RelationExpr>,
        on: Vec<RelationJoinCondition>,
        join_kind: RelationJoinKind,
    },
    Project {
        input: Box<RelationExpr>,
        columns: Vec<RelationProjectColumn>,
    },
    Gather {
        seed: Box<RelationExpr>,
        step: Box<RelationExpr>,
        frontier_key: RelationKeyRef,
        #[serde(default = "RecursionBound::default_max_depth")]
        bound: RecursionBound,
        dedupe_key: Vec<RelationKeyRef>,
    },
    Distinct {
        input: Box<RelationExpr>,
        key: Vec<RelationKeyRef>,
    },
    OrderBy {
        input: Box<RelationExpr>,
        terms: Vec<RelationOrderBy>,
    },
    Offset {
        input: Box<RelationExpr>,
        offset: usize,
    },
    Limit {
        input: Box<RelationExpr>,
        limit: usize,
    },
}

#[allow(missing_docs)]
#[derive(Clone, Debug, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct RelationUnionArm {
    pub label: String,
    pub input: RelationExpr,
}

#[allow(missing_docs)]
#[derive(Clone, Debug, PartialEq, serde::Deserialize, serde::Serialize)]
pub enum RelationPredicate {
    Cmp {
        left: RelationColumnRef,
        op: RelationCmpOp,
        right: RelationValueRef,
    },
    IsNull {
        column: RelationColumnRef,
    },
    IsNotNull {
        column: RelationColumnRef,
    },
    In {
        left: RelationColumnRef,
        values: Vec<RelationValueRef>,
    },
    Contains {
        left: RelationColumnRef,
        right: RelationValueRef,
    },
    /// The slot of a removed variant (see [`RemovedVariant`]).
    #[doc(hidden)]
    Removed(RemovedVariant),
    And(Vec<RelationPredicate>),
    Or(Vec<RelationPredicate>),
    Not(Box<RelationPredicate>),
    True,
    False,
    /// The text `left` begins with the text `right`, compared bytewise
    /// (UTF-8, case-sensitive). NULL on either side never matches. Appended
    /// after `False` so every earlier variant keeps its Postcard tag; sent
    /// upstream only over a link that negotiated
    /// `FEATURE_TEXT_AFFIX_PREDICATES`.
    StartsWith {
        left: RelationColumnRef,
        right: RelationValueRef,
    },
    /// The text `left` ends with the text `right`; as [`Self::StartsWith`].
    EndsWith {
        left: RelationColumnRef,
        right: RelationValueRef,
    },
}

impl RelationPredicate {
    /// Whether this predicate, or any predicate nested in it, is a
    /// `StartsWith`/`EndsWith`, which only peers that negotiated
    /// `FEATURE_TEXT_AFFIX_PREDICATES` can decode.
    pub(crate) fn uses_text_affix(&self) -> bool {
        match self {
            Self::StartsWith { .. } | Self::EndsWith { .. } => true,
            Self::And(parts) | Self::Or(parts) => parts.iter().any(Self::uses_text_affix),
            Self::Not(part) => part.uses_text_affix(),
            Self::Cmp { .. }
            | Self::IsNull { .. }
            | Self::IsNotNull { .. }
            | Self::In { .. }
            | Self::Contains { .. }
            | Self::True
            | Self::False => false,
            Self::Removed(removed) => match *removed {},
        }
    }
}

#[allow(missing_docs)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub enum RelationCmpOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

/// A relation-query column reference.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Deserialize, serde::Serialize)]
pub struct RelationColumnRef {
    /// Optional relation scope or table alias.
    #[serde(default)]
    pub scope: Option<String>,
    /// Referenced column name.
    pub column: String,
}

impl RelationColumnRef {
    /// A column of the active relation scope.
    pub fn unscoped(column: impl Into<String>) -> Self {
        Self {
            scope: None,
            column: column.into(),
        }
    }
}

impl From<String> for RelationColumnRef {
    fn from(column: String) -> Self {
        Self::unscoped(column)
    }
}

impl From<&str> for RelationColumnRef {
    fn from(column: &str) -> Self {
        Self::unscoped(column)
    }
}

#[allow(missing_docs)]
#[derive(Clone, Debug, PartialEq, serde::Deserialize, serde::Serialize)]
pub enum RelationValueRef {
    /// A literal in its JSON form: a bare JSON value from query builders, or
    /// the typed `{"type", "value"}` envelope of a public
    /// [`crate::model::public_schema::Value`].
    Literal(serde_json::Value),
    Param(String),
    SessionRef(Vec<String>),
    OuterColumn(RelationColumnRef),
    FrontierColumn(RelationColumnRef),
    RowId(RelationRowIdRef),
}

impl RelationValueRef {
    /// A typed public value literal.
    pub fn literal(value: crate::model::public_schema::Value) -> Self {
        Self::Literal(
            serde_json::to_value(value).expect("public values serialize to JSON"),
        )
    }
}
#[allow(missing_docs)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Deserialize, serde::Serialize)]
pub enum RelationRowIdRef {
    Current,
    Outer,
    Frontier,
}

#[allow(missing_docs)]
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub enum RelationJoinKind {
    Inner,
    Left,
}

#[allow(missing_docs)]
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub struct RelationJoinCondition {
    pub left: RelationColumnRef,
    pub right: RelationColumnRef,
}

#[allow(missing_docs)]
#[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Deserialize, serde::Serialize)]
pub enum RelationKeyRef {
    Column(RelationColumnRef),
    RowId(RelationRowIdRef),
}

#[allow(missing_docs)]
#[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Deserialize, serde::Serialize)]
pub enum RelationProjectExpr {
    Column(RelationColumnRef),
    RowId(RelationRowIdRef),
}

#[allow(missing_docs)]
#[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Deserialize, serde::Serialize)]
pub struct RelationProjectColumn {
    pub alias: String,
    pub expr: RelationProjectExpr,
}

#[allow(missing_docs)]
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub struct RelationOrderBy {
    pub column: RelationColumnRef,
    pub direction: OrderDirection,
}
