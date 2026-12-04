/// Validated query shape with inferred parameter types.
#[derive(Clone, Debug, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct ValidatedQuery {
    query: Query,
    schema_version: SchemaVersionId,
    params: BTreeMap<String, ColumnType>,
    canonical: Vec<u8>,
    shape_id: ShapeId,
}

impl ValidatedQuery {
    /// Shape id derived from canonical AST bytes.
    pub fn shape_id(&self) -> ShapeId {
        self.shape_id
    }

    /// Canonical AST bytes.
    pub fn canonical_bytes(&self) -> &[u8] {
        &self.canonical
    }

    /// Schema version this query was authored and validated against.
    pub fn schema_version(&self) -> SchemaVersionId {
        self.schema_version
    }

    /// Inferred parameter types by name.
    pub fn params(&self) -> &BTreeMap<String, ColumnType> {
        &self.params
    }

    /// Original AST normalized into canonical order.
    pub fn query(&self) -> &Query {
        &self.query
    }

    /// Validate a binding against this shape.
    pub fn bind(&self, values: BTreeMap<String, Value>) -> Result<Binding, QueryError> {
        validate_binding_values(&self.params, values)
    }
}

fn validate_binding_values(
    params: &BTreeMap<String, ColumnType>,
    values: BTreeMap<String, Value>,
) -> Result<Binding, QueryError> {
    for required in params.keys() {
        if !values.contains_key(required) {
            return Err(QueryError::MissingParam(required.clone()));
        }
    }
    for (name, value) in &values {
        let Some(expected) = params.get(name) else {
            return Err(QueryError::UnknownParam(name.clone()));
        };
        if !value_matches_type(value, expected) {
            return Err(QueryError::ParamTypeMismatch {
                param: name.clone(),
                expected: expected.clone(),
            });
        }
    }
    let canonical = canonical_binding_bytes(&values)?;
    Ok(Binding { values, canonical })
}

/// Validated binding values for a query shape.
#[derive(Clone, Debug, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct Binding {
    values: BTreeMap<String, Value>,
    canonical: Vec<u8>,
}

impl Binding {
    /// Binding id derived from canonical binding bytes.
    pub fn binding_id(&self) -> BindingId {
        BindingId(uuid::Uuid::new_v5(&QUERY_NAMESPACE, &self.canonical))
    }

    /// Canonical binding bytes.
    pub fn canonical_bytes(&self) -> &[u8] {
        &self.canonical
    }

    /// Bound values by parameter name.
    pub fn values(&self) -> &BTreeMap<String, Value> {
        &self.values
    }
}

/// Canonical `jazz-binding-v0` bytes for binding values: the exact preimage of
/// their [`BindingId`].
#[doc(hidden)]
pub fn canonical_binding_bytes_for_values(
    values: &BTreeMap<String, Value>,
) -> Result<Vec<u8>, QueryError> {
    canonical_binding_bytes(values)
}

/// Decode canonical `jazz-binding-v0` bytes back into binding values.
///
/// Supports scalar, tuple, array and nullable values (tags 1-15). Record
/// values (tag 16) are not decodable: their preimage carries a column-type
/// descriptor this decoder does not rebuild. The result is only returned when
/// re-encoding reproduces the input exactly, so a successful decode is
/// canonical and yields the same [`BindingId`].
#[doc(hidden)]
pub fn binding_values_from_canonical_bytes(
    bytes: &[u8],
) -> Result<BTreeMap<String, Value>, QueryError> {
    fn invalid() -> QueryError {
        QueryError::OperandTypeMismatch
    }
    struct Reader<'a>(&'a [u8]);
    impl<'a> Reader<'a> {
        fn take(&mut self, len: usize) -> Result<&'a [u8], QueryError> {
            if self.0.len() < len {
                return Err(invalid());
            }
            let (head, tail) = self.0.split_at(len);
            self.0 = tail;
            Ok(head)
        }
        fn byte(&mut self) -> Result<u8, QueryError> {
            Ok(self.take(1)?[0])
        }
        fn array<const N: usize>(&mut self) -> Result<[u8; N], QueryError> {
            self.take(N)?.try_into().map_err(|_| invalid())
        }
        fn len(&mut self) -> Result<usize, QueryError> {
            let len = u64::from_be_bytes(self.array()?);
            let len = usize::try_from(len).map_err(|_| invalid())?;
            // Every encoded element occupies at least one byte, so a length
            // beyond the remaining input is malformed rather than allocatable.
            if len > self.0.len() {
                return Err(invalid());
            }
            Ok(len)
        }
        fn bytes(&mut self) -> Result<Vec<u8>, QueryError> {
            let len = self.len()?;
            Ok(self.take(len)?.to_vec())
        }
        fn string(&mut self) -> Result<String, QueryError> {
            String::from_utf8(self.bytes()?).map_err(|_| invalid())
        }
        fn value(&mut self, depth: usize) -> Result<Value, QueryError> {
            if depth > 64 {
                return Err(invalid());
            }
            Ok(match self.byte()? {
                1 => Value::U8(self.byte()?),
                2 => Value::U16(u16::from_be_bytes(self.array()?)),
                3 => Value::U32(u32::from_be_bytes(self.array()?)),
                4 => Value::U64(u64::from_be_bytes(self.array()?)),
                5 => Value::F64(f64::from_bits(u64::from_be_bytes(self.array()?))),
                6 => match self.byte()? {
                    0 => Value::Bool(false),
                    1 => Value::Bool(true),
                    _ => return Err(invalid()),
                },
                7 => Value::String(self.string()?),
                8 => Value::Bytes(self.bytes()?),
                9 => Value::Uuid(uuid::Uuid::from_bytes(self.array()?)),
                10 => Value::EnumTag(self.byte()?),
                11 => {
                    let len = self.len()?;
                    Value::Tuple(
                        (0..len)
                            .map(|_| self.value(depth + 1))
                            .collect::<Result<_, _>>()?,
                    )
                }
                12 => {
                    let len = self.len()?;
                    Value::Array(
                        (0..len)
                            .map(|_| self.value(depth + 1))
                            .collect::<Result<_, _>>()?,
                    )
                }
                13 => match self.byte()? {
                    0 => Value::Nullable(None),
                    1 => Value::Nullable(Some(Box::new(self.value(depth + 1)?))),
                    _ => return Err(invalid()),
                },
                14 => Value::I64(i64::from_be_bytes(self.array()?)),
                15 => Value::I32(i32::from_be_bytes(self.array()?)),
                _ => return Err(invalid()),
            })
        }
    }

    let mut reader = Reader(bytes);
    if reader.take(b"jazz-binding-v0".len())? != b"jazz-binding-v0" {
        return Err(invalid());
    }
    let count = reader.len()?;
    let mut values = BTreeMap::new();
    for _ in 0..count {
        let name = reader.string()?;
        let value = reader.value(0)?;
        if values.insert(name, value).is_some() {
            return Err(invalid());
        }
    }
    if !reader.0.is_empty() || canonical_binding_bytes(&values)? != bytes {
        return Err(invalid());
    }
    Ok(values)
}

#[doc(hidden)]
pub fn binding_id_for_values(values: &BTreeMap<String, Value>) -> Result<BindingId, QueryError> {
    Ok(BindingId(uuid::Uuid::new_v5(
        &QUERY_NAMESPACE,
        &canonical_binding_bytes(values)?,
    )))
}

/// Query validation error.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum QueryError {
    /// A search is valid only as a top-level filter (SPEC 20.4).
    #[error("an index search is valid only as a top-level filter of a query, not {0}")]
    SearchMisplaced(String),
    /// A query searches at most one index.
    #[error("a query can search only one index")]
    SearchMoreThanOnce,
    /// The search names an index the table does not declare.
    #[error("table {table} has no specialised index `{index}`")]
    UnknownIndex {
        /// Table name.
        table: String,
        /// Index name.
        index: String,
    },
    /// The op searches another kind of index.
    #[error("index {table}.{index} is a {kind} index; `{op}` searches a {op_kind} index")]
    SearchOpMismatch {
        /// Table name.
        table: String,
        /// Index name.
        index: String,
        /// The index's kind.
        kind: String,
        /// The op.
        op: String,
        /// The kind the op searches.
        op_kind: String,
    },
    /// The op's arguments are out of range.
    #[error("search on {table}.{index}: {detail}")]
    InvalidSearch {
        /// Table name.
        table: String,
        /// Index name.
        index: String,
        /// What is wrong.
        detail: String,
    },
    /// `$score` orders a search's rows only.
    #[error("ordering by $score needs an index search")]
    ScoreWithoutSearch,
    /// Aggregate aliases cannot occupy compiler-owned output names.
    #[error("aggregate alias {0} uses a reserved compiler namespace")]
    ReservedAggregateAlias(String),
    /// Group output names and aggregate aliases must be unique.
    #[error("aggregate output name {0} is used more than once")]
    AggregateOutputNameCollision(String),
    /// Flat tuple output currently has a deliberately narrow executable envelope.
    #[error("flat join cannot be combined with {feature}")]
    UnsupportedFlatJoinCombination {
        /// Unsupported feature present on the same query.
        feature: String,
    },
    /// Referenced table does not exist.
    #[error("unknown table {0}")]
    UnknownTable(String),
    /// Referenced column does not exist.
    #[error("unknown column {table}.{column}")]
    UnknownColumn {
        /// Table name.
        table: String,
        /// Column name.
        column: String,
    },
    /// Operand types do not match.
    #[error("operand type mismatch")]
    OperandTypeMismatch,
    /// A `contains` needle has a different type than its text/array haystack requires.
    #[error("contains needle has type {actual:?}; expected {expected:?}")]
    ContainsNeedleTypeMismatch {
        /// Required needle type from the text or array haystack.
        expected: Box<ColumnType>,
        /// Inferred type of the supplied needle.
        actual: Box<ColumnType>,
    },
    /// An `in` candidate does not match its column's whole-value type.
    #[error(
        "in candidate for column {column} has type {candidate_type:?}, but the column has type {column_type:?}"
    )]
    InCandidateTypeMismatch {
        /// Column on the left side of the `in` predicate.
        column: String,
        /// Declared type of that column.
        column_type: Box<ColumnType>,
        /// Type of the mismatched candidate.
        candidate_type: Box<ColumnType>,
    },
    /// Claim and column operand types do not match.
    #[error(
        "session.{claim_path} has type {claim_type}, but column {column} has type {column_type}{hint}"
    )]
    ClaimTypeMismatch {
        /// Claim path.
        claim_path: String,
        /// Column name.
        column: String,
        /// Claim type.
        claim_type: String,
        /// Column type.
        column_type: String,
        /// What to compare instead, when there is a likely fix.
        hint: String,
    },
    /// Relation facade syntax is not yet covered by unified lowering.
    #[error("unsupported relation query: {0}")]
    UnsupportedRelationQuery(String),
    /// Parameter was inferred with incompatible types.
    #[error("parameter {param} inferred with incompatible type")]
    ParamTypeConflict {
        /// Parameter name.
        param: String,
    },
    /// Binding omitted a required parameter.
    #[error("missing parameter {0}")]
    MissingParam(String),
    /// Binding supplied an unknown parameter.
    #[error("unknown parameter {0}")]
    UnknownParam(String),
    /// Binding value had the wrong type.
    #[error("parameter {param} has wrong type")]
    ParamTypeMismatch {
        /// Parameter name.
        param: String,
        /// Expected type.
        expected: ColumnType,
    },
    /// Join column is not a reference to the table the join needs.
    #[error("{}", join_not_ref_message(.join_table, .column, .target_table.as_deref(), .references.as_deref()))]
    JoinNotRefCompatible {
        /// Junction table.
        join_table: String,
        /// Column name.
        column: String,
        /// The table the join needs the column to reference, when it names one.
        target_table: Option<String>,
        /// The table the column does reference, when it declares one.
        references: Option<String>,
    },
    /// A join is malformed in a way the schema language can't produce.
    #[error("malformed join on {join_table}: {detail}")]
    MalformedJoin {
        /// Junction table.
        join_table: String,
        /// What is wrong with it.
        detail: String,
    },
    /// Include path did not resolve through reference metadata.
    #[error("bad include path {path}")]
    BadIncludePath {
        /// Include path.
        path: String,
    },
    /// Permission-introspection columns are not executable yet.
    #[error(
        "unsupported query magic column {column}: permission introspection columns are not executable yet"
    )]
    UnsupportedMagicColumn {
        /// Column name.
        column: String,
    },
    /// Portable author identities deliberately have no public ordering.
    #[error("ordering by author provenance column {column} is unsupported")]
    UnsupportedAuthorOrdering {
        /// Author provenance column named as an ordering key.
        column: String,
    },
}

fn validate_query(query: &Query, schema: &RuntimeSchema) -> Result<ValidatedQuery, QueryError> {
    let schema_version = schema.version_id();
    validate_query_with_schema_version(query, schema, schema_version)
}

fn validate_query_with_schema_version(
    query: &Query,
    schema: &RuntimeSchema,
    schema_version: SchemaVersionId,
) -> Result<ValidatedQuery, QueryError> {
    validate_query_with_schema_version_as(
        query,
        schema,
        schema_version,
        RelationProjectionRole::Result,
    )
}

/// Validate one arm of a retained relation UNION. An arm always keeps its
/// explicit projection: the UNION terminal selects each member's arm-local
/// projection, so an identity arm must not fall back to the ordinary shape.
pub fn validate_union_arm_with_schema_version(
    query: &Query,
    schema: &RuntimeSchema,
    schema_version: SchemaVersionId,
) -> Result<ValidatedQuery, QueryError> {
    validate_query_with_schema_version_as(
        query,
        schema,
        schema_version,
        RelationProjectionRole::UnionArm,
    )
}

/// Where a single relation's output projection is being validated.
#[derive(Clone, Copy, PartialEq, Eq)]
enum RelationProjectionRole {
    /// The query's own result shape.
    Result,
    /// An arm of a retained relation UNION.
    UnionArm,
}

fn validate_query_with_schema_version_as(
    query: &Query,
    schema: &RuntimeSchema,
    schema_version: SchemaVersionId,
    role: RelationProjectionRole,
) -> Result<ValidatedQuery, QueryError> {
    let (normalized, params, canonical) = validate_query_canonical_parts_as(query, schema, role)?;
    let mut shape_identity = canonical.clone();
    shape_identity.extend_from_slice(schema_version.as_bytes());
    let shape_id = ShapeId(uuid::Uuid::new_v5(&QUERY_NAMESPACE, &shape_identity));
    Ok(ValidatedQuery {
        query: normalized,
        schema_version,
        params,
        canonical,
        shape_id,
    })
}

type ValidatedQueryCanonicalParts = (Query, BTreeMap<String, ColumnType>, Vec<u8>);

impl Query {
    /// Whether any flat-join source reads retained history.
    #[doc(hidden)]
    pub fn uses_history(&self) -> bool {
        std::iter::once(&self.table)
            .chain(
                self.flat_join
                    .iter()
                    .flat_map(|join| join.sources.iter().map(|source| &source.table)),
            )
            .any(|table| crate::schema::history::is_history_table(&table))
    }

    /// A conjunctive finite row constraint bounds a primary-key source.
    #[doc(hidden)]
    pub fn primary_key_operands(&self) -> Option<Vec<&Operand>> {
        fn bounded_id(predicate: &Predicate) -> Option<Vec<&Operand>> {
            let supplied =
                |value: &Operand| matches!(value, Operand::Literal(_) | Operand::Param(_));
            match predicate {
                Predicate::All(predicates) => predicates.iter().find_map(bounded_id),
                // Validation canonicalizes an empty IN list to false.
                Predicate::Any(predicates) if predicates.is_empty() => Some(Vec::new()),
                Predicate::Eq(Operand::Column(column), value)
                | Predicate::Eq(value, Operand::Column(column)) => {
                    (column == "id" && supplied(value)).then(|| vec![value])
                }
                Predicate::In(Operand::Column(column), values) => {
                    (column == "id" && values.iter().all(supplied)).then(|| values.iter().collect())
                }
                _ => None,
            }
        }
        self.filters.iter().find_map(bounded_id)
    }
}

fn supplied_transaction_id(predicate: &Predicate) -> bool {
    match predicate {
        Predicate::All(predicates) | Predicate::Any(predicates) => {
            predicates.iter().any(supplied_transaction_id)
        }
        Predicate::Not(predicate) => supplied_transaction_id(predicate),
        predicate => {
            predicate.any_operand(&mut |operand| {
                matches!(operand,
                Operand::Column(column) if column.rsplit('.').next() == Some("$transactionId"))
            }) && predicate.any_operand(&mut |operand| {
                matches!(operand, Operand::Literal(_) | Operand::Param(_))
            })
        }
    }
}

fn validate_history_query(
    query: &Query,
    schema: &RuntimeSchema,
    role: RelationProjectionRole,
) -> Result<ValidatedQueryCanonicalParts, QueryError> {
    let source_name = crate::schema::history::history_source_table(&query.table)
        .ok_or_else(|| QueryError::UnknownTable(query.table.clone()))?;
    let source = schema_table(schema, source_name)
        .map_err(|_| QueryError::UnknownTable(query.table.clone()))?;
    let history = crate::schema::history::HistoryRelationSchema::new(source);
    let unsupported = |pattern: &str| {
        QueryError::UnsupportedRelationQuery(format!(
            "Reading {pattern} is not supported in history queries yet"
        ))
    };
    if !query.joins.is_empty()
        || !query.includes.is_empty()
        || !query.array_subqueries.is_empty()
        || !query.reachable.is_empty()
        || !query.inherits.is_empty()
        || !query.policy_branches.is_empty()
        || query.relation.is_some()
    {
        return Err(unsupported("joins or relationships"));
    }
    if let Some(aggregate) = &query.aggregate
        && aggregate
            .group_by
            .iter()
            .chain(
                aggregate
                    .aggregates
                    .iter()
                    .filter_map(|output| output.column.as_ref()),
            )
            .any(|column| column.starts_with('$'))
    {
        return Err(unsupported("aggregates over history metadata"));
    }
    if query.flat_join.is_none() && query.primary_key_operands().is_none() {
        return Err(unsupported(
            "history without an id equality or IN constraint",
        ));
    }
    if query.filters.iter().any(supplied_transaction_id) {
        return Err(unsupported("user-provided $transactionId predicates"));
    }
    if query
        .order_by
        .iter()
        .any(|order| order.column == "$transactionId")
    {
        return Err(unsupported("ordering by $transactionId"));
    }
    // This is a query-local descriptor, never a writable catalogue table.
    let table = history.table_schema();
    let mut schema = schema.clone();
    schema.tables.push(table);
    validate_query_canonical_parts_as(query, &schema, role)
}

fn validate_query_canonical_parts(
    query: &Query,
    schema: &RuntimeSchema,
) -> Result<ValidatedQueryCanonicalParts, QueryError> {
    validate_query_canonical_parts_as(query, schema, RelationProjectionRole::Result)
}

// Preparation and checking share the schema-aware traversal. Only preparation
// owns inference; nullable-sensitive checks see the final immutable domain.
enum ParameterPhase<'a> {
    Prepare(&'a mut ParameterDomain),
    Check(&'a BTreeMap<String, ColumnType>),
}

#[derive(Clone, Copy)]
struct ParameterFact {
    descriptor: usize,
    required: bool,
}

#[derive(Clone, Copy)]
enum ParameterTerm {
    Param(usize),
    Known(ParameterFact),
    Dynamic,
}

enum ParameterDescriptor {
    Fixed(ColumnType),
    // Keep the member live: copying a provisional nullable member would make
    // aliases of this constructor stale when that member becomes required.
    Array(ParameterTerm),
}

#[derive(Clone, Copy)]
enum ParameterRelationship {
    Compare,
    In,
    Contains,
}

struct ParameterRequirement {
    fact: Option<ParameterFact>,
    dependents: Vec<usize>,
    constructed_dependents: Vec<usize>,
    notified: usize,
    needle_seen: usize,
    haystack_seen: usize,
    fallback_deferred: usize,
}

struct ParameterDependency {
    relationship: ParameterRelationship,
    left: ParameterTerm,
    right: ParameterTerm,
    literal: bool,
    member: Option<ParameterTerm>,
    constructor_queued: bool,
}

#[derive(Default)]
struct ParameterDomain {
    names: BTreeMap<String, usize>,
    requirements: Vec<ParameterRequirement>,
    descriptors: Vec<ParameterDescriptor>,
    dependencies: Vec<ParameterDependency>,
    pending: std::collections::VecDeque<usize>,
    queued: Vec<bool>,
    affected: Vec<usize>,
    notification: usize,
    literal_dependencies: Vec<usize>,
    contains_dependencies: Vec<usize>,
    constructors: std::collections::VecDeque<usize>,
    needle_search: Vec<usize>,
    haystack_search: Vec<usize>,
    needle_generation: usize,
    haystack_generation: usize,
}

impl ParameterDomain {
    fn parameter(&mut self, name: &str) -> ParameterTerm {
        if let Some(index) = self.names.get(name) {
            return ParameterTerm::Param(*index);
        }
        let index = self.requirements.len();
        self.names.insert(name.to_owned(), index);
        self.requirements.push(ParameterRequirement {
            fact: None,
            dependents: Vec::new(),
            constructed_dependents: Vec::new(),
            notified: 0,
            needle_seen: 0,
            haystack_seen: 0,
            fallback_deferred: 0,
        });
        ParameterTerm::Param(index)
    }

    fn known(&mut self, ty: ColumnType) -> ParameterTerm {
        let (base, required) = match ty {
            ColumnType::Nullable(inner) => (*inner, false),
            other => (other, true),
        };
        let descriptor = self.descriptors.len();
        self.descriptors.push(ParameterDescriptor::Fixed(base));
        ParameterTerm::Known(ParameterFact {
            descriptor,
            required,
        })
    }

    fn term(
        &mut self,
        table: &TableSchema,
        operand: &Operand,
    ) -> Result<ParameterTerm, QueryError> {
        Ok(match operand {
            Operand::Param(name) => self.parameter(name),
            Operand::Column(column) => self.known(planner_column_type(table, column)?.clone()),
            Operand::Literal(value) => self.known(value_type(value)?),
            Operand::Claim(name) => match claim_type(name)? {
                Some(ty) => self.known(ty),
                None => ParameterTerm::Dynamic,
            },
            Operand::TableIdentity(_) => self.known(ColumnType::Uuid),
        })
    }

    fn relationship(
        &mut self,
        table: &TableSchema,
        left: &Operand,
        right: &Operand,
        relationship: ParameterRelationship,
    ) -> Result<(), QueryError> {
        // Empty vectors/maps allocate nothing on the ordinary no-param path.
        if !matches!(left, Operand::Param(_)) && !matches!(right, Operand::Param(_)) {
            return Ok(());
        }
        let left_term = self.term(table, left)?;
        let right_term = self.term(table, right)?;
        let index = self.dependencies.len();
        for term in [left_term, right_term] {
            if let ParameterTerm::Param(param) = term {
                self.requirements[param].dependents.push(index);
            }
        }
        let literal = matches!(left, Operand::Literal(_)) || matches!(right, Operand::Literal(_));
        if literal {
            self.literal_dependencies.push(index);
        }
        if matches!(relationship, ParameterRelationship::Contains) {
            self.contains_dependencies.push(index);
        }
        self.dependencies.push(ParameterDependency {
            relationship,
            left: left_term,
            right: right_term,
            literal,
            member: None,
            constructor_queued: false,
        });
        self.queued.push(false);
        Ok(())
    }

    fn fact(&self, term: ParameterTerm) -> Option<ParameterFact> {
        match term {
            ParameterTerm::Param(index) => self.requirements[index].fact,
            ParameterTerm::Known(fact) => Some(fact),
            ParameterTerm::Dynamic => None,
        }
    }

    fn matches_type(&self, fact: ParameterFact, ty: &ColumnType) -> bool {
        let (base, required) = match ty {
            ColumnType::Nullable(inner) => (inner.as_ref(), false),
            other => (other, true),
        };
        fact.required == required && self.descriptor_matches_type(fact.descriptor, base)
    }

    fn descriptor_matches_type(&self, descriptor: usize, ty: &ColumnType) -> bool {
        match (&self.descriptors[descriptor], ty) {
            (ParameterDescriptor::Fixed(actual), expected) => actual == expected,
            (ParameterDescriptor::Array(member), ColumnType::Array(expected)) => self
                .fact(*member)
                .is_some_and(|fact| self.matches_type(fact, expected)),
            _ => false,
        }
    }

    fn same_descriptor(&self, left: usize, right: usize) -> bool {
        if left == right {
            return true;
        }
        match (&self.descriptors[left], &self.descriptors[right]) {
            (ParameterDescriptor::Fixed(left), _) => self.descriptor_matches_type(right, left),
            (_, ParameterDescriptor::Fixed(right)) => self.descriptor_matches_type(left, right),
            (ParameterDescriptor::Array(left), ParameterDescriptor::Array(right)) => {
                match (self.fact(*left), self.fact(*right)) {
                    (Some(left), Some(right)) => {
                        left.required == right.required
                            && self.same_descriptor(left.descriptor, right.descriptor)
                    }
                    _ => false,
                }
            }
        }
    }

    fn depends_on(&self, descriptor: usize, param: usize) -> bool {
        match self.descriptors[descriptor] {
            ParameterDescriptor::Fixed(_) => false,
            ParameterDescriptor::Array(ParameterTerm::Param(member)) => {
                member == param
                    || self.requirements[member]
                        .fact
                        .is_some_and(|fact| self.depends_on(fact.descriptor, param))
            }
            ParameterDescriptor::Array(ParameterTerm::Known(fact)) => {
                self.depends_on(fact.descriptor, param)
            }
            ParameterDescriptor::Array(ParameterTerm::Dynamic) => false,
        }
    }

    fn enqueue(&mut self, dependency: usize) {
        if !self.queued[dependency] {
            self.queued[dependency] = true;
            self.pending.push_back(dependency);
        }
    }

    fn register_constructor_consumer(&mut self, descriptor: usize, consumer: usize) {
        match self.descriptors[descriptor] {
            ParameterDescriptor::Array(ParameterTerm::Param(member)) => {
                self.requirements[member]
                    .constructed_dependents
                    .push(consumer);
            }
            ParameterDescriptor::Array(ParameterTerm::Known(fact)) => {
                self.register_constructor_consumer(fact.descriptor, consumer);
            }
            _ => {}
        }
    }

    fn require(&mut self, term: ParameterTerm, fact: ParameterFact) -> Result<(), QueryError> {
        let ParameterTerm::Param(index) = term else {
            return Ok(());
        };
        let changed = match self.requirements[index].fact {
            None => {
                if self.depends_on(fact.descriptor, index) {
                    return Err(QueryError::OperandTypeMismatch);
                }
                self.requirements[index].fact = Some(fact);
                self.register_constructor_consumer(fact.descriptor, index);
                true
            }
            Some(existing)
                if self.same_descriptor(existing.descriptor, fact.descriptor)
                    && fact.required
                    && !existing.required =>
            {
                self.requirements[index].fact = Some(ParameterFact {
                    required: true,
                    ..existing
                });
                true
            }
            // Heterogeneous comparability is not transitive. Keep independently
            // anchored descriptors distinct; the immutable checker decides
            // operator compatibility (including literal width normalisation).
            Some(_) => false,
        };
        if changed {
            // A constructor's member can change without its descriptor index
            // changing. Notify all consumers of that descriptor, transitively.
            self.notification += 1;
            self.affected.push(index);
            while let Some(param) = self.affected.pop() {
                if self.requirements[param].notified == self.notification {
                    continue;
                }
                self.requirements[param].notified = self.notification;
                for offset in 0..self.requirements[param].dependents.len() {
                    self.enqueue(self.requirements[param].dependents[offset]);
                }
                self.affected
                    .extend_from_slice(&self.requirements[param].constructed_dependents);
            }
        }
        Ok(())
    }

    fn unresolved_alias(&self, dependency: usize, param: usize) -> Option<usize> {
        let dependency = &self.dependencies[dependency];
        if dependency.literal || matches!(dependency.relationship, ParameterRelationship::Contains)
        {
            return None;
        }
        let (ParameterTerm::Param(left), ParameterTerm::Param(right)) =
            (dependency.left, dependency.right)
        else {
            return None;
        };
        let other = if left == param { right } else { left };
        self.requirements[other].fact.is_none().then_some(other)
    }

    fn ready_constructor(&self, dependency: usize) -> bool {
        let dependency = &self.dependencies[dependency];
        matches!(dependency.relationship, ParameterRelationship::Contains)
            && matches!(dependency.left, ParameterTerm::Param(_))
            && self.fact(dependency.left).is_none()
            && self.fact(dependency.right).is_some()
    }

    fn ready_forward_provider(&mut self, needle: usize) -> Option<usize> {
        // Mark this unknown alias component first: its own constructors cannot
        // supply a forward expectation to themselves. This is dependency
        // lookahead, not a union of broadly comparable descriptors.
        self.needle_generation += 1;
        self.haystack_generation += 1;
        self.needle_search.clear();
        self.haystack_search.clear();
        self.needle_search.push(needle);
        while let Some(param) = self.needle_search.pop() {
            if self.requirements[param].needle_seen == self.needle_generation {
                continue;
            }
            self.requirements[param].needle_seen = self.needle_generation;
            for offset in 0..self.requirements[param].dependents.len() {
                let index = self.requirements[param].dependents[offset];
                if let Some(other) = self.unresolved_alias(index, param) {
                    self.needle_search.push(other);
                }
                let dependency = &self.dependencies[index];
                if matches!(dependency.relationship, ParameterRelationship::Contains)
                    && matches!(dependency.right, ParameterTerm::Param(right) if right == param)
                    && let ParameterTerm::Param(haystack) = dependency.left
                    && self.requirements[haystack].fact.is_none()
                {
                    self.haystack_search.push(haystack);
                }
            }
        }
        // Follow forward providers transitively, including unknown aliases
        // between them. A deeper provider may make this haystack a String,
        // rather than the Array its own premature fallback would choose.
        while let Some(param) = self.haystack_search.pop() {
            if self.requirements[param].needle_seen == self.needle_generation
                || self.requirements[param].haystack_seen == self.haystack_generation
            {
                continue;
            }
            self.requirements[param].haystack_seen = self.haystack_generation;
            for offset in 0..self.requirements[param].dependents.len() {
                let index = self.requirements[param].dependents[offset];
                if let Some(other) = self.unresolved_alias(index, param) {
                    self.haystack_search.push(other);
                }
                let dependency = &self.dependencies[index];
                if matches!(dependency.left, ParameterTerm::Param(left) if left == param)
                    && self.ready_constructor(index)
                {
                    return Some(index);
                }
                if matches!(dependency.relationship, ParameterRelationship::Contains)
                    && matches!(dependency.right, ParameterTerm::Param(right) if right == param)
                    && let ParameterTerm::Param(haystack) = dependency.left
                    && self.requirements[haystack].fact.is_none()
                {
                    self.haystack_search.push(haystack);
                }
            }
        }
        None
    }

    fn enqueue_constructor(&mut self, index: usize) {
        if self.ready_constructor(index) && !self.dependencies[index].constructor_queued {
            self.dependencies[index].constructor_queued = true;
            self.constructors.push_back(index);
        }
    }

    fn drain_pending(&mut self, literals: bool, constructors: bool) -> Result<(), QueryError> {
        while let Some(index) = self.pending.pop_front() {
            self.queued[index] = false;
            self.settle_dependency(index, u8::from(literals))?;
            if constructors {
                self.enqueue_constructor(index);
            }
        }
        Ok(())
    }

    fn settle_dependency(&mut self, index: usize, fallbacks: u8) -> Result<(), QueryError> {
        let dependency = &self.dependencies[index];
        let (left, right, relationship, literal) = (
            dependency.left,
            dependency.right,
            dependency.relationship,
            dependency.literal,
        );
        if literal && fallbacks == 0 {
            return Ok(());
        }
        match relationship {
            ParameterRelationship::Compare | ParameterRelationship::In => {
                match (self.fact(left), self.fact(right)) {
                    (Some(fact), None) => self.require(right, fact)?,
                    (None, Some(fact)) => self.require(left, fact)?,
                    (Some(left_fact), Some(right_fact))
                        if !literal
                            && self
                                .same_descriptor(left_fact.descriptor, right_fact.descriptor) =>
                    {
                        self.require(left, right_fact)?;
                        self.require(right, left_fact)?;
                    }
                    _ => {}
                }
            }
            ParameterRelationship::Contains => {
                if let Some(haystack) = self.fact(left) {
                    let member = if let Some(member) = self.dependencies[index].member {
                        Some(member)
                    } else {
                        let member = match &self.descriptors[haystack.descriptor] {
                            ParameterDescriptor::Fixed(ColumnType::String) => {
                                Some(self.known(ColumnType::String))
                            }
                            ParameterDescriptor::Fixed(ColumnType::Array(member)) => {
                                let ty = member.as_ref().clone();
                                Some(self.known(ty))
                            }
                            ParameterDescriptor::Array(member) => Some(*member),
                            _ => None,
                        };
                        self.dependencies[index].member = member;
                        member
                    };
                    if let Some(member) = member {
                        // Only inferred constructors reconcile their needles'
                        // requiredness. A schema Array<Nullable<T>> is fixed and
                        // must still reject a separately required needle.
                        if matches!(
                            self.descriptors[haystack.descriptor],
                            ParameterDescriptor::Array(_)
                        ) && let (Some(member_fact), Some(right_fact)) =
                            (self.fact(member), self.fact(right))
                            && self.same_descriptor(member_fact.descriptor, right_fact.descriptor)
                        {
                            self.require(member, right_fact)?;
                        }
                        if let Some(fact) = self.fact(member) {
                            self.require(right, fact)?;
                        }
                    }
                } else if fallbacks == 2
                    && self.fact(right).is_some()
                    && matches!(left, ParameterTerm::Param(_))
                {
                    let ParameterTerm::Param(param) = left else {
                        unreachable!()
                    };
                    let epoch = self.notification + 1;
                    if self.requirements[param].fallback_deferred == epoch {
                        return Ok(());
                    }
                    if let Some(provider) = self.ready_forward_provider(param) {
                        self.requirements[param].fallback_deferred = epoch;
                        // Run the provider immediately instead of letting each
                        // blocked consumer rescan its adjacency. Its stale
                        // queued entry needs no linear removal and will be
                        // skipped once its haystack is known. The epoch guard
                        // lets other queued opportunities break provider cycles.
                        self.dependencies[provider].constructor_queued = true;
                        self.constructors.push_front(provider);
                        return Ok(());
                    }
                    let descriptor = self.descriptors.len();
                    self.descriptors.push(ParameterDescriptor::Array(right));
                    self.require(
                        left,
                        ParameterFact {
                            descriptor,
                            required: true,
                        },
                    )?;
                }
            }
        }
        Ok(())
    }

    fn materialize(&self, fact: ParameterFact) -> Result<ColumnType, QueryError> {
        let base = match &self.descriptors[fact.descriptor] {
            ParameterDescriptor::Fixed(ty) => ty.clone(),
            ParameterDescriptor::Array(member) => ColumnType::Array(Box::new(
                self.materialize(self.fact(*member).ok_or(QueryError::OperandTypeMismatch)?)?,
            )),
        };
        Ok(if fact.required { base } else { base.nullable() })
    }

    fn finish(mut self) -> Result<BTreeMap<String, ColumnType>, QueryError> {
        // Seed typed context once. Later phases awaken only deferred
        // opportunities; notifications enqueue their affected relationships.
        for index in 0..self.dependencies.len() {
            self.enqueue(index);
        }
        self.drain_pending(false, false)?;
        for offset in 0..self.literal_dependencies.len() {
            self.enqueue(self.literal_dependencies[offset]);
        }
        self.drain_pending(true, false)?;
        for offset in 0..self.contains_dependencies.len() {
            self.enqueue_constructor(self.contains_dependencies[offset]);
        }
        while let Some(index) = self.constructors.pop_front() {
            self.dependencies[index].constructor_queued = false;
            if self.ready_constructor(index) {
                self.settle_dependency(index, 2)?;
                // Exhaust newly available forward context before the next
                // backward choice, including aliases of constructed haystacks.
                self.drain_pending(true, true)?;
            }
        }
        let mut params = BTreeMap::new();
        for (name, index) in std::mem::take(&mut self.names) {
            let fact = self.requirements[index]
                .fact
                .ok_or(QueryError::OperandTypeMismatch)?;
            params.insert(name, self.materialize(fact)?);
        }
        Ok(params)
    }
}

fn validate_parameter_contexts(
    query: &mut Query,
    schema: &RuntimeSchema,
    root: &TableSchema,
    filter_schema: &TableSchema,
    phase: &mut ParameterPhase<'_>,
) -> Result<(), QueryError> {
    for join in &mut query.joins {
        validate_join(schema, root, &query.table, join, phase)?;
    }
    let mut searches = 0;
    for predicate in &mut query.filters {
        if let Predicate::Search(search) = predicate {
            searches += 1;
            if searches > 1 {
                return Err(QueryError::SearchMoreThanOnce);
            }
            if query.flat_join.is_some() {
                return Err(QueryError::SearchMisplaced("in a flat join".into()));
            }
            validate_search(root, search)?;
        } else {
            validate_predicate(filter_schema, predicate, phase)?;
        }
    }
    for reachable in &mut query.reachable {
        validate_reachable(schema, root, reachable, phase)?;
    }
    for branch in &mut query.policy_branches {
        validate_predicates(root, &mut branch.filters, phase)?;
        for join in &mut branch.joins {
            validate_join(schema, root, &query.table, join, phase)?;
        }
        for reachable in &mut branch.reachable {
            validate_reachable(schema, root, reachable, phase)?;
        }
    }
    validate_array_subqueries(schema, root, &mut query.array_subqueries, phase)
}

fn prepare_parameter_domain(
    query: &mut Query,
    schema: &RuntimeSchema,
    root: &TableSchema,
    filter_schema: &TableSchema,
    initial: BTreeMap<String, ColumnType>,
) -> Result<BTreeMap<String, ColumnType>, QueryError> {
    let mut domain = ParameterDomain::default();
    for (name, ty) in &initial {
        let parameter = domain.parameter(name);
        let ParameterTerm::Known(fact) = domain.known(ty.clone()) else {
            unreachable!()
        };
        domain.require(parameter, fact)?;
    }
    validate_parameter_contexts(
        query,
        schema,
        root,
        filter_schema,
        &mut ParameterPhase::Prepare(&mut domain),
    )?;
    let params = domain.finish()?;
    // UNION arms remain independent and their merged domain is exact. Outer
    // presentation must not silently narrow an arm's published carrier.
    for (name, ty) in initial {
        if params.get(&name) != Some(&ty) {
            return Err(QueryError::ParamTypeConflict { param: name });
        }
    }
    validate_parameter_contexts(
        query,
        schema,
        root,
        filter_schema,
        &mut ParameterPhase::Check(&params),
    )?;
    Ok(params)
}

fn validate_query_canonical_parts_as(
    query: &Query,
    schema: &RuntimeSchema,
    role: RelationProjectionRole,
) -> Result<ValidatedQueryCanonicalParts, QueryError> {
    if query.uses_history() && query.filters.iter().any(supplied_transaction_id) {
        return Err(QueryError::UnsupportedRelationQuery(
            "Reading user-provided $transactionId predicates is not supported in history queries yet".into()));
    }
    let history_names = std::iter::once(&query.table)
        .chain(
            query
                .flat_join
                .iter()
                .flat_map(|join| join.sources.iter().map(|source| &source.table)),
        )
        .filter(|name| {
            crate::schema::history::is_history_table(&name)
                && !schema.tables.iter().any(|table| &table.name == *name)
        })
        .cloned()
        .collect::<BTreeSet<_>>();
    if !history_names.is_empty() {
        let mut virtual_schema = schema.clone();
        for name in &history_names {
            let base = crate::schema::history::history_source_table(&name).unwrap();
            let source =
                schema_table(schema, base).map_err(|_| QueryError::UnknownTable(name.clone()))?;
            if name != &query.table {
                let history = crate::schema::history::HistoryRelationSchema::new(source);
                virtual_schema.tables.push(history.table_schema());
            }
        }
        if history_names.contains(&query.table) {
            return validate_history_query(query, &virtual_schema, role);
        }
        return validate_query_canonical_parts_as(query, &virtual_schema, role);
    }
    let root = schema_table(schema, &query.table)?;
    let mut resolved_query = query.clone();
    let mut params = BTreeMap::new();
    if let Some(relation) = &query.relation {
        if relation_union_parts(&relation.rel).is_none() {
            let mut resolved = relation_query_to_query(relation)?;
            if resolved.table != query.table {
                return Err(QueryError::UnsupportedRelationQuery(
                    "relation query output table does not match its Query envelope".to_owned(),
                ));
            }
            // A relation facade sent over the public wire carries no ordinary
            // clauses; an internal caller may already have materialized the
            // exact clauses generated from the relation. Reject only ordinary
            // clauses that are neither absent nor canonical.
            let matches_generated = query.filters == resolved.filters
                && query.joins == resolved.joins
                && query.flat_join == resolved.flat_join
                && query.policy_branches == resolved.policy_branches
                && query.reachable == resolved.reachable
                && query.inherits == resolved.inherits
                && query.includes == resolved.includes
                && query.order_by == resolved.order_by
                && query.aggregate == resolved.aggregate
                && query.limit == resolved.limit
                && query.offset == resolved.offset;
            let has_ordinary_clauses = !query.filters.is_empty()
                || !query.joins.is_empty()
                || query.flat_join.is_some()
                || !query.policy_branches.is_empty()
                || !query.reachable.is_empty()
                || !query.inherits.is_empty()
                || !query.includes.is_empty()
                || !query.order_by.is_empty()
                || query.aggregate.is_some()
                || query.limit.is_some()
                || query.offset != 0;
            if has_ordinary_clauses && !matches_generated {
                return Err(QueryError::UnsupportedRelationQuery(
                    "relation query cannot be combined with ordinary query clauses".to_owned(),
                ));
            }
            resolved.array_subqueries = query.array_subqueries.clone();
            resolved.relation = None;
            resolved.select = query.select.clone();
            let retain_relation = retain_relation_output_projection(query, relation, root, role)?;
            let (mut normalized, params, _) = validate_query_canonical_parts(&resolved, schema)?;
            if retain_relation {
                normalized.relation = Some(relation.clone());
            }
            let canonical = canonical_query_bytes_for_schema(&normalized, schema)?;
            return Ok((normalized, params, canonical));
        }
        validate_retained_relation_outer_query(query)?;
        reject_presentation_over_relation_projection(query)?;
        validate_retained_relation_union(relation, &query.table, schema, &mut params)?;
        let params = prepare_parameter_domain(&mut resolved_query, schema, root, root, params)?;
        if let Some(select) = &query.select {
            for column in select {
                validate_select_column(root, column)?;
            }
        }
        let normalized = normalize_query(&resolved_query);
        let canonical = canonical_query_bytes_for_schema(&normalized, schema)?;
        return Ok((normalized, params, canonical));
    }
    let flat_filter_schema = if let Some(flat_join) = &query.flat_join {
        let unsupported = [
            (flat_join.sources.is_empty(), "zero joined sources"),
            (!query.joins.is_empty(), "existential joins"),
            (!query.policy_branches.is_empty(), "policy branches"),
            (!query.reachable.is_empty(), "reachability"),
            (!query.inherits.is_empty(), "inherited-policy traversals"),
            (!query.includes.is_empty(), "includes"),
            (!query.array_subqueries.is_empty(), "array subqueries"),
            (query.select.is_some(), "select projections"),
            (!query.order_by.is_empty(), "ordering"),
            (query.aggregate.is_some(), "aggregates"),
            (query.limit.is_some(), "limits"),
            (query.offset != 0, "offsets"),
        ]
        .into_iter()
        .find_map(|(present, feature)| present.then_some(feature));
        if let Some(feature) = unsupported {
            return Err(QueryError::UnsupportedFlatJoinCombination {
                feature: feature.to_owned(),
            });
        }
        validate_flat_join(schema, &query.table, flat_join)?;
        let sources = flat_join_source_tables(schema, &query.table, flat_join)?;
        for predicate in &mut resolved_query.filters {
            qualify_flat_join_predicate(predicate, &sources)?;
            validate_flat_join_filter_routing(predicate)?;
        }
        Some(flat_join_filter_schema(&sources)?)
    } else {
        None
    };
    let params = prepare_parameter_domain(
        &mut resolved_query,
        schema,
        root,
        flat_filter_schema.as_ref().unwrap_or(root),
        params,
    )?;
    for inherits in &query.inherits {
        validate_inherits(root, inherits)?;
    }
    for branch in &mut resolved_query.policy_branches {
        for inherits in &branch.inherits {
            validate_inherits(root, inherits)?;
        }
    }
    for include in &query.includes {
        validate_include(schema, root, &include.path)?;
    }
    if let Some(select) = &query.select {
        for column in select {
            validate_select_column(root, column)?;
        }
    }
    reject_author_ordering(&query.order_by)?;
    if let Some(aggregate) = &query.aggregate {
        validate_aggregate(root, aggregate)?;
        validate_aggregate_order_by(&query.table, aggregate, &query.order_by)?;
    } else {
        let searches = query
            .filters
            .iter()
            .any(|predicate| matches!(predicate, Predicate::Search(_)));
        for order in &query.order_by {
            if order.column == SCORE_COLUMN {
                if !searches {
                    return Err(QueryError::ScoreWithoutSearch);
                }
                continue;
            }
            planner_column_type(root, &order.column)?;
        }
    }
    let normalized = normalize_query(&resolved_query);
    let canonical = canonical_query_bytes_for_schema(&normalized, schema)?;
    Ok((normalized, params, canonical))
}

/// Whether a single (non-UNION) relation keeps its explicit output
/// projection as the result shape. UNION arms always keep theirs.
///
/// A full identity projection (every output-table column exactly once under
/// its own name, optionally `id`) is the ordinary row shape. It is not
/// retained, so it keeps the ordinary query preimage and shape id; the
/// TypeScript adapter emits exactly this for hop and payload-`match` queries,
/// and peers recompute shape ids on registration. The ordinary path also
/// serves envelope presentation (`include` array subqueries and `select`).
///
/// Any renaming or narrowing projection is retained and publishes exactly its
/// aliases, so it cannot also honour envelope presentation; that combination
/// is rejected rather than silently discarding the presentation.
fn retain_relation_output_projection(
    query: &Query,
    relation: &RelationQuery,
    output_table: &TableSchema,
    role: RelationProjectionRole,
) -> Result<bool, QueryError> {
    if crate::query::relation_output_projection_if_present(relation)?.is_none() {
        return Ok(false);
    }
    let (output_scope, columns) = relation_output_projection(relation)?;
    if role == RelationProjectionRole::Result
        && is_full_identity_projection(output_table, &output_scope, &columns)
    {
        return Ok(false);
    }
    reject_presentation_over_relation_projection(query)?;
    crate::query::reject_reserved_relation_aliases(&columns)?;
    Ok(true)
}

fn is_full_identity_projection(
    table: &TableSchema,
    output_scope: &str,
    columns: &[RelationProjectColumn],
) -> bool {
    let mut projected = BTreeSet::new();
    for column in columns {
        let identity = match &column.expr {
            RelationProjectExpr::RowId(RelationRowIdRef::Current) => column.alias == "id",
            RelationProjectExpr::Column(reference) => {
                reference.scope.as_deref() == Some(output_scope) && reference.column == column.alias
            }
            RelationProjectExpr::RowId(_) => false,
        };
        if !identity {
            return false;
        }
        if column.alias != "id" {
            projected.insert(column.alias.as_str());
        }
    }
    projected.len() == table.columns.len()
        && table
            .columns
            .iter()
            .all(|column| projected.contains(column.name.as_str()))
}

fn reject_presentation_over_relation_projection(query: &Query) -> Result<(), QueryError> {
    if !query.array_subqueries.is_empty() {
        return Err(QueryError::UnsupportedRelationQuery(
            "include(...) is not supported on a relation query whose projection renames or narrows its output columns".to_owned(),
        ));
    }
    if query.select.is_some() {
        return Err(QueryError::UnsupportedRelationQuery(
            "select(...) is not supported on a relation query whose projection renames or narrows its output columns".to_owned(),
        ));
    }
    Ok(())
}

/// Relation syntax owns row membership and its terminal ordering/window. The
/// outer Query envelope may still describe the returned row shape through
/// select projections and array subqueries; reject other clauses because they
/// would compete with or disappear behind the relation row-set syntax.
fn validate_retained_relation_outer_query(query: &Query) -> Result<(), QueryError> {
    let has_outer_clause = !query.filters.is_empty()
        || !query.joins.is_empty()
        || query.flat_join.is_some()
        || !query.policy_branches.is_empty()
        || !query.reachable.is_empty()
        || !query.inherits.is_empty()
        || !query.includes.is_empty()
        || !query.order_by.is_empty()
        || query.aggregate.is_some()
        || query.limit.is_some()
        || query.offset != 0;
    if has_outer_clause {
        return Err(QueryError::UnsupportedRelationQuery(
            "relation query cannot be combined with ordinary query clauses".to_owned(),
        ));
    }
    Ok(())
}

/// Validate every relation UNION arm through the established single-relation
/// facade, then merge its inferred parameter domain. The outer union itself
/// stays retained for row-set normalization so its labels remain observable.
fn validate_retained_relation_union(
    relation: &RelationQuery,
    output_table: &str,
    schema: &RuntimeSchema,
    params: &mut BTreeMap<String, ColumnType>,
) -> Result<(), QueryError> {
    let Some(parts) = relation_union_parts(&relation.rel) else {
        return Err(QueryError::UnsupportedRelationQuery(
            "retained relation query must be a union with global terminal operators in builder order"
                .to_owned(),
        ));
    };
    let inputs = parts.inputs;
    if inputs.is_empty() {
        return Err(QueryError::UnsupportedRelationQuery(
            "union requires at least one input".to_owned(),
        ));
    }
    let output_table_schema = schema_table(schema, output_table)?;
    // Global UNION ordering runs over the union output rows, which are always
    // rows of `output_table`. Arm-local scopes do not exist above the union,
    // so a term naming another scope has no meaning and must not silently
    // fall back to the output table's same-named column.
    if let Some(terms) = parts.order_by {
        for term in terms {
            if term
                .column
                .scope
                .as_deref()
                .is_some_and(|scope| scope != output_table)
            {
                return Err(QueryError::UnsupportedRelationQuery(
                    "union order_by must be scoped to the union output table".to_owned(),
                ));
            }
            reject_author_ordering(&[OrderBy {
                column: term.column.column.clone(),
                direction: term.direction,
            }])?;
            planner_column_type(output_table_schema, &term.column.column)?;
        }
    }
    let mut labels = BTreeSet::new();
    let mut output_projection = None::<Vec<(String, ColumnType)>>;
    for arm in inputs {
        if arm.label.is_empty()
            || arm.label.len() > 4096
            || arm.label.contains('\0')
            || !labels.insert(arm.label.clone())
        {
            return Err(QueryError::UnsupportedRelationQuery(
                "union arm labels must be 1..=4096 bytes, NUL-free, and unique".to_owned(),
            ));
        }
        let arm_relation = RelationQuery {
            rel: arm.input.clone(),
        };
        let (_, arm_columns) = relation_output_projection(&arm_relation)?;
        let arm_contract = relation_projection_contract(output_table_schema, &arm_columns)?;
        if let Some(expected) = &output_projection {
            if expected != &arm_contract {
                return Err(QueryError::UnsupportedRelationQuery(
                    "union arms must use the same output projection".to_owned(),
                ));
            }
        } else {
            output_projection = Some(arm_contract);
        }
        let arm_query = relation_query_to_query(&arm_relation)?;
        if arm_query.table != output_table {
            return Err(QueryError::UnsupportedRelationQuery(
                "union inputs must output the same table".to_owned(),
            ));
        }
        let mut arm_query = arm_query;
        arm_query.relation = Some(arm_relation);
        let (_, arm_params, _) = validate_query_canonical_parts_as(
            &arm_query,
            schema,
            RelationProjectionRole::UnionArm,
        )?;
        for (name, ty) in arm_params {
            match params.entry(name) {
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert(ty);
                }
                std::collections::btree_map::Entry::Occupied(entry) if entry.get() == &ty => {}
                std::collections::btree_map::Entry::Occupied(entry) => {
                    return Err(QueryError::ParamTypeConflict {
                        param: entry.key().clone(),
                    });
                }
            }
        }
    }
    Ok(())
}

fn relation_projection_contract(
    table: &TableSchema,
    columns: &[RelationProjectColumn],
) -> Result<Vec<(String, ColumnType)>, QueryError> {
    columns
        .iter()
        .map(|column| {
            let ty = match &column.expr {
                RelationProjectExpr::Column(reference) => {
                    planner_column_type(table, &reference.column)?.clone()
                }
                RelationProjectExpr::RowId(RelationRowIdRef::Current) => ColumnType::Uuid,
                RelationProjectExpr::RowId(_) => {
                    return Err(QueryError::UnsupportedRelationQuery(
                        "outer/frontier row-id relation projections are not unified yet".to_owned(),
                    ));
                }
            };
            Ok((column.alias.clone(), ty))
        })
        .collect()
}

fn reject_author_ordering(order_by: &[OrderBy]) -> Result<(), QueryError> {
    if let Some(order) = order_by
        .iter()
        .find(|order| matches!(order.column.as_str(), "$createdBy" | "$updatedBy"))
    {
        return Err(QueryError::UnsupportedAuthorOrdering {
            column: order.column.clone(),
        });
    }
    Ok(())
}

fn flat_join_source_tables<'a>(
    schema: &'a RuntimeSchema,
    root_table: &str,
    flat_join: &FlatJoin,
) -> Result<BTreeMap<String, &'a TableSchema>, QueryError> {
    let root_name = flat_join_source_name(root_table, &flat_join.root_alias);
    let mut sources = BTreeMap::from([(root_name, schema_table(schema, root_table)?)]);
    for source in &flat_join.sources {
        let name = flat_join_source_name(&source.table, &source.alias);
        if sources
            .insert(name.clone(), schema_table(schema, &source.table)?)
            .is_some()
        {
            return Err(unknown_column("flat join duplicate source", &name));
        }
    }
    Ok(sources)
}

fn flat_join_filter_schema(
    sources: &BTreeMap<String, &TableSchema>,
) -> Result<TableSchema, QueryError> {
    let mut columns = Vec::new();
    for (scope, table) in sources {
        // Both public identity spellings resolve to the physical row UUID.
        columns.push(JazzColumnSchema::new(
            format!("{scope}._id"),
            ColumnType::Uuid,
        ));
        columns.push(JazzColumnSchema::new(
            format!("{scope}.id"),
            ColumnType::Uuid,
        ));
        for magic in ["$createdBy", "$updatedBy", "$createdAt", "$updatedAt"] {
            columns.push(JazzColumnSchema::new(
                format!("{scope}.{magic}"),
                executable_magic_column_type(magic)?
                    .expect("listed flat-join magic columns are executable")
                    .clone(),
            ));
        }
        columns.extend(table.columns.iter().map(|column| {
            JazzColumnSchema::new(
                format!("{scope}.{}", column.name),
                column.column_type.clone(),
            )
        }));
    }
    Ok(TableSchema::new("flat join", columns))
}

fn qualify_flat_join_predicate(
    predicate: &mut Predicate,
    sources: &BTreeMap<String, &TableSchema>,
) -> Result<(), QueryError> {
    rewrite_flat_join_predicate_columns(predicate, &mut |column| {
        qualify_flat_join_column(column, sources)
    })
}

fn rewrite_flat_join_predicate_columns(
    predicate: &mut Predicate,
    rewrite: &mut impl FnMut(&str) -> Result<String, QueryError>,
) -> Result<(), QueryError> {
    let mut rewrite_operand = |operand: &mut Operand| -> Result<(), QueryError> {
        let Operand::Column(column) = operand else {
            return Ok(());
        };
        *column = rewrite(column)?;
        Ok(())
    };
    match predicate {
        Predicate::All(predicates) | Predicate::Any(predicates) => predicates
            .iter_mut()
            .try_for_each(|predicate| rewrite_flat_join_predicate_columns(predicate, rewrite)),
        Predicate::Not(predicate) => rewrite_flat_join_predicate_columns(predicate, rewrite),
        Predicate::Eq(left, right)
        | Predicate::Ne(left, right)
        | Predicate::Gt(left, right)
        | Predicate::Gte(left, right)
        | Predicate::Lt(left, right)
        | Predicate::Lte(left, right)
        | Predicate::Contains(left, right)
        | Predicate::StartsWith(left, right)
        | Predicate::EndsWith(left, right) => {
            rewrite_operand(left)?;
            rewrite_operand(right)
        }
        Predicate::In(value, options) => {
            rewrite_operand(value)?;
            options.iter_mut().try_for_each(rewrite_operand)
        }
        Predicate::Removed(removed) => match *removed {},
        Predicate::IsNull(operand) => rewrite_operand(operand),
        Predicate::Search(_) => Err(QueryError::SearchMisplaced("in a flat join".into())),
    }
}

#[doc(hidden)]
pub fn flat_join_predicate_sources(predicate: &Predicate) -> Result<BTreeSet<String>, QueryError> {
    let mut predicate = predicate.clone();
    let mut sources = BTreeSet::new();
    rewrite_flat_join_predicate_columns(&mut predicate, &mut |column| {
        let (scope, _) = flat_join_qualified_field(column)?;
        sources.insert(scope.to_owned());
        Ok(column.to_owned())
    })?;
    Ok(sources)
}

#[doc(hidden)]
pub fn unqualify_flat_join_predicate(
    predicate: &Predicate,
    expected_scope: &str,
) -> Result<Predicate, QueryError> {
    let mut predicate = predicate.clone();
    rewrite_flat_join_predicate_columns(&mut predicate, &mut |column| {
        let (scope, field) = flat_join_qualified_field(column)?;
        if scope != expected_scope {
            return Err(QueryError::UnsupportedFlatJoinCombination {
                feature: "filters spanning multiple sources".to_owned(),
            });
        }
        Ok(field.to_owned())
    })?;
    Ok(predicate)
}

#[doc(hidden)]
pub fn qualify_flat_join_source_predicate(
    mut predicate: Predicate,
    scope: &str,
) -> Result<Predicate, QueryError> {
    rewrite_flat_join_predicate_columns(&mut predicate, &mut |column| {
        Ok(format!("{scope}.{column}"))
    })?;
    Ok(predicate)
}

fn validate_flat_join_filter_routing(predicate: &Predicate) -> Result<(), QueryError> {
    if let Predicate::All(predicates) = predicate {
        return predicates
            .iter()
            .try_for_each(validate_flat_join_filter_routing);
    }
    if flat_join_predicate_sources(predicate)?.len() > 1 {
        return Err(QueryError::UnsupportedFlatJoinCombination {
            feature: "filters spanning multiple sources".to_owned(),
        });
    }
    Ok(())
}

fn qualify_flat_join_column(
    column: &str,
    sources: &BTreeMap<String, &TableSchema>,
) -> Result<String, QueryError> {
    let field = flat_join_qualified_field(column).map_or(column, |(_, field)| field);
    if crate::schema::magic::MagicColumn::parse(field).is_some_and(|magic| magic.is_deletion()) {
        // includeDeleted() widens only a plain root query. Flat-join sources
        // read live rows, so they have no deletion metadata to filter on.
        return Err(QueryError::UnsupportedRelationQuery(format!(
            "Reading {field} is not supported in flat joins yet"
        )));
    }
    if let Ok((scope, field)) = flat_join_qualified_field(column) {
        let table = sources
            .get(scope)
            .ok_or_else(|| unknown_column("flat join source", &scope))?;
        flat_join_column_type(table, field)?;
        return Ok(column.to_owned());
    }

    let mut matches = sources
        .iter()
        .filter(|(_, table)| flat_join_column_type(table, column).is_ok())
        .map(|(scope, _)| scope.clone());
    let Some(scope) = matches.next() else {
        return Err(unknown_column("flat join", &column));
    };
    if matches.next().is_some() {
        return Err(unknown_column(
            "ambiguous flat join column; qualify its source",
            &column,
        ));
    }
    Ok(format!("{scope}.{column}"))
}

fn flat_join_source_name(table: &str, alias: &Option<String>) -> String {
    alias.clone().unwrap_or_else(|| table.to_owned())
}

fn flat_join_qualified_field(field: &str) -> Result<(&str, &str), QueryError> {
    if let Some(index) = field.find(".$") {
        return Ok((&field[..index], &field[index + 1..]));
    }
    field
        .rsplit_once('.')
        .ok_or_else(|| unknown_column("flat join qualified source", &field))
}

fn flat_join_column_type<'a>(
    table: &'a TableSchema,
    column: &str,
) -> Result<&'a ColumnType, QueryError> {
    if column == "_id" {
        Ok(&ColumnType::Uuid)
    } else {
        planner_column_type(table, column)
    }
}

fn validate_flat_join(
    schema: &RuntimeSchema,
    root_table: &str,
    flat_join: &FlatJoin,
) -> Result<(), QueryError> {
    let mut sources = BTreeMap::new();
    let root_name = flat_join_source_name(root_table, &flat_join.root_alias);
    sources.insert(root_name, root_table.to_owned());

    for source in &flat_join.sources {
        let name = flat_join_source_name(&source.table, &source.alias);
        if sources.contains_key(&name) {
            return Err(unknown_column("flat join duplicate source", &name));
        }
        schema_table(schema, &source.table)?;
        let (left_source, left_column) = flat_join_qualified_field(&source.on.left)?;
        let (right_source, right_column) = flat_join_qualified_field(&source.on.right)?;
        let left_table = sources
            .get(left_source)
            .ok_or_else(|| unknown_column("flat join accumulated source", &left_source))?;
        if right_source != name {
            return Err(unknown_column("flat join source", &right_source));
        }
        let left_schema = schema_table(schema, left_table)?;
        let right_schema = schema_table(schema, &source.table)?;
        if !flat_join_key_types_compatible(
            flat_join_column_type(left_schema, left_column)?,
            flat_join_column_type(right_schema, right_column)?,
        ) {
            return Err(QueryError::OperandTypeMismatch);
        }
        sources.insert(name, source.table.clone());
    }
    Ok(())
}

fn validate_join(
    schema: &RuntimeSchema,
    root: &TableSchema,
    root_table: &str,
    join: &mut JoinVia,
    params: &mut ParameterPhase<'_>,
) -> Result<(), QueryError> {
    let join_table = schema_table(schema, &join.table)?;
    if join.target == JoinTarget::Uncorrelated {
        if !join.on_column.is_empty()
            || join.source_column.is_some()
            || join.source_lookup.is_some()
            || !join.correlated_filters.is_empty()
        {
            return Err(malformed_join(
                &join.table,
                "an uncorrelated existence join takes no join keys",
            ));
        }
        return validate_join_conditions(schema, join_table, join, params);
    }
    match join.target {
        JoinTarget::Uncorrelated => unreachable!("validated above"),
        JoinTarget::Column => {
            planner_column_type(join_table, &join.on_column)?;
        }
        JoinTarget::RowId => {
            if join.on_column != "id" {
                return Err(unknown_column(&join.table, &join.on_column));
            }
        }
    }
    // Explicit non-reference column equalities are ordinary existence joins.
    // Keep the declared-reference checks below for UUID/array reference traversal.
    if join.target == JoinTarget::Column
        && join.source_lookup.is_none()
        && let Some(source_column) = &join.source_column
        && !root.references.contains_key(source_column)
        && !join_table.references.contains_key(&join.on_column)
    {
        let source_type = planner_column_type(root, source_column)?;
        let target_type = planner_column_type(join_table, &join.on_column)?;
        // A system table's address columns name rows of several tables, so
        // they cannot be declared references: an undeclared `uuid`
        // correlation with one side on a system table is an ordinary
        // existence join too.
        let system_address = (undeclared_system_uuid(root, source_column)
            || undeclared_system_uuid(join_table, &join.on_column))
            && column_types_comparable(source_type, target_type);
        if system_address
            || !matches!(
                non_null_column_type(source_type),
                ColumnType::Uuid | ColumnType::Array(_)
            ) && !matches!(
                non_null_column_type(target_type),
                ColumnType::Uuid | ColumnType::Array(_)
            )
        {
            if !column_types_comparable(source_type, target_type) {
                return Err(QueryError::OperandTypeMismatch);
            }
            for correlation in &join.correlated_filters {
                if !column_types_comparable(
                    planner_column_type(root, &correlation.source_column)?,
                    planner_column_type(join_table, &correlation.join_column)?,
                ) {
                    return Err(QueryError::OperandTypeMismatch);
                }
            }
            return validate_join_conditions(schema, join_table, join, params);
        }
    }
    let target_table = if let Some(lookup) = &join.source_lookup {
        planner_column_type(root, &lookup.row_id_source_column)?;
        let lookup_table = schema_table(schema, &lookup.table)?;
        match root.references.get(&lookup.row_id_source_column) {
            Some(target) if target == &lookup.table => {}
            // A system table's undeclared `uuid` address names a row of the
            // looked-up table.
            None if undeclared_system_uuid(root, &lookup.row_id_source_column) => {}
            _ => {
                return Err(not_ref_compatible(
                    &root_table,
                    &lookup.row_id_source_column,
                    &lookup.table,
                    root.references.get(&lookup.row_id_source_column),
                ));
            }
        }
        planner_column_type(lookup_table, &lookup.value_column)?;
        if join.source_column.as_deref() != Some(lookup.value_column.as_str()) {
            return Err(malformed_join(
                &lookup.table,
                "the lookup's value column must be the join's source column",
            ));
        }
        if lookup.value_column == "id" {
            lookup.table.clone()
        } else {
            lookup_table
                .references
                .get(&lookup.value_column)
                .cloned()
                .ok_or_else(|| {
                    not_a_reference(&lookup.table, &lookup.value_column)
                })?
        }
    } else if let Some(source_column) = &join.source_column {
        if source_column == "id" {
            // Two system tables whose rows share their ids (a record's
            // private and public halves) join id to id; every other
            // table's ids name its own rows only.
            if join.target == JoinTarget::RowId
                && crate::schema::is_system_table(&root.name)
                && crate::schema::is_system_table(&join.table)
            {
                join.table.clone()
            } else {
                root_table.to_owned()
            }
        } else {
            planner_column_type(root, source_column)?;
            match root.references.get(source_column) {
                Some(target) => target.clone(),
                // A system table's undeclared `uuid` address joined to a
                // table's row ids names a row of that table.
                None if join.target == JoinTarget::RowId
                    && undeclared_system_uuid(root, source_column) =>
                {
                    join.table.clone()
                }
                // A row-id join names the table the column must reference.
                None if join.target == JoinTarget::RowId => {
                    return Err(not_ref_compatible(
                        &root_table,
                        source_column,
                        &join.table,
                        None,
                    ));
                }
                None => return Err(not_a_reference(&root_table, source_column)),
            }
        }
    } else {
        root_table.to_owned()
    };
    // A correlation is an equality, so nullability doesn't change whether the
    // two sides can be compared: a NULL side simply never matches.
    for correlation in &join.correlated_filters {
        let source_type = planner_column_type(root, &correlation.source_column)?;
        let join_type = planner_column_type(join_table, &correlation.join_column)?;
        if !column_types_comparable(source_type, join_type) {
            return Err(QueryError::OperandTypeMismatch);
        }
    }
    match join.target {
        JoinTarget::Uncorrelated => unreachable!("validated above"),
        JoinTarget::Column => match join_table.references.get(&join.on_column) {
            Some(target) if target == &target_table => {}
            None if join.on_column == "id" && join.table == target_table => {}
            // A system table's undeclared `uuid` address matched against the
            // ids of the table it names.
            None if undeclared_system_uuid(join_table, &join.on_column) => {}
            _ => {
                return Err(not_ref_compatible(
                    &join.table,
                    &join.on_column,
                    &target_table,
                    join_table.references.get(&join.on_column),
                ));
            }
        },
        JoinTarget::RowId => {
            if join.table != target_table {
                return Err(malformed_join(
                    &join.table,
                    &format!("its ids are matched where the ids of {target_table} are expected"),
                ));
            }
        }
    }
    validate_join_conditions(schema, join_table, join, params)
}

/// Whether `column` of `table` is an undeclared `uuid` column of a system
/// table ([`crate::schema::is_system_table`]): an address column, which a
/// join may correlate without a declared reference. Every other table keeps
/// the declared-reference rule.
fn undeclared_system_uuid(table: &TableSchema, column: &str) -> bool {
    crate::schema::is_system_table(&table.name)
        && !table.references.contains_key(column)
        && planner_column_type(table, column)
            .is_ok_and(|ty| matches!(non_null_column_type(ty), ColumnType::Uuid))
}

fn validate_aggregate(table: &TableSchema, aggregate: &AggregateQuery) -> Result<(), QueryError> {
    if let Some(group_by) = &aggregate.group_by {
        planner_column_type(table, group_by)?;
    }
    for aggregate in &aggregate.aggregates {
        if aggregate.alias.starts_with("__jazz_aggregate_") {
            return Err(QueryError::ReservedAggregateAlias(aggregate.alias.clone()));
        }
        match aggregate.function {
            AggregateFunction::Count => {
                if let Some(column) = &aggregate.column {
                    column_type(table, column)?;
                }
            }
            AggregateFunction::Sum | AggregateFunction::Avg => {
                let Some(column) = &aggregate.column else {
                    return Err(QueryError::OperandTypeMismatch);
                };
                if !is_numeric(column_type(table, column)?) {
                    return Err(QueryError::OperandTypeMismatch);
                }
            }
            AggregateFunction::Min | AggregateFunction::Max => {
                let Some(column) = &aggregate.column else {
                    return Err(QueryError::OperandTypeMismatch);
                };
                if !is_orderable(column_type(table, column)?) {
                    return Err(QueryError::OperandTypeMismatch);
                }
            }
        }
    }
    // Keep all existing aggregate errors ahead of output-name collisions.
    let mut output_names = BTreeSet::new();
    if let Some(group_by) = aggregate.group_by.as_deref() {
        output_names.insert(group_by);
    }
    for aggregate in &aggregate.aggregates {
        if !output_names.insert(aggregate.alias.as_str()) {
            return Err(QueryError::AggregateOutputNameCollision(
                aggregate.alias.clone(),
            ));
        }
    }
    Ok(())
}

fn validate_aggregate_order_by(
    table: &str,
    aggregate: &AggregateQuery,
    order_by: &[OrderBy],
) -> Result<(), QueryError> {
    for order in order_by {
        let is_group_by = aggregate.group_by.as_deref() == Some(order.column.as_str());
        let is_aggregate = aggregate
            .aggregates
            .iter()
            .any(|aggregate| aggregate.alias == order.column);
        if !is_group_by && !is_aggregate {
            return Err(unknown_column(&format!("{table}_aggregate"), &order.column));
        }
    }
    Ok(())
}

fn validate_select_column(table: &TableSchema, column: &str) -> Result<(), QueryError> {
    match column {
        "id" => Ok(()),
        name if crate::schema::history::is_history_table(&table.name)
            && crate::schema::history::HistoryMetadataColumn::contains(name) =>
        {
            column_type(table, column).map(|_| ())
        }
        name if executable_magic_column_type(name)?.is_some() => Ok(()),
        name if name.starts_with('$') => Err(unknown_column(&table.name, &name)),
        name => column_type(table, name).map(|_| ()),
    }
}

/// Borrows the table: validation runs for every policy and subscription, and
/// copying a table schema per lookup dominated its cost.
fn schema_table<'a>(schema: &'a RuntimeSchema, name: &str) -> Result<&'a TableSchema, QueryError> {
    schema
        .tables
        .iter()
        .find(|table| table.name == name)
        .ok_or_else(|| QueryError::UnknownTable(name.to_owned()))
}

fn column_type<'a>(table: &'a TableSchema, column: &str) -> Result<&'a ColumnType, QueryError> {
    column_schema(table, column).map(|column| &column.column_type)
}

fn column_schema<'a>(
    table: &'a TableSchema,
    column: &str,
) -> Result<&'a JazzColumnSchema, QueryError> {
    table
        .columns
        .iter()
        .find(|candidate| candidate.name == column)
        .ok_or_else(|| unknown_column(&table.name, &column))
}

fn planner_column_type<'a>(
    table: &'a TableSchema,
    column: &str,
) -> Result<&'a ColumnType, QueryError> {
    if column == "id" {
        return Ok(&ColumnType::Uuid);
    }
    if let Some(column_type) = executable_magic_column_type(column)? {
        return Ok(column_type);
    }
    Ok(&column_schema(table, column)?.column_type)
}

fn executable_magic_column_type(column: &str) -> Result<Option<&'static ColumnType>, QueryError> {
    if is_permission_introspection_magic_column(column) {
        return Err(QueryError::UnsupportedMagicColumn {
            column: column.to_owned(),
        });
    }
    Ok(crate::schema::magic::MagicColumn::parse(column)
        .filter(|column| column.is_provenance())
        .map(|column| column.value_type()))
}

fn is_permission_introspection_magic_column(column: &str) -> bool {
    matches!(column, "$canRead")
}

fn validate_include(
    schema: &RuntimeSchema,
    root: &TableSchema,
    path: &str,
) -> Result<(), QueryError> {
    let mut current = root;
    for segment in path.split('.') {
        column_type(current, segment)?;
        let Some(target) = current.references.get(segment) else {
            return Err(QueryError::BadIncludePath {
                path: path.to_owned(),
            });
        };
        current = schema_table(schema, target)?;
    }
    Ok(())
}

fn validate_array_subqueries(
    schema: &RuntimeSchema,
    parent: &TableSchema,
    subqueries: &mut [ArraySubquery],
    params: &mut ParameterPhase<'_>,
) -> Result<(), QueryError> {
    let mut names = std::collections::BTreeSet::new();
    for subquery in subqueries.iter() {
        if subquery.column_name.is_empty() || !names.insert(subquery.column_name.clone()) {
            return Err(QueryError::BadIncludePath {
                path: subquery.column_name.clone(),
            });
        }
    }
    for subquery in subqueries {
        let relation_path = subquery.column_name.clone();
        validate_array_subquery(schema, parent, subquery, params, &relation_path)?;
    }
    Ok(())
}

fn validate_array_subquery(
    schema: &RuntimeSchema,
    parent: &TableSchema,
    subquery: &mut ArraySubquery,
    params: &mut ParameterPhase<'_>,
    relation_path: &str,
) -> Result<(), QueryError> {
    let child = schema_table(schema, &subquery.table)?;
    let parent_type = planner_column_type(parent, &subquery.outer_column)?;
    let child_type = planner_column_type(child, &subquery.inner_column)?;
    if !array_correlation_types_compatible(parent_type, child_type) {
        return Err(QueryError::OperandTypeMismatch);
    }
    validate_predicates(child, &mut subquery.filters, params)?;
    if let Some(select) = &subquery.select {
        for column in select {
            validate_select_column(child, column)?;
        }
    }
    reject_author_ordering(&subquery.order_by)?;
    for order in &subquery.order_by {
        planner_column_type(child, &order.column)?;
    }
    let mut names = std::collections::BTreeSet::new();
    for nested in &mut subquery.nested_arrays {
        if nested.column_name.is_empty() || !names.insert(nested.column_name.clone()) {
            return Err(QueryError::BadIncludePath {
                path: nested.column_name.clone(),
            });
        }
        let nested_path = format!("{relation_path}.{}", nested.column_name);
        validate_array_subquery(schema, child, nested, params, &nested_path)?;
    }
    Ok(())
}

fn validate_reachable(
    schema: &RuntimeSchema,
    root: &TableSchema,
    reachable: &mut ReachableVia,
    params: &mut ParameterPhase<'_>,
) -> Result<(), QueryError> {
    let access = schema_table(schema, &reachable.access_table)?;
    planner_column_type(access, &reachable.access_row_column)?;
    planner_column_type(access, &reachable.access_team_column)?;
    let root_key_type = &ColumnType::Uuid;
    if reachable.access_row_column == "id" {
        if access.name != root.name {
            return Err(malformed_join(
                &reachable.access_table,
                &format!("its ids are matched where the ids of {} are expected", root.name),
            ));
        }
    } else if access.name == root.name {
        let access_column_type = planner_column_type(access, &reachable.access_row_column)?;
        if !column_types_comparable(access_column_type, root_key_type) {
            return Err(malformed_join(
                &reachable.access_table,
                &format!(
                    "column {} is matched against the ids of {}, so it must be a uuid",
                    reachable.access_row_column, root.name
                ),
            ));
        }
    } else {
        match access.references.get(&reachable.access_row_column) {
            Some(target) if target == &root.name => {}
            _ => {
                return Err(not_ref_compatible(
                    &reachable.access_table,
                    &reachable.access_row_column,
                    &root.name,
                    access.references.get(&reachable.access_row_column),
                ));
            }
        }
        if !column_types_comparable(
            planner_column_type(access, &reachable.access_row_column)?,
            root_key_type,
        ) {
            return Err(QueryError::OperandTypeMismatch);
        }
    }
    let team_table = match reachable.access_team_target {
        JoinTarget::Uncorrelated => {
            return Err(malformed_join(
                &reachable.access_table,
                "reachability needs a team reference",
            ));
        }
        JoinTarget::Column => access
            .references
            .get(&reachable.access_team_column)
            .ok_or_else(|| {
                not_a_reference(&reachable.access_table, &reachable.access_team_column)
            })?,
        JoinTarget::RowId => {
            if reachable.access_team_column != "id" {
                return Err(malformed_join(
                    &reachable.access_table,
                    &format!(
                        "a team matched by row id is read from id, not from {}",
                        reachable.access_team_column
                    ),
                ));
            }
            &access.name
        }
    };
    let edge = schema_table(schema, &reachable.edge_table)?;
    for column in [&reachable.edge_member_column, &reachable.edge_parent_column] {
        planner_column_type(edge, column)?;
        if *column == "id" && edge.name == *team_table {
            continue;
        }
        match edge.references.get(column) {
            Some(target) if target == team_table => {}
            _ => {
                return Err(not_ref_compatible(
                    &reachable.edge_table,
                    column,
                    team_table,
                    edge.references.get(column),
                ));
            }
        }
    }
    if let Some(seed) = &mut reachable.seed {
        let seed_table = schema_table(schema, &seed.table)?;
        if planner_column_type(seed_table, &seed.team_column)? != &ColumnType::Uuid {
            return Err(QueryError::OperandTypeMismatch);
        }
        if let Some(user_column) = &seed.user_column {
            planner_column_type(seed_table, user_column)?;
        }
        let seed_projects_team = if seed.team_column == "id" {
            seed_table.name == *team_table
        } else {
            matches!(
                seed_table.references.get(&seed.team_column),
                Some(target) if target == team_table
            )
        };
        if !seed_projects_team {
            return Err(not_ref_compatible(
                &seed.table,
                &seed.team_column,
                team_table,
                seed_table.references.get(&seed.team_column),
            ));
        }
        validate_predicates(seed_table, &mut seed.filters, params)?;
    } else {
        match params {
            ParameterPhase::Prepare(domain) => {
                if let Operand::Param(name) = &reachable.from {
                    let parameter = domain.parameter(name);
                    let ParameterTerm::Known(fact) = domain.known(ColumnType::Uuid) else {
                        unreachable!()
                    };
                    domain.require(parameter, fact)?;
                }
            }
            ParameterPhase::Check(params) => match operand_type(root, &reachable.from, params)? {
                Some(ColumnType::Uuid) => {}
                None => check_inferred_param(&reachable.from, ColumnType::Uuid, params)?,
                Some(_) => return Err(QueryError::OperandTypeMismatch),
            },
        }
    }
    validate_predicates(access, &mut reachable.access_filters, params)?;
    validate_predicates(edge, &mut reachable.edge_filters, params)?;
    Ok(())
}

fn validate_inherits(root: &TableSchema, inherits: &InheritsVia) -> Result<(), QueryError> {
    planner_column_type(root, &inherits.parent_column)?;
    root.references
        .get(&inherits.parent_column)
        .ok_or_else(|| {
            not_a_reference(&root.name, &inherits.parent_column)
        })?;
    Ok(())
}

/// The column must reference `target_table`; `references` is the table it
/// declares instead, if any.
fn not_ref_compatible(
    join_table: &str,
    column: &str,
    target_table: &str,
    references: Option<&String>,
) -> QueryError {
    QueryError::JoinNotRefCompatible {
        join_table: join_table.to_owned(),
        column: column.to_owned(),
        target_table: Some(target_table.to_owned()),
        references: references.cloned(),
    }
}

/// The column is followed as a reference but declares none.
fn not_a_reference(join_table: &str, column: &str) -> QueryError {
    QueryError::JoinNotRefCompatible {
        join_table: join_table.to_owned(),
        column: column.to_owned(),
        target_table: None,
        references: None,
    }
}

fn malformed_join(join_table: &str, detail: &str) -> QueryError {
    QueryError::MalformedJoin {
        join_table: join_table.to_owned(),
        detail: detail.to_owned(),
    }
}

fn join_not_ref_message(
    join_table: &str,
    column: &str,
    target_table: Option<&str>,
    references: Option<&str>,
) -> String {
    match (target_table, references) {
        (Some(target), Some(declared)) => format!(
            "column {join_table}.{column} references {declared}, but it is matched against the \
             ids of {target} here"
        ),
        (Some(target), None) => format!(
            "column {join_table}.{column} is matched against the ids of {target}, but it is not \
             declared as a reference: declare it on {join_table}, for example \
             `<relation>: s.rel(\"{target}\", \"{column}\")`"
        ),
        (None, _) => format!(
            "column {join_table}.{column} is followed as a reference, but it is not declared as \
             one: declare it on {join_table}, for example \
             `<relation>: s.rel(\"<table>\", \"{column}\")`"
        ),
    }
}

fn unknown_column(table: &str, column: &str) -> QueryError {
    QueryError::UnknownColumn {
        table: table.to_owned(),
        column: column.to_owned(),
    }
}

/// Most nearest rows a vector search returns.
pub const SEARCH_K_MAX: u32 = 1000;
/// Largest search radius, in meters.
pub const SEARCH_RADIUS_MAX_M: f64 = 1_000_000.0;

/// A search's index and arguments (SPEC 20.4). What needs the index's
/// implementation (an empty text after analysis, a building index) is
/// checked where the search runs.
pub fn validate_search(table: &TableSchema, search: &IndexSearch) -> Result<(), QueryError> {
    let invalid = |detail: String| QueryError::InvalidSearch {
        table: table.name.clone(),
        index: search.index.clone(),
        detail,
    };
    let index = table
        .specialised_indexes
        .iter()
        .find(|index| index.name == search.index)
        .ok_or_else(|| QueryError::UnknownIndex {
            table: table.name.clone(),
            index: search.index.clone(),
        })?;
    let kind = index.kind.kind_name();
    if search.op.kind() != kind {
        return Err(QueryError::SearchOpMismatch {
            table: table.name.clone(),
            index: search.index.clone(),
            kind: kind.to_string(),
            op: search.op.name().into(),
            op_kind: search.op.kind().to_string(),
        });
    }
    let latitude = |name: &str, value: f64| {
        if (-90.0..=90.0).contains(&value) {
            Ok(())
        } else {
            Err(invalid(format!("{name} {value} is outside -90..90")))
        }
    };
    let longitude = |name: &str, value: f64| {
        if (-180.0..=180.0).contains(&value) {
            Ok(())
        } else {
            Err(invalid(format!("{name} {value} is outside -180..180")))
        }
    };
    match &search.op {
        IndexOp::Match { text, .. } => {
            if text.trim().is_empty() {
                return Err(invalid("the search text is empty".into()));
            }
        }
        IndexOp::Nearest { vector, k } => {
            if !(1..=SEARCH_K_MAX).contains(k) {
                return Err(invalid(format!("k {k} is outside 1..{SEARCH_K_MAX}")));
            }
            if let Some(position) = vector.iter().position(|x| !x.is_finite()) {
                return Err(invalid(format!(
                    "the query vector holds a non-finite value at {position}"
                )));
            }
            let expected = match &index.kind {
                crate::model::public_schema::SpecialisedIndexKind::Vector { column, .. } => table
                    .columns
                    .iter()
                    .find(|c| &c.name == column)
                    .and_then(|c| vector_dimensions(&c.column_type)),
                _ => None,
            };
            if vector.is_empty() || expected.is_some_and(|n| n as usize != vector.len()) {
                return Err(invalid(format!(
                    "the query vector has {} dimensions{}",
                    vector.len(),
                    expected.map_or(String::new(), |n| format!("; the index has {n}"))
                )));
            }
            let cosine = matches!(
                &index.kind,
                crate::model::public_schema::SpecialisedIndexKind::Vector {
                    metric: crate::model::public_schema::VectorMetric::Cosine,
                    ..
                }
            );
            if cosine && vector.iter().all(|x| *x == 0.0) {
                return Err(invalid(
                    "a cosine query vector cannot be zero: it has no direction".into(),
                ));
            }
        }
        IndexOp::WithinRadius { lat, lng, meters } => {
            latitude("lat", *lat)?;
            longitude("lng", *lng)?;
            if !(0.0..=SEARCH_RADIUS_MAX_M).contains(meters) {
                return Err(invalid(format!(
                    "radius {meters} m is outside 0..{SEARCH_RADIUS_MAX_M} m"
                )));
            }
        }
        IndexOp::WithinBox {
            south,
            west,
            north,
            east,
        } => {
            latitude("south", *south)?;
            latitude("north", *north)?;
            longitude("west", *west)?;
            longitude("east", *east)?;
            if south > north {
                return Err(invalid(format!("south {south} is north of north {north}")));
            }
        }
    }
    Ok(())
}

/// The dimension of a runtime vector column.
fn vector_dimensions(column_type: &ColumnType) -> Option<u32> {
    match column_type {
        ColumnType::Vector(dimensions) => Some(*dimensions),
        ColumnType::Nullable(inner) => vector_dimensions(inner),
        _ => None,
    }
}

fn validate_predicates(
    table: &TableSchema,
    predicates: &mut [Predicate],
    params: &mut ParameterPhase<'_>,
) -> Result<(), QueryError> {
    predicates
        .iter_mut()
        .try_for_each(|predicate| validate_predicate(table, predicate, params))
}

/// Validates a join's own filters, then its nested joins.
fn validate_join_conditions(
    schema: &RuntimeSchema,
    join_table: &TableSchema,
    join: &mut JoinVia,
    params: &mut ParameterPhase<'_>,
) -> Result<(), QueryError> {
    validate_predicates(join_table, &mut join.filters, params)?;
    for nested in &mut join.nested_joins {
        validate_join(schema, join_table, &join.table, nested, params)?;
    }
    Ok(())
}

fn validate_predicate(
    table: &TableSchema,
    predicate: &mut Predicate,
    params: &mut ParameterPhase<'_>,
) -> Result<(), QueryError> {
    match predicate {
        Predicate::All(predicates) | Predicate::Any(predicates) => {
            return predicates
                .iter_mut()
                .try_for_each(|predicate| validate_predicate(table, predicate, params));
        }
        Predicate::Not(predicate) => return validate_predicate(table, predicate, params),
        Predicate::Search(_) => {
            return Err(QueryError::SearchMisplaced(
                "nested in a condition, a join, a policy or a subquery".into(),
            ));
        }
        Predicate::Removed(removed) => match *removed {},
        _ => {}
    }
    if let ParameterPhase::Prepare(domain) = params {
        return match predicate {
            Predicate::Eq(left, right)
            | Predicate::Ne(left, right)
            | Predicate::Gt(left, right)
            | Predicate::Gte(left, right)
            | Predicate::Lt(left, right)
            | Predicate::Lte(left, right)
            // Text against text, so a parameter takes the other side's type.
            | Predicate::StartsWith(left, right)
            | Predicate::EndsWith(left, right) => {
                domain.relationship(table, left, right, ParameterRelationship::Compare)
            }
            Predicate::In(left, values) if values.is_empty() => {
                operand_type(table, left, &BTreeMap::new())?;
                *predicate = Predicate::Any(Vec::new());
                Ok(())
            }
            Predicate::In(left, values) => values.iter().try_for_each(|right| {
                domain.relationship(table, left, right, ParameterRelationship::In)
            }),
            Predicate::Contains(left, right) => {
                domain.relationship(table, left, right, ParameterRelationship::Contains)
            }
            Predicate::IsNull(Operand::Param(name)) => {
                domain.parameter(name);
                Ok(())
            }
            Predicate::IsNull(_) => Ok(()),
            // Listed, not `_`: a new variant must be placed here to compile.
            Predicate::All(_) | Predicate::Any(_) | Predicate::Not(_) | Predicate::Search(_) => {
                unreachable!("recursive predicates and searches handled by the shared traversal")
            }
            Predicate::Removed(removed) => match *removed {},
        };
    }
    let ParameterPhase::Check(params) = params else {
        unreachable!()
    };
    match predicate {
        Predicate::All(_) | Predicate::Any(_) | Predicate::Not(_) | Predicate::Search(_) => {
            unreachable!("recursive predicates and searches handled by the shared traversal")
        }
        Predicate::Removed(removed) => match *removed {},
        Predicate::Eq(left, right) | Predicate::Ne(left, right) => {
            validate_comparable_operands(table, left, right, params).map(|_| ())
        }
        Predicate::In(left, values) => {
            let left_type = operand_type(table, left, params)?;
            if values.is_empty() {
                *predicate = Predicate::Any(Vec::new());
                return Ok(());
            }
            for value in values {
                let mut value_type = operand_type(table, value, params)?;
                if let (Some(left_type), Some(candidate_type)) = (&left_type, &value_type)
                    && !in_operand_types_compatible(left_type, candidate_type)
                    && !matches!(&*left, Operand::Literal(_))
                    && coerce_integer_literal_for_type(value, left_type)
                {
                    value_type = operand_type(table, value, params)?;
                }
                match (left_type.clone(), value_type) {
                    (Some(left_type), Some(value_type))
                        if !in_operand_types_compatible(&left_type, &value_type)
                            && !in_literal_value_coercible(&left_type, value) =>
                    {
                        return Err(in_candidate_type_mismatch_error(
                            left, left_type, value_type,
                        ));
                    }
                    (Some(left_type), None) => {
                        check_inferred_param(value, left_type, params)?;
                    }
                    (None, Some(value_type)) => check_inferred_param(left, value_type, params)?,
                    (Some(_), Some(_)) => {}
                    (None, None) => return Err(QueryError::OperandTypeMismatch),
                }
            }
            Ok(())
        }
        Predicate::Gt(left, right)
        | Predicate::Gte(left, right)
        | Predicate::Lt(left, right)
        | Predicate::Lte(left, right) => {
            let column_type = validate_comparable_operands(table, left, right, params)?;
            if is_orderable(&column_type) {
                Ok(())
            } else {
                Err(QueryError::OperandTypeMismatch)
            }
        }
        Predicate::Contains(left, right) => {
            let left_type = operand_type(table, left, params)?;
            let right_type = operand_type(table, right, params)?;
            let expected = match left_type {
                Some(column_type) => match non_null_column_type(&column_type) {
                    ColumnType::String => ColumnType::String,
                    ColumnType::Array(member) => *member,
                    _ => return Err(QueryError::OperandTypeMismatch),
                },
                None => {
                    return match right_type {
                        Some(right_type) => check_inferred_param(
                            left,
                            ColumnType::Array(Box::new(right_type)),
                            params,
                        ),
                        None => Err(QueryError::OperandTypeMismatch),
                    };
                }
            };

            match right_type {
                Some(actual) if actual != expected => Err(QueryError::ContainsNeedleTypeMismatch {
                    expected: Box::new(expected),
                    actual: Box::new(actual),
                }),
                Some(_) => Ok(()),
                None => check_inferred_param(right, expected, params),
            }
        }
        // Text against text only: a prefix or suffix of an array, JSON or
        // bytes value is not defined.
        Predicate::StartsWith(left, right) | Predicate::EndsWith(left, right) => {
            for operand in [&mut *left, &mut *right] {
                match operand_type(table, operand, params)? {
                    Some(column_type)
                        if matches!(non_null_column_type(&column_type), ColumnType::String) => {}
                    Some(_) => return Err(QueryError::OperandTypeMismatch),
                    None => check_inferred_param(operand, ColumnType::String, params)?,
                }
            }
            Ok(())
        }
        // Claims are dynamically typed and become literals when binding the session.
        // Either can be checked for nullness without a statically nullable column.
        Predicate::IsNull(Operand::Claim(_) | Operand::Literal(_)) => Ok(()),
        Predicate::IsNull(operand) => match operand_type(table, operand, params)? {
            Some(ColumnType::Nullable(_)) => Ok(()),
            Some(_) => Err(QueryError::OperandTypeMismatch),
            None => Err(QueryError::OperandTypeMismatch),
        },
    }
}

fn validate_comparable_operands(
    table: &TableSchema,
    left: &mut Operand,
    right: &mut Operand,
    params: &BTreeMap<String, ColumnType>,
) -> Result<ColumnType, QueryError> {
    // An empty array literal has no element type of its own. Permit it only
    // when directly paired with a schema-resolved array column; unwrap outer
    // nullability for the type check but return the original column type.
    // Do not let an inferred parameter type or the literal fallback widen this case.
    let empty_array_column = match (&*left, &*right) {
        (Operand::Literal(Value::Array(values)), Operand::Column(column))
        | (Operand::Column(column), Operand::Literal(Value::Array(values)))
            if values.is_empty() =>
        {
            Some(column)
        }
        _ => None,
    };
    if let Some(column) = empty_array_column {
        let column_type = planner_column_type(table, column)?;
        let is_array_column = match column_type {
            ColumnType::Array(_) => true,
            ColumnType::Nullable(inner) => matches!(inner.as_ref(), ColumnType::Array(_)),
            _ => false,
        };
        if is_array_column {
            return Ok(column_type.clone());
        }
    }

    let mut left_type = operand_type(table, left, params)?;
    let mut right_type = operand_type(table, right, params)?;
    if let (Some(left_known), Some(right_known)) = (&left_type, &right_type)
        && !column_types_comparable(left_known, right_known)
    {
        let coerced = if matches!(&*left, Operand::Literal(_))
            && !matches!(&*right, Operand::Literal(_))
        {
            coerce_integer_literal_for_type(left, right_known)
        } else if matches!(&*right, Operand::Literal(_)) && !matches!(&*left, Operand::Literal(_)) {
            coerce_integer_literal_for_type(right, left_known)
        } else {
            false
        };
        if coerced {
            left_type = operand_type(table, left, params)?;
            right_type = operand_type(table, right, params)?;
        }
    }
    match (left_type, right_type) {
        (Some(left_type), Some(right_type))
            if !column_types_comparable(&left_type, &right_type) =>
        {
            if let Some(error) = claim_type_mismatch_error(left, &left_type, right, &right_type) {
                return Err(error);
            }
            if let Some(error) = claim_type_mismatch_error(right, &right_type, left, &left_type) {
                return Err(error);
            }
            Err(QueryError::OperandTypeMismatch)
        }
        (Some(left_type), None) => {
            check_inferred_param(right, left_type.clone(), params)?;
            Ok(left_type)
        }
        (None, Some(right_type)) => {
            check_inferred_param(left, right_type.clone(), params)?;
            Ok(right_type)
        }
        (Some(left_type), Some(_)) => Ok(left_type),
        (None, None) => Err(QueryError::OperandTypeMismatch),
    }
}

fn is_orderable(column_type: &ColumnType) -> bool {
    let column_type = non_null_column_type(column_type);
    matches!(
        &column_type,
        ColumnType::U8
            | ColumnType::U16
            | ColumnType::U32
            | ColumnType::U64
            | ColumnType::I32
            | ColumnType::I64
            | ColumnType::F64
            | ColumnType::Uuid
            | ColumnType::String
    )
}

fn column_types_comparable(left: &ColumnType, right: &ColumnType) -> bool {
    let left = non_null_column_type(left);
    let right = non_null_column_type(right);
    left == right
        || matches!(
            (&left, &right),
            (ColumnType::EnumTag(_), ColumnType::U8) | (ColumnType::U8, ColumnType::EnumTag(_))
        )
}

fn flat_join_key_types_compatible(left: &ColumnType, right: &ColumnType) -> bool {
    column_types_comparable(left, right)
        || array_element_type_compatible(left, right)
        || array_element_type_compatible(right, left)
}

fn array_element_type_compatible(array: &ColumnType, scalar: &ColumnType) -> bool {
    match non_null_column_type(array) {
        ColumnType::Array(member) => {
            !matches!(non_null_column_type(scalar), ColumnType::Array(_))
                && column_types_comparable(&member, scalar)
        }
        _ => false,
    }
}

fn in_operand_types_compatible(left: &ColumnType, right: &ColumnType) -> bool {
    if column_types_comparable(left, right) {
        return true;
    }
    let left = non_null_column_type(left);
    let right = non_null_column_type(right);
    matches!(left, ColumnType::EnumTag(_)) && matches!(right, ColumnType::String | ColumnType::Uuid)
}

fn array_correlation_types_compatible(parent: &ColumnType, child: &ColumnType) -> bool {
    if in_operand_types_compatible(parent, child) {
        return true;
    }
    // Array-subquery correlation expands array lookup keys on either side:
    // forward references use a parent array, reverse references a child array.
    // This is distinct from whole-value `Predicate::In` membership.
    let forward = match non_null_column_type(parent) {
        ColumnType::Array(member) => column_types_comparable(&member, child),
        _ => false,
    };
    forward || array_element_type_compatible(child, parent)
}

fn in_literal_value_coercible(left: &ColumnType, value: &Operand) -> bool {
    let Operand::Literal(value) = value else {
        return false;
    };
    match non_null_column_type(left) {
        ColumnType::String => matches!(value, Value::Uuid(_)),
        ColumnType::EnumTag(_) => matches!(value, Value::String(_) | Value::Uuid(_)),
        ColumnType::Array(member) => matches!(value, Value::Array(values)
        if values.iter().all(|value| {
            in_literal_value_coercible(&member, &Operand::Literal(value.clone()))
        })),
        _ => false,
    }
}

fn in_candidate_type_mismatch_error(
    left: &Operand,
    column_type: ColumnType,
    candidate_type: ColumnType,
) -> QueryError {
    match left {
        Operand::Column(column) => QueryError::InCandidateTypeMismatch {
            column: column.clone(),
            column_type: Box::new(column_type),
            candidate_type: Box::new(candidate_type),
        },
        _ => QueryError::OperandTypeMismatch,
    }
}

fn coerce_integer_literal_for_type(operand: &mut Operand, target: &ColumnType) -> bool {
    let target = non_null_column_type(target);
    let coerced = match (&*operand, target) {
        (Operand::Literal(Value::I32(value)), ColumnType::I64) => {
            Some(Value::I64(i64::from(*value)))
        }
        (Operand::Literal(Value::I64(value)), ColumnType::I32) => {
            i32::try_from(*value).ok().map(Value::I32)
        }
        _ => None,
    };
    let Some(value) = coerced else {
        return false;
    };
    *operand = Operand::Literal(value);
    true
}

fn non_null_column_type(column_type: &ColumnType) -> ColumnType {
    match column_type {
        ColumnType::Nullable(inner) => inner.as_ref().clone(),
        other => other.clone(),
    }
}

fn is_numeric(column_type: &ColumnType) -> bool {
    // Unwrap nullability like is_orderable does: SUM/AVG over a nullable column
    // is the canonical SQL case (NULLs are skipped), so rejecting it here would
    // make the all-NULL and empty-input semantics unreachable for exactly the
    // column type where NULLs occur.
    let column_type = non_null_column_type(column_type);
    matches!(
        &column_type,
        ColumnType::U8
            | ColumnType::U16
            | ColumnType::U32
            | ColumnType::U64
            | ColumnType::I32
            | ColumnType::I64
            | ColumnType::F64
    )
}

fn operand_type(
    table: &TableSchema,
    operand: &Operand,
    params: &BTreeMap<String, ColumnType>,
) -> Result<Option<ColumnType>, QueryError> {
    match operand {
        Operand::Column(column) => Ok(Some(planner_column_type(table, column)?.clone())),
        Operand::Literal(value) => value_type(value).map(Some),
        Operand::Param(name) => Ok(params.get(name).cloned()),
        Operand::Claim(name) => claim_type(name),
        // A table's catalogue identity is a `uuid`: it compares with `uuid`
        // columns only.
        Operand::TableIdentity(_) => Ok(Some(ColumnType::Uuid)),
    }
}

fn claim_type(name: &str) -> Result<Option<ColumnType>, QueryError> {
    // `session.user` is the account; `session.identity` the exact login.
    let author_part = match name {
        "user" => Some("$createdBy.account".to_owned()),
        _ => name
            .strip_prefix("identity")
            .map(|suffix| format!("$createdBy.identity{suffix}")),
    };
    if let Some(part) = author_part
        && let Some(ty) = crate::ids::AuthorSubject::metadata_type(&part)
    {
        return Ok(Some(ty.clone()));
    }
    match name {
        "team" => Ok(Some(ColumnType::Uuid)),
        "isAdmin" => Ok(Some(ColumnType::Bool)),
        _ => Ok(None),
    }
}

fn claim_type_mismatch_error(
    claim: &Operand,
    claim_type: &ColumnType,
    other: &Operand,
    other_type: &ColumnType,
) -> Option<QueryError> {
    let Operand::Claim(claim_path) = claim else {
        return None;
    };
    let Operand::Column(column) = other else {
        return None;
    };
    let hint = if claim_path == "user"
        && matches!(non_null_column_type(other_type), ColumnType::String)
    {
        ": session.user is the account's id, so store it in an s.uuid() column"
            .to_owned()
    } else {
        String::new()
    };
    Some(QueryError::ClaimTypeMismatch {
        claim_path: claim_path.clone(),
        column: column.clone(),
        claim_type: column_type_name(claim_type),
        column_type: column_type_name(other_type),
        hint,
    })
}

fn column_type_name(column_type: &ColumnType) -> String {
    match non_null_column_type(column_type) {
        ColumnType::String => "string".to_owned(),
        ColumnType::Uuid => "uuid".to_owned(),
        ColumnType::Bool => "boolean".to_owned(),
        other => format!("{other:?}"),
    }
}

fn check_inferred_param(
    operand: &Operand,
    expected: ColumnType,
    params: &BTreeMap<String, ColumnType>,
) -> Result<(), QueryError> {
    let Operand::Param(name) = operand else {
        return Ok(());
    };
    match params.get(name) {
        Some(existing) if existing != &expected => Err(QueryError::ParamTypeConflict {
            param: name.clone(),
        }),
        Some(_) => Ok(()),
        None => Err(QueryError::OperandTypeMismatch),
    }
}

#[cfg(test)]
mod join_message_tests {
    use super::join_not_ref_message;

    #[test]
    fn a_wrong_reference_names_both_tables() {
        assert_eq!(
            join_not_ref_message("members", "boardId", Some("boards"), Some("teams")),
            "column members.boardId references teams, but it is matched against the ids of boards here"
        );
    }

    #[test]
    fn a_missing_reference_suggests_a_named_relation_to_the_target() {
        assert_eq!(
            join_not_ref_message("members", "boardId", Some("boards"), None),
            "column members.boardId is matched against the ids of boards, but it is not declared \
             as a reference: declare it on members, for example \
             `<relation>: s.rel(\"boards\", \"boardId\")`"
        );
    }

    #[test]
    fn a_missing_reference_without_a_target_leaves_the_table_open() {
        let message = join_not_ref_message("nodes", "parent", None, None);
        assert!(message.starts_with("column nodes.parent is followed as a reference"));
        assert!(message.ends_with("`<relation>: s.rel(\"<table>\", \"parent\")`"));
    }
}
