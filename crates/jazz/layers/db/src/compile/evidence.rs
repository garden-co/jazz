//! The rows of a table whose read policy evidence written since a cut can
//! have moved in or out of the policy. A complete read checks only these,
//! and the rows written since, for a version it would ship that the reader
//! may not read now: never the whole table (SPEC 11, complete reads).
//!
//! An unchanged row reads the same cells at the cut and now, so its policy
//! can read differently only through a row it consults. Each atom that
//! consults rows is traced back from the rows of its table written since
//! the cut, in their version at the cut and now: the rows it can hold for
//! through them. The trace may name more rows than moved, never fewer.

use super::*;

/// A policy shape whose moved rows can't be traced from the evidence
/// written since a cut, named for the error that refuses it.
pub(crate) type Untraced = &'static str;

impl Ctx<'_> {
    /// The ids and branches (a `SELECT id, _branch`) of `table`'s rows
    /// whose `Select` policy, as `session`, may read differently now than
    /// at this context's cut because a row it consults was written since.
    /// Driven from those rows, so its cost follows the rows written since
    /// the cut, not the table's size. `Err` names a policy shape it can't
    /// trace.
    pub(crate) fn moved_by_evidence(
        &mut self,
        table: &Table,
        session: &Session,
    ) -> Result<Result<String, Untraced>, Error> {
        if session.system {
            return Ok(Ok(NONE.to_owned()));
        }
        let mut traced = Ok(());
        let sql = self.under_policy_schema(table, |ctx, table| {
            let Some(policy) = table.policy(Operation::Select) else {
                return Ok(NONE.to_owned());
            };
            Ok(
                match ctx.moved(policy, table, session, DEFAULT_INHERITS_DEPTH)? {
                    Ok(keys) => union(keys),
                    Err(shape) => {
                        traced = Err(shape);
                        NONE.to_owned()
                    }
                },
            )
        })?;
        Ok(traced.map(|()| sql))
    }

    /// The key sets, one per atom of `policy` that consults rows, of the
    /// rows of `table` it can hold differently for.
    fn moved(
        &mut self,
        policy: &PolicyExpr,
        table: &Table,
        session: &Session,
        depth: usize,
    ) -> Result<Result<Vec<String>, Untraced>, Error> {
        let name = quote(&table.stored);
        Ok(Ok(match policy {
            PolicyExpr::And(parts) | PolicyExpr::Or(parts) => {
                let mut keys = Vec::new();
                for part in parts {
                    match self.moved(part, table, session, depth)? {
                        Ok(part) => keys.extend(part),
                        untraced => return Ok(untraced),
                    }
                }
                keys
            }
            PolicyExpr::Not(inner) => return self.moved(inner, table, session, depth),
            // Its condition reads only the evidence row, the row under
            // check and the session: it holds for a row through the
            // evidence written since in one of its two versions.
            PolicyExpr::Exists {
                table: target,
                condition,
            } => {
                if reads_rows(condition) {
                    return Ok(Err("a policy `exists` whose condition reads other rows"));
                }
                let target = self.table(target)?;
                let (e, v) = (self.alias("e"), self.alias("v"));
                let written = self.written_versions(target, None)?;
                let on =
                    self.policy_expr(condition, target, &e, Some((table, &v)), session, depth)?;
                vec![format!(
                    "SELECT {v}.id, {v}._branch FROM {written} AS {e} CROSS JOIN {name} AS {v} ON {on}"
                )]
            }
            // The row's reference is unchanged: the row it names was
            // written since, or that row's own policy moved.
            PolicyExpr::Inherits {
                operation,
                via_column,
                max_depth,
            } => {
                let depth = max_depth.unwrap_or(depth).min(depth);
                if depth == 0 {
                    return Ok(Ok(Vec::new()));
                }
                let target_name = table.references.get(via_column).ok_or_else(|| {
                    query_error(format!(
                        "INHERITS via `{via_column}`, which is not a reference"
                    ))
                })?;
                let target = self.table(target_name)?;
                if recursive_base(table, target, *operation, via_column).is_some() {
                    return Ok(Err(
                        "a recursive parent chain (`inherits` through its own table)",
                    ));
                }
                let mut parents = vec![self.written_ids(target)?];
                if let Some(policy) = target.policy(*operation) {
                    match self.moved(policy, target, session, depth - 1)? {
                        Ok(keys) => parents.extend(keys),
                        untraced => return Ok(untraced),
                    }
                }
                let (p, v) = (self.alias("p"), self.alias("v"));
                let on = self.join_key((target, &p, "id"), (table, &v, via_column))?;
                vec![format!(
                    "SELECT {v}.id, {v}._branch FROM ({}) AS {p} CROSS JOIN {name} AS {v} ON {on}",
                    union(parents)
                )]
            }
            // A referencing row written since may name the row in either
            // version; an unchanged one grants differently only if its own
            // policy moved.
            PolicyExpr::InheritsReferencing {
                operation,
                source_table,
                via_column,
                max_depth,
            } => {
                let depth = max_depth.unwrap_or(depth).min(depth);
                if depth == 0 {
                    return Ok(Ok(Vec::new()));
                }
                let source = self.table(source_table)?;
                let moved = match source.policy(*operation) {
                    None => Vec::new(),
                    Some(policy) => match self.moved(policy, source, session, depth - 1)? {
                        Ok(keys) => keys,
                        untraced => return Ok(untraced),
                    },
                };
                let moved = (!moved.is_empty()).then(|| union(moved));
                let versions = self.written_versions(source, moved.as_deref())?;
                let (s, v) = (self.alias("s"), self.alias("v"));
                let names = correlate(source, &s, via_column, &format!("{v}.id"))?;
                vec![format!(
                    "SELECT {v}.id, {v}._branch FROM {versions} AS {s} CROSS JOIN {name} AS {v} ON {names}"
                )]
            }
            // Keyed by the row id, the relation names the rows it holds
            // for: run once per scan, that scan reading the versions now
            // and at the cut of its rows written since and the others
            // reading every version, it names each row whose witness
            // changed (a changed witness holds a written row).
            PolicyExpr::ExistsRel { rel } => {
                if !outer_key_only(rel) {
                    return Ok(Err(
                        "a relation policy (`existsRel`) correlated other than by the row id",
                    ));
                }
                let Some(scans) = scans(rel) else {
                    return Ok(Err("a relation policy (`existsRel`) through a `gather`"));
                };
                let mut keys = Vec::with_capacity(scans);
                for written in 0..scans {
                    let v = self.alias("v");
                    let key = std::cell::RefCell::new(None);
                    let scope = RelScope {
                        outer: Some((table, &v)),
                        frontier: None,
                        session,
                        key: Some(&key),
                    };
                    self.evidence_scan = Some(EvidenceScan { written, seen: 0 });
                    let rel = self.relation(rel, &scope);
                    self.evidence_scan = None;
                    let rel = rel?;
                    let key = key
                        .into_inner()
                        .ok_or_else(|| query_error("a keyed relation policy with no key"))?;
                    let k = self.alias("k");
                    let mut wheres = rel.wheres.clone();
                    wheres.push(format!("{key} IS NOT NULL"));
                    keys.push(format!(
                        "SELECT {v}.id, {v}._branch FROM (SELECT {key} AS id FROM {} WHERE {}) \
                         AS {k} CROSS JOIN {name} AS {v} ON {v}.id = {k}.id",
                        rel.sql_from_clause(),
                        and(&wheres)
                    ));
                }
                keys
            }
            PolicyExpr::InheritsFrom { .. } => return Ok(Err("an `inheritsFrom` policy")),
            PolicyExpr::SelfRead | PolicyExpr::AtVersion(_) => {
                return Ok(Err("a history rule term in a read policy"));
            }
            // The row's own cells, the session or constants: unchanged.
            _ => Vec::new(),
        }))
    }

    /// The ids and branches of `table`'s rows written since the cut.
    fn written_ids(&mut self, table: &Table) -> Result<String, Error> {
        let seq = self.cut_seq()?;
        Ok(format!(
            "SELECT id, _branch FROM {} WHERE _clock > {seq}",
            quote(&table.stored)
        ))
    }

    /// The versions now and at the cut of `table`'s rows written since the
    /// cut, deleted ones included, and the version now of the rows `also`
    /// (a key set) names.
    fn written_versions(&mut self, table: &Table, also: Option<&str>) -> Result<String, Error> {
        let columns = version_columns(table);
        let name = quote(&table.stored);
        let seq = self.cut_seq()?;
        let mut now = format!("_clock > {seq}");
        if let Some(also) = also {
            now = format!("({now} OR (id, _branch) IN ({also}))");
        }
        let written = self.written_ids(table)?;
        let then = self.rows(table, &columns);
        Ok(format!(
            "(SELECT {columns} FROM {name} WHERE {now} UNION ALL SELECT {columns} FROM {then} AS w \
             WHERE (w.id, w._branch) IN ({written}))"
        ))
    }

    /// The source a relation scan reads while its policy's evidence is
    /// traced: the versions of its rows written since the cut for the
    /// `written` scan, and every row now plus those versions for the rest.
    pub(super) fn evidence_source(
        &mut self,
        table: &Table,
        mut scan: EvidenceScan,
    ) -> Result<String, Error> {
        let this = scan.seen;
        scan.seen += 1;
        let sql = if this == scan.written {
            self.written_versions(table, None)
        } else {
            self.any_versions(table)
        };
        self.evidence_scan = Some(scan);
        sql
    }

    /// Every row of `table` now, and the version at the cut of each row
    /// written since.
    fn any_versions(&mut self, table: &Table) -> Result<String, Error> {
        let columns = version_columns(table);
        let written = self.written_ids(table)?;
        let then = self.rows(table, &columns);
        Ok(format!(
            "(SELECT {columns} FROM {} UNION ALL SELECT {columns} FROM {then} AS w \
             WHERE (w.id, w._branch) IN ({written}))",
            quote(&table.stored)
        ))
    }

    fn cut_seq(&mut self) -> Result<String, Error> {
        let seq = self
            .cut
            .as_ref()
            .ok_or_else(|| query_error("evidence written since a cut, with no cut"))?
            .seq
            .t();
        Ok(self.bind(Sql::Integer(seq)))
    }
}

/// Which of a relation's scans, counted as [`Ctx::relation`] compiles
/// them, reads the versions written since the cut; `seen` counts those
/// compiled so far.
#[derive(Clone, Copy)]
pub(super) struct EvidenceScan {
    written: usize,
    seen: usize,
}

/// The number of table scans in `rel`, or `None` through a `gather` (a
/// closure that may reach a changed row through any number of hops).
fn scans(rel: &RelationExpr) -> Option<usize> {
    match rel {
        RelationExpr::TableScan { .. } => Some(1),
        RelationExpr::Filter { input, .. } | RelationExpr::Project { input, .. } => scans(input),
        RelationExpr::Join { left, right, .. } => Some(scans(left)? + scans(right)?),
        _ => None,
    }
}

fn version_columns(table: &Table) -> String {
    let mut columns = "rid, id, _branch, _clock, _writer, _state".to_owned();
    for column in table.stored() {
        columns.push_str(&format!(", {}", quote(&column.stored)));
    }
    columns
}

/// A key set naming no row.
const NONE: &str = "SELECT NULL, NULL WHERE 0";

fn union(keys: Vec<String>) -> String {
    if keys.is_empty() {
        NONE.to_owned()
    } else {
        keys.join(" UNION ALL ")
    }
}

/// Whether `policy` consults rows of any table.
fn reads_rows(policy: &PolicyExpr) -> bool {
    match policy {
        PolicyExpr::Exists { .. }
        | PolicyExpr::ExistsRel { .. }
        | PolicyExpr::Inherits { .. }
        | PolicyExpr::InheritsReferencing { .. }
        | PolicyExpr::InheritsFrom { .. } => true,
        PolicyExpr::And(parts) | PolicyExpr::Or(parts) => parts.iter().any(reads_rows),
        PolicyExpr::Not(inner) | PolicyExpr::AtVersion(inner) => reads_rows(inner),
        _ => false,
    }
}
