//! Compile one SQL statement for an ordered cursor query.
use super::*;
use crate::db::cursor::{cursor_cell, nullable_key};

impl Ctx<'_> {
    pub(super) fn cursor_ranges(
        &mut self,
        table: &Table,
        terms: &[OrderTerm<'_>],
        cursor: &crate::query::Cursor,
    ) -> Result<Vec<String>, Error> {
        let mut params = Vec::with_capacity(terms.len());
        for term in terms {
            let cell = match term.key {
                OrderKey::Column(column) => {
                    let value = cursor.get(column).ok_or_else(|| {
                        query_error(format!(
                            "cursor row is missing selected order column `{column}`"
                        ))
                    })?;
                    cursor_cell(table, column, value)?
                }
                OrderKey::Clock => return Err(unsupported("cursor pagination of history rows")),
                OrderKey::Branch => {
                    let mut cells = BTreeMap::new();
                    for name in &table.branch_by {
                        let value = cursor.get(name).ok_or_else(|| {
                            query_error(format!(
                                "cursor row is missing selected branch column `{name}`"
                            ))
                        })?;
                        cells.insert(name.clone(), value.clone());
                    }
                    Sql::Blob(table.selector_key(&crate::protocol::BranchSelector::new(cells))?)
                }
            };
            params.push(self.bind(cell));
        }
        Ok(cursor_ranges(table, terms, &params))
    }

    pub(super) fn compile_cursor_ranges(
        mut self,
        query: &Query,
        table: &Table,
        projection: Vec<Projected>,
        wheres: Vec<String>,
        terms: Vec<OrderTerm<'_>>,
        ranges: Vec<String>,
    ) -> Result<Compiled, Error> {
        let alias = "t";
        let limit = self.bind(Sql::Integer(query.limit.map_or(-1, |n| n as i64)));
        let offset = self.bind(Sql::Integer(query.offset as i64));
        let source = self.source(table)?;
        let sorts: String = terms
            .iter()
            .enumerate()
            .map(|(i, term)| format!(", {} AS k{i}", term.sql))
            .collect();
        let ordering: Vec<_> = terms
            .iter()
            .enumerate()
            .map(|(i, term)| format!("k{i} {}", term.sql_direction()))
            .collect();
        let projected = projection
            .iter()
            .enumerate()
            .map(|(i, (name, ..))| Ok(format!(", {} AS c{i}", column_sql(table, alias, name)?)))
            .collect::<Result<String, Error>>()?;
        let returned: String = (0..projection.len()).map(|i| format!(", c{i}")).collect();
        let mut arms = Vec::new();
        for range in ranges {
            let mut filters = wheres.clone();
            filters.push(range);
            arms.push(format!(
                "SELECT {alias}.id AS id, {alias}._clock AS clk, {alias}._state AS state, \
                 {alias}._writer AS writer{projected}{sorts} FROM {source} AS {alias} WHERE {}",
                and(&filters)
            ));
        }
        // Durable Object SQLite allows five SELECTs per compound statement.
        while arms.len() > 5 {
            arms = arms
                .chunks(5)
                .map(|group| {
                    format!(
                        "SELECT * FROM ({} ORDER BY {})",
                        group.join(" UNION ALL "),
                        ordering.join(", ")
                    )
                })
                .collect();
        }
        let sql = format!(
            "SELECT id, clk, state{returned}, writer FROM ({} ORDER BY {} LIMIT {limit} OFFSET {offset})",
            arms.join(" UNION ALL "),
            ordering.join(", ")
        );
        Ok(Compiled {
            sql,
            params: self.params,
            projection,
            tables: self.tables,
            aggregate: false,
            joined: 0,
            versioned: false,
            union: false,
            writer: true,
            partial: Vec::new(),
        })
    }
}

/// The trailing required keys that share a direction use one tuple comparison.
/// Each earlier key advances in its own direction with all preceding keys equal.
fn cursor_ranges(table: &Table, terms: &[OrderTerm<'_>], bindings: &[String]) -> Vec<String> {
    let direction = terms.last().expect("cursor order includes id").direction;
    let nullable = |term: &OrderTerm| matches!(term.key, OrderKey::Column(column) if nullable_key(table, column));
    let suffix = terms
        .iter()
        .rposition(|term| term.direction != direction || nullable(term))
        .map_or(0, |i| i + 1);
    let mut ranges = Vec::new();
    let mut prefix = Vec::new();
    for (term, param) in terms[..suffix].iter().zip(bindings) {
        let column = &term.sql;
        let desc = term.direction == OrderDirection::Desc;
        let op = if desc { "<" } else { ">" };
        let mut advance = prefix.clone();
        advance.push(format!("{column} {op} {param}"));
        ranges.push(and(&advance));
        if nullable(term) {
            let mut crossing = prefix.clone();
            crossing.push(if desc {
                format!("{column} IS NULL AND {param} IS NOT NULL")
            } else {
                format!("{column} IS NOT NULL AND {param} IS NULL")
            });
            ranges.push(and(&crossing));
        }
        prefix.push(format!("{column} IS {param}"));
    }
    let op = if direction == OrderDirection::Desc {
        "<"
    } else {
        ">"
    };
    prefix.push(format!(
        "({}) {op} ({})",
        terms[suffix..]
            .iter()
            .map(|term| term.sql.as_str())
            .collect::<Vec<_>>()
            .join(", "),
        bindings[suffix..].join(", ")
    ));
    ranges.push(and(&prefix));
    ranges
}
