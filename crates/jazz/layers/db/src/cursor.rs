//! SQLite cursor sort values.
use super::{Error, Table, Value, unsupported};
use crate::records::ValueType;
use crate::values::query_error;

pub(crate) fn nullable_key(table: &Table, name: &str) -> bool {
    name != "id"
        && !matches!(name, "$createdAt" | "$updatedAt")
        && table.column(name).is_some_and(|field| field.nullable())
}

/// Convert a single binding to the SQLite value used to sort the column.
pub(crate) fn cursor_cell(table: &Table, name: &str, value: &Value) -> Result<super::Sql, Error> {
    if name == "id" {
        let Value::Uuid(id) = value else {
            return Err(query_error("cursor requires a UUID row id"));
        };
        return Ok(super::Sql::Blob(id.as_bytes().to_vec()));
    }
    let field = table
        .column(name)
        .ok_or_else(|| query_error(format!("unknown cursor column `{name}`")))?;
    let timestamp = matches!(name, "$createdAt" | "$updatedAt");
    if (name.starts_with('$') && !timestamp)
        || field.json
        || !matches!(
            crate::values::unwrap_nullable_type(&field.ty),
            ValueType::Bool
                | ValueType::Uuid
                | ValueType::String
                | ValueType::U8
                | ValueType::U16
                | ValueType::U32
                | ValueType::U48
                | ValueType::U64
                | ValueType::I32
                | ValueType::I64
                | ValueType::F64
        )
    {
        return Err(unsupported(format!(
            "cursor pagination on `{}.{name}` ({:?})",
            table.name, field.ty
        )));
    }
    if let (Some(tags), Some(variants)) = (&field.tags, &field.variants)
        && !tags.borrow().in_order(variants)
    {
        return Err(unsupported(format!(
            "cursor pagination by remapped enum `{}.{name}`",
            table.name
        )));
    }
    let mut bound = value;
    while let Value::Nullable(inner) = bound {
        match inner.as_deref() {
            Some(value) => bound = value,
            None if nullable_key(table, name) => return Ok(super::Sql::Null),
            None => {
                return Err(query_error(format!(
                    "NULL cursor value for required order column `{}.{name}`",
                    table.name
                )));
            }
        }
    }
    validate_cursor_value(table, field, bound)?;
    field
        .cell_sql(bound)?
        .ok_or_else(|| query_error("invalid cursor value"))
}

fn validate_cursor_value(
    table: &Table,
    field: &crate::values::Column,
    value: &Value,
) -> Result<(), Error> {
    let name = &field.name;
    if let Some(tags) = &field.tags {
        let Value::String(variant) = value else {
            return Err(query_error(format!(
                "cursor value must name an enum variant for `{}.{name}`",
                table.name
            )));
        };
        if tags.borrow().tag(variant).is_none() {
            return Err(query_error(format!(
                "unknown cursor enum variant in `{}.{name}`",
                table.name
            )));
        }
        return Ok(());
    }
    value
        .check_type(crate::values::unwrap_nullable_type(&field.ty))
        .map_err(|_| {
            query_error(format!(
                "cursor value has the wrong type for `{}.{name}`",
                table.name
            ))
        })?;
    if let Value::String(text) = value
        && text.len() > crate::large::inline_max(field)
    {
        return Err(unsupported(format!(
            "cursor pagination from chunked text in `{}.{name}`",
            table.name
        )));
    }
    if matches!(value, Value::F64(number) if number.is_nan()) {
        return Err(query_error(format!(
            "NaN cursor value for `{}.{name}`",
            table.name
        )));
    }
    Ok(())
}
