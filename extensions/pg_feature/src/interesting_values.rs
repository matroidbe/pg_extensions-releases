//! Pinned interesting values: the values of a column that conditional
//! aggregations are computed for, given by hand instead of discovered

use crate::schema::{get_table_columns, parse_table_ref, TableRef};
use crate::PgFeatureError;
use pgrx::prelude::*;
use std::collections::{HashMap, HashSet};

/// Pin a column's interesting values, replacing any pinned before
pub(crate) fn set_interesting_values_impl(
    table_name: &str,
    column_name: &str,
    values: Vec<Option<String>>,
) -> Result<i64, PgFeatureError> {
    let table = parse_table_ref(table_name)?;
    if !get_table_columns(&table)?
        .iter()
        .any(|c| c.name == column_name)
    {
        return Err(PgFeatureError::InvalidParameter(format!(
            "{} has no column {}",
            table.qualified_name(),
            column_name
        )));
    }
    let values = check_values(values)?;
    let id = Spi::get_one_with_args::<i64>(
        "INSERT INTO pgft.interesting_values (schema_name, table_name, column_name, pinned_values)
         VALUES ($1, $2, $3, $4)
         ON CONFLICT (schema_name, table_name, column_name)
         DO UPDATE SET pinned_values = EXCLUDED.pinned_values, created_at = NOW()
         RETURNING id::bigint",
        &[
            table.schema.into(),
            table.name.into(),
            column_name.into(),
            values.into(),
        ],
    )?
    .ok_or_else(|| PgFeatureError::SqlError("insert returned no id".to_string()))?;
    Ok(id)
}

/// Non-empty, no NULL, no duplicate
fn check_values(values: Vec<Option<String>>) -> Result<Vec<String>, PgFeatureError> {
    if values.is_empty() {
        return Err(PgFeatureError::InvalidParameter(
            "pin at least one value".to_string(),
        ));
    }
    let mut seen = HashSet::new();
    let mut out = Vec::with_capacity(values.len());
    for v in values {
        let v = v.ok_or_else(|| {
            PgFeatureError::InvalidParameter("an interesting value cannot be NULL".to_string())
        })?;
        if !seen.insert(v.clone()) {
            return Err(PgFeatureError::InvalidParameter(format!(
                "duplicate interesting value '{}'",
                v
            )));
        }
        out.push(v);
    }
    Ok(out)
}

pub(crate) type PinnedRow = (i64, String, String, String, Vec<String>);

pub(crate) fn list_interesting_values_impl() -> Result<Vec<PinnedRow>, PgFeatureError> {
    Ok(Spi::connect(|client| {
        let mut rows = Vec::new();
        for row in client.select(
            "SELECT id::bigint, schema_name, table_name, column_name, pinned_values
             FROM pgft.interesting_values ORDER BY id",
            None,
            &[],
        )? {
            rows.push((
                row.get(1)?.unwrap_or(0),
                row.get(2)?.unwrap_or_default(),
                row.get(3)?.unwrap_or_default(),
                row.get(4)?.unwrap_or_default(),
                row.get(5)?.unwrap_or_default(),
            ));
        }
        Ok::<_, pgrx::spi::Error>(rows)
    })?)
}

pub(crate) fn remove_interesting_values_impl(
    table_name: &str,
    column_name: &str,
) -> Result<bool, PgFeatureError> {
    let table = parse_table_ref(table_name)?;
    // A read-write SPI call, like the other registry removals
    Ok(Spi::get_one_with_args::<bool>(
        "WITH d AS (
            DELETE FROM pgft.interesting_values
            WHERE schema_name = $1 AND table_name = $2 AND column_name = $3 RETURNING 1
         )
         SELECT COUNT(*) > 0 FROM d",
        &[
            table.schema.as_str().into(),
            table.name.as_str().into(),
            column_name.into(),
        ],
    )?
    .unwrap_or(false))
}

/// Pinned values of a table, by column
pub(crate) fn pinned_values(
    table: &TableRef,
) -> Result<HashMap<String, Vec<String>>, PgFeatureError> {
    Ok(Spi::connect(|client| {
        let mut out = HashMap::new();
        for row in client.select(
            "SELECT column_name, pinned_values FROM pgft.interesting_values
             WHERE schema_name = $1 AND table_name = $2",
            None,
            &[table.schema.as_str().into(), table.name.as_str().into()],
        )? {
            let column: String = row.get(1)?.unwrap_or_default();
            let values: Vec<String> = row.get(2)?.unwrap_or_default();
            out.insert(column, values);
        }
        Ok::<_, pgrx::spi::Error>(out)
    })?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_check_values() {
        let v = |xs: &[Option<&str>]| xs.iter().map(|x| x.map(str::to_string)).collect();
        assert_eq!(
            check_values(v(&[Some("b"), Some("a")])).unwrap(),
            vec!["b", "a"]
        );
        assert!(check_values(v(&[])).is_err());
        assert!(check_values(v(&[Some("a"), None])).is_err());
        assert!(check_values(v(&[Some("a"), Some("a")])).is_err());
    }
}
