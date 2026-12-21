//! Derived columns and derived entities
//!
//! A derived column is a virtual generated column on a table; a derived
//! entity is a key column (derived or existing), a view with one row per key,
//! and a relationship from that view to the table. DFS then treats the entity
//! like any parent table (design: design/pg_feature/derived-entities.md).

use crate::relationships::{add_relationship_impl, remove_relationship_impl};
use crate::schema::{parse_table_ref, quote_identifier, TableRef};
use crate::time_indexes::get_time_index;
use crate::PgFeatureError;
use pgrx::prelude::*;

/// A composite key over SQL expressions: parts joined by `|`, a NULL part as
/// an empty string, and NULL when every part is NULL. Immutable when each
/// part's cast to text is.
pub(crate) fn composite_key_expression(parts: &[String]) -> String {
    if parts.len() == 1 {
        return format!("({})::text", parts[0]);
    }
    let all_null = parts
        .iter()
        .map(|p| format!("({}) IS NULL", p))
        .collect::<Vec<_>>()
        .join(" AND ");
    let joined = parts
        .iter()
        .map(|p| format!("coalesce(({})::text, '')", p))
        .collect::<Vec<_>>()
        .join(" || '|' || ");
    format!("CASE WHEN {} THEN NULL ELSE {} END", all_null, joined)
}

/// An index name for `table`'s key column, within PostgreSQL's 63 bytes
pub(crate) fn index_name(table: &str, column: &str) -> String {
    let mut name = format!("{}_{}_pgft_idx", table, column);
    if name.len() > 63 {
        let mut cut = 63 - "_pgft_idx".len();
        let base = format!("{}_{}", table, column);
        while !base.is_char_boundary(cut) {
            cut -= 1;
        }
        name = format!("{}_pgft_idx", &base[..cut]);
    }
    name
}

fn relkind(table: &TableRef) -> Result<Option<String>, PgFeatureError> {
    Ok(Spi::get_one_with_args::<String>(
        "SELECT (SELECT c.relkind::text FROM pg_class c WHERE c.oid = to_regclass($1))",
        &[table.sql_identifier().as_str().into()],
    )?)
}

fn column_exists(table: &TableRef, column: &str) -> Result<bool, PgFeatureError> {
    Ok(Spi::get_one_with_args::<bool>(
        "SELECT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = to_regclass($1)
                        AND attname = $2 AND attnum > 0 AND NOT attisdropped)",
        &[table.sql_identifier().as_str().into(), column.into()],
    )?
    .unwrap_or(false))
}

/// The expression of a derived column, if `column` is one
fn derived_expression(table: &TableRef, column: &str) -> Result<Option<String>, PgFeatureError> {
    Ok(Spi::get_one_with_args::<String>(
        "SELECT (SELECT expression FROM pgft.derived_columns
                 WHERE schema_name = $1 AND table_name = $2 AND column_name = $3)",
        &[
            table.schema.as_str().into(),
            table.name.as_str().into(),
            column.into(),
        ],
    )?)
}

/// The SQL type of `expression` over `table` (a scalar subquery has the
/// expression's type even when it returns no row)
fn expression_type(table: &TableRef, expression: &str) -> Result<String, PgFeatureError> {
    Spi::get_one::<String>(&format!(
        "SELECT pg_typeof((SELECT ({}) FROM {} LIMIT 0))::text",
        expression,
        table.sql_identifier()
    ))?
    .ok_or_else(|| PgFeatureError::SqlError(format!("no type for {}", expression)))
}

pub(crate) fn table_ref_of(table_name: &str) -> Result<TableRef, PgFeatureError> {
    let t = parse_table_ref(table_name)?;
    match relkind(&t)?.as_deref() {
        Some("r") | Some("p") => Ok(t),
        Some(k) => Err(PgFeatureError::InvalidParameter(format!(
            "{} is not a table (relkind {}): derived columns go on tables",
            t.qualified_name(),
            k
        ))),
        None => Err(PgFeatureError::TableNotFound(t.qualified_name())),
    }
}

/// Add a virtual generated column `column` = `expression` to `table`
pub(crate) fn add_derived_column_impl(
    table_name: &str,
    column: &str,
    expression: &str,
) -> Result<i64, PgFeatureError> {
    let table = table_ref_of(table_name)?;
    if column.is_empty() || expression.trim().is_empty() {
        return Err(PgFeatureError::InvalidParameter(
            "column and expression must not be empty".into(),
        ));
    }
    if column_exists(&table, column)? {
        return Err(PgFeatureError::InvalidParameter(format!(
            "{} already has a column {}",
            table.qualified_name(),
            column
        )));
    }
    let sql_type = expression_type(&table, expression)?;
    Spi::run(&format!(
        "ALTER TABLE {} ADD COLUMN {} {} GENERATED ALWAYS AS ({}) VIRTUAL",
        table.sql_identifier(),
        quote_identifier(column),
        sql_type,
        expression
    ))?;
    let id = Spi::get_one_with_args::<i64>(
        "INSERT INTO pgft.derived_columns (schema_name, table_name, column_name, expression)
         VALUES ($1, $2, $3, $4) RETURNING id::bigint",
        &[
            table.schema.as_str().into(),
            table.name.as_str().into(),
            column.into(),
            expression.into(),
        ],
    )?
    .ok_or_else(|| PgFeatureError::SqlError("insert returned no id".into()))?;
    Ok(id)
}

pub(crate) type DerivedColumnRow = (i64, String, String, String, String);

pub(crate) fn list_derived_columns_impl() -> Result<Vec<DerivedColumnRow>, PgFeatureError> {
    Ok(Spi::connect(|client| {
        let rows = client.select(
            "SELECT id::bigint, schema_name, table_name, column_name, expression
             FROM pgft.derived_columns ORDER BY id",
            None,
            &[],
        )?;
        let mut out = Vec::new();
        for r in rows {
            out.push((
                r.get::<i64>(1)?.unwrap_or(0),
                r.get::<String>(2)?.unwrap_or_default(),
                r.get::<String>(3)?.unwrap_or_default(),
                r.get::<String>(4)?.unwrap_or_default(),
                r.get::<String>(5)?.unwrap_or_default(),
            ));
        }
        Ok::<_, pgrx::spi::Error>(out)
    })?)
}

/// Drop a derived column; refused while a derived entity uses it as its key
pub(crate) fn remove_derived_column_impl(
    table_name: &str,
    column: &str,
) -> Result<bool, PgFeatureError> {
    let table = parse_table_ref(table_name)?;
    if derived_expression(&table, column)?.is_none() {
        return Ok(false);
    }
    let entity = Spi::get_one_with_args::<String>(
        "SELECT (SELECT entity_schema || '.' || entity_name FROM pgft.derived_entities
                 WHERE source_schema = $1 AND source_table = $2 AND key_column = $3)",
        &[
            table.schema.as_str().into(),
            table.name.as_str().into(),
            column.into(),
        ],
    )?;
    if let Some(e) = entity {
        return Err(PgFeatureError::InvalidParameter(format!(
            "derived entity {} uses {}.{} as its key: remove_derived_entity('{}') first",
            e,
            table.qualified_name(),
            column,
            e
        )));
    }
    drop_derived_column(&table, column)?;
    Ok(true)
}

fn drop_derived_column(table: &TableRef, column: &str) -> Result<(), PgFeatureError> {
    if column_exists(table, column)? {
        Spi::run(&format!(
            "ALTER TABLE {} DROP COLUMN {}",
            table.sql_identifier(),
            quote_identifier(column)
        ))?;
    }
    Spi::run_with_args(
        "DELETE FROM pgft.derived_columns
         WHERE schema_name = $1 AND table_name = $2 AND column_name = $3",
        &[
            table.schema.as_str().into(),
            table.name.as_str().into(),
            column.into(),
        ],
    )?;
    Ok(())
}

/// Arguments of `add_derived_entity`
pub(crate) struct EntitySpec<'a> {
    pub entity: &'a str,
    pub source_table: &'a str,
    pub key_columns: Option<Vec<String>>,
    pub key_expression: Option<&'a str>,
    pub key_column: Option<&'a str>,
    pub index: bool,
    pub relationship_name: Option<&'a str>,
}

/// Create a derived entity; returns the relationship id
pub(crate) fn add_derived_entity_impl(spec: EntitySpec) -> Result<i64, PgFeatureError> {
    let source = table_ref_of(spec.source_table)?;
    let entity = match spec.entity.split_once('.') {
        Some(_) => parse_table_ref(spec.entity)?,
        None => TableRef::new(&source.schema, spec.entity),
    };
    if relkind(&entity)?.is_some() {
        return Err(PgFeatureError::InvalidParameter(format!(
            "{} already exists: choose another entity name",
            entity.qualified_name()
        )));
    }

    // the key: an expression to create as a derived column, or an existing column
    let built: Option<String> = match (&spec.key_columns, spec.key_expression) {
        (Some(_), Some(_)) => {
            return Err(PgFeatureError::InvalidParameter(
                "give key_columns or key_expression, not both".into(),
            ))
        }
        (Some(cols), None) => {
            if cols.is_empty() {
                return Err(PgFeatureError::InvalidParameter(
                    "key_columns is empty".into(),
                ));
            }
            let mut parts = Vec::new();
            for c in cols {
                if !column_exists(&source, c)? {
                    return Err(PgFeatureError::ColumnNotFound(
                        source.qualified_name(),
                        c.clone(),
                    ));
                }
                // a generated column can't reference another: inline it
                parts.push(match derived_expression(&source, c)? {
                    Some(expr) => expr,
                    None => quote_identifier(c),
                });
            }
            Some(composite_key_expression(&parts))
        }
        (None, Some(expr)) => Some(expr.to_string()),
        (None, None) => None,
    };
    let (key_column, owns_column) = match (&built, spec.key_column) {
        (Some(expr), name) => {
            let name = name
                .map(str::to_string)
                .unwrap_or_else(|| format!("{}_key", entity.name));
            add_derived_column_impl(&source.qualified_name(), &name, expr)?;
            (name, true)
        }
        (None, Some(name)) => {
            if !column_exists(&source, name)? {
                return Err(PgFeatureError::ColumnNotFound(
                    source.qualified_name(),
                    name.to_string(),
                ));
            }
            (name.to_string(), false)
        }
        (None, None) => {
            return Err(PgFeatureError::InvalidParameter(
                "give key_columns, key_expression or an existing key_column".into(),
            ))
        }
    };
    let key_q = quote_identifier(&key_column);
    // an existing column may itself be derived: index its expression
    let key_sql = match &built {
        Some(expr) => expr.clone(),
        None => derived_expression(&source, &key_column)?.unwrap_or_else(|| key_q.clone()),
    };

    Spi::run(&format!(
        "CREATE VIEW {} AS SELECT DISTINCT {} FROM {} WHERE {} IS NOT NULL",
        entity.sql_identifier(),
        key_q,
        source.sql_identifier(),
        key_q
    ))?;

    let time_column = get_time_index(&source)?.map(|t| t.0);
    let index_cols = match &time_column {
        Some(t) => format!("({}), {}", key_sql, quote_identifier(t)),
        None => format!("({})", key_sql),
    };
    let idx = index_name(&source.name, &key_column);
    let create_index = format!(
        "CREATE INDEX {} ON {} ({})",
        quote_identifier(&idx),
        source.sql_identifier(),
        index_cols
    );
    let index_name = if spec.index {
        Spi::run(&create_index)?;
        Some(idx)
    } else {
        pgrx::notice!(
            "no index on the key of {}: per-entity aggregation in the Postgres engine reads it; \
             to add one: {}",
            entity.qualified_name(),
            create_index
        );
        None
    };

    let rel_name = spec
        .relationship_name
        .map(str::to_string)
        .unwrap_or_else(|| format!("{}_{}", entity.name, source.name));
    let rel_id = add_relationship_impl(
        &entity.qualified_name(),
        &key_column,
        &source.qualified_name(),
        &key_column,
        Some(&rel_name),
    )?;

    Spi::run_with_args(
        "INSERT INTO pgft.derived_entities (entity_schema, entity_name, source_schema,
             source_table, key_column, key_expression, owns_column, index_name, relationship_id)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::int)",
        &[
            entity.schema.as_str().into(),
            entity.name.as_str().into(),
            source.schema.as_str().into(),
            source.name.as_str().into(),
            key_column.as_str().into(),
            built.into(),
            owns_column.into(),
            index_name.into(),
            rel_id.into(),
        ],
    )?;
    Ok(rel_id)
}

pub(crate) type DerivedEntityRow = (
    i64,
    String,
    String,
    String,
    String,
    String,
    Option<String>,
    bool,
    Option<String>,
);

pub(crate) fn list_derived_entities_impl() -> Result<Vec<DerivedEntityRow>, PgFeatureError> {
    Ok(Spi::connect(|client| {
        let rows = client.select(
            "SELECT id::bigint, entity_schema, entity_name, source_schema, source_table,
                    key_column, key_expression, owns_column, index_name
             FROM pgft.derived_entities ORDER BY id",
            None,
            &[],
        )?;
        let mut out = Vec::new();
        for r in rows {
            out.push((
                r.get::<i64>(1)?.unwrap_or(0),
                r.get::<String>(2)?.unwrap_or_default(),
                r.get::<String>(3)?.unwrap_or_default(),
                r.get::<String>(4)?.unwrap_or_default(),
                r.get::<String>(5)?.unwrap_or_default(),
                r.get::<String>(6)?.unwrap_or_default(),
                r.get::<String>(7)?,
                r.get::<bool>(8)?.unwrap_or(false),
                r.get::<String>(9)?,
            ));
        }
        Ok::<_, pgrx::spi::Error>(out)
    })?)
}

/// Drop a derived entity: its view, relationship and index, and its key
/// column when the entity created it
pub(crate) fn remove_derived_entity_impl(entity_name: &str) -> Result<bool, PgFeatureError> {
    let entity = parse_table_ref(entity_name)?;
    // an unqualified name matches the entity in any schema, if only one
    let found = Spi::connect(|client| {
        let rows = client.select(
            "SELECT entity_schema, source_schema, source_table, key_column, owns_column,
                    index_name, relationship_id::bigint
             FROM pgft.derived_entities
             WHERE entity_name = $1 AND ($2 OR entity_schema = $3)",
            None,
            &[
                entity.name.as_str().into(),
                (!entity_name.contains('.')).into(),
                entity.schema.as_str().into(),
            ],
        )?;
        let mut out = Vec::new();
        for r in rows {
            out.push((
                r.get::<String>(1)?.unwrap_or_default(),
                r.get::<String>(2)?.unwrap_or_default(),
                r.get::<String>(3)?.unwrap_or_default(),
                r.get::<String>(4)?.unwrap_or_default(),
                r.get::<bool>(5)?.unwrap_or(false),
                r.get::<String>(6)?,
                r.get::<i64>(7)?,
            ));
        }
        Ok::<_, pgrx::spi::Error>(out)
    })?;
    if found.len() > 1 {
        return Err(PgFeatureError::InvalidParameter(format!(
            "{} names derived entities in several schemas: qualify it",
            entity_name
        )));
    }
    let Some((eschema, sschema, stable, key_column, owns, index, rel)) = found.into_iter().next()
    else {
        return Ok(false);
    };
    let entity = TableRef::new(&eschema, &entity.name);
    let source = TableRef::new(&sschema, &stable);
    Spi::run(&format!("DROP VIEW IF EXISTS {}", entity.sql_identifier()))?;
    if let Some(rel) = rel {
        remove_relationship_impl(rel)?;
    }
    if let Some(idx) = index {
        Spi::run(&format!(
            "DROP INDEX IF EXISTS {}.{}",
            quote_identifier(&sschema),
            quote_identifier(&idx)
        ))?;
    }
    Spi::run_with_args(
        "DELETE FROM pgft.derived_entities WHERE entity_schema = $1 AND entity_name = $2",
        &[eschema.as_str().into(), entity.name.as_str().into()],
    )?;
    if owns {
        drop_derived_column(&source, &key_column)?;
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn composite_key_of_one_part_is_its_text() {
        assert_eq!(composite_key_expression(&["card1".into()]), "(card1)::text");
    }

    #[test]
    fn composite_key_joins_parts_and_is_null_only_when_all_are() {
        let e = composite_key_expression(&["card1".into(), "floor(dt / 86400) - d1".into()]);
        assert_eq!(
            e,
            "CASE WHEN (card1) IS NULL AND (floor(dt / 86400) - d1) IS NULL THEN NULL \
             ELSE coalesce((card1)::text, '') || '|' || coalesce((floor(dt / 86400) - d1)::text, '') END"
        );
    }

    #[test]
    fn index_names_fit_in_63_bytes() {
        assert_eq!(index_name("tx", "client_key"), "tx_client_key_pgft_idx");
        let long = index_name(&"t".repeat(40), &"c".repeat(40));
        assert_eq!(long.len(), 63);
        assert!(long.ends_with("_pgft_idx"));
    }
}
