//! Sheet lifecycle management: create, drop, list.
//!
//! Each sheet creates:
//! - An overlay table: pgsheet._overlay_{name} (entity_id, col values, formulas)
//! - A merged view: pgsheet._view_{name} (source LEFT JOIN overlay)
//! - Metadata in pgsheet._sheets and pgsheet._columns

use std::collections::{HashMap, HashSet};

use pgrx::prelude::*;

use crate::engine;
use crate::formulas;
use crate::ident;
use crate::names;
use crate::pivots;
use crate::simulation;
use crate::translate::{self, Kind, Value};

/// Create a new spreadsheet overlay on a source table.
///
/// This:
/// 1. Validates the source table exists
/// 2. Records sheet metadata
/// 3. Discovers source columns
/// 4. Creates the overlay table (initially empty — just entity_id + formula storage)
/// 5. Creates the merged view
pub fn create_sheet_impl(
    name: &str,
    source_schema: &str,
    source_table: &str,
    source_filter: Option<&str>,
) -> Result<bool, String> {
    // Check sheet doesn't already exist
    let exists = Spi::get_one_with_args::<bool>(
        "SELECT EXISTS(SELECT 1 FROM pgsheet._sheets WHERE name = $1)",
        &[name.into()],
    )
    .map_err(|e| e.to_string())?;

    if exists == Some(true) {
        return Err(format!("Sheet '{}' already exists", name));
    }

    // Validate source table exists and get its columns
    let col_query = format!(
        r#"SELECT column_name::text, data_type::text, is_nullable::text
           FROM information_schema.columns
           WHERE table_schema = '{}' AND table_name = '{}'
           ORDER BY ordinal_position"#,
        source_schema.replace('\'', "''"),
        source_table.replace('\'', "''")
    );

    let source_columns: Vec<(String, String)> = Spi::connect(|client| {
        let mut cols = Vec::new();
        let table = client.select(&col_query, None, &[])?;
        for row in table {
            let col_name: String = row.get(1)?.unwrap_or_default();
            let data_type: String = row.get(2)?.unwrap_or_default();
            cols.push((col_name, data_type));
        }
        Ok::<_, pgrx::spi::Error>(cols)
    })
    .map_err(|e| e.to_string())?;

    if source_columns.is_empty() {
        return Err(format!(
            "Source table {}.{} not found or has no columns",
            source_schema, source_table
        ));
    }

    if !source_columns.contains(&("id".to_string(), "uuid".to_string())) {
        return Err(format!(
            "Source table {}.{} needs a uuid column named id",
            source_schema, source_table
        ));
    }

    // Insert sheet metadata
    Spi::run_with_args(
        r#"INSERT INTO pgsheet._sheets (name, source_schema, source_table, source_filter)
           VALUES ($1, $2, $3, $4)"#,
        &[
            name.into(),
            source_schema.into(),
            source_table.into(),
            source_filter.map(|s| s.to_string()).into(),
        ],
    )
    .map_err(|e| e.to_string())?;

    // Record source columns in _columns table
    for (col_name, data_type) in &source_columns {
        Spi::run_with_args(
            r#"INSERT INTO pgsheet._columns
               (sheet_name, col_name, col_type, is_source, is_formula)
               VALUES ($1, $2, $3, true, false)"#,
            &[name.into(), col_name.into(), data_type.into()],
        )
        .map_err(|e| e.to_string())?;
    }

    // Create overlay table
    let overlay_table = ident::overlay_table(name);
    let overlay_sql = format!(
        r#"CREATE TABLE {} (
            entity_id uuid NOT NULL,
            col_name text NOT NULL,
            value text,
            formula text,
            evaluated text,
            refs text[],
            modified_by text DEFAULT current_setting('app.user_id', true),
            modified_at timestamptz DEFAULT now(),
            PRIMARY KEY (entity_id, col_name)
        )"#,
        overlay_table
    );
    Spi::run(&overlay_sql).map_err(|e| e.to_string())?;

    // Every change of a value or formula is recorded in _cell_changes
    Spi::run(&format!(
        "CREATE TRIGGER record_change AFTER INSERT OR UPDATE OR DELETE ON {} \
         FOR EACH ROW EXECUTE FUNCTION pgsheet._record_cell({})",
        overlay_table,
        ident::quote_literal(name)
    ))
    .map_err(|e| e.to_string())?;
    // An edited cell drops its row's stored predictions
    Spi::run(&format!(
        "CREATE TRIGGER unscored AFTER INSERT OR UPDATE OR DELETE ON {overlay_table} \
         FOR EACH ROW EXECUTE FUNCTION pgsheet._cell_unscored()"
    ))
    .map_err(|e| e.to_string())?;

    // Create snapshot table
    let snap_table = ident::snap_table(name);
    let snap_sql = format!(
        r#"CREATE TABLE {} (
            snapshot_id uuid NOT NULL,
            entity_id uuid NOT NULL,
            col_name text NOT NULL,
            value text,
            formula text,
            PRIMARY KEY (snapshot_id, entity_id, col_name)
        )"#,
        snap_table
    );
    Spi::run(&snap_sql).map_err(|e| e.to_string())?;

    // Create lock table
    let lock_table = ident::lock_table(name);
    let lock_sql = format!(
        r#"CREATE TABLE {} (
            entity_id uuid NOT NULL,
            col_name text NOT NULL,
            locked_by text NOT NULL DEFAULT current_setting('app.user_id', true),
            locked_at timestamptz DEFAULT now(),
            PRIMARY KEY (entity_id, col_name)
        )"#,
        lock_table
    );
    Spi::run(&lock_sql).map_err(|e| e.to_string())?;

    // Grant the per-sheet tables to app_user, the application role of
    // deployments that have one.
    for tbl in &[&overlay_table, &snap_table, &lock_table] {
        grant_to_app_user("SELECT, INSERT, UPDATE, DELETE", tbl)?;
    }

    // Build and create the merged view
    rebuild_merged_view(name)?;

    Ok(true)
}

/// Drop a sheet and all associated objects.
pub fn drop_sheet_impl(name: &str) -> Result<bool, String> {
    let exists = Spi::get_one_with_args::<bool>(
        "SELECT EXISTS(SELECT 1 FROM pgsheet._sheets WHERE name = $1)",
        &[name.into()],
    )
    .map_err(|e| e.to_string())?;

    if exists != Some(true) {
        return Err(format!("Sheet '{}' not found", name));
    }
    crate::governance::require_owner(name)?;

    let users = used_elsewhere(name, None)?;
    if let Some((sheet, column, _)) = users.first() {
        return Err(format!(
            "Sheet '{name}' is used by formula column '{column}' of sheet '{sheet}'; change or \
             drop that first"
        ));
    }

    // Drop all associated objects
    let view_name = ident::view_name(name);
    let overlay_table = ident::overlay_table(name);
    let audit_table = ident::audit_table(name);
    let snap_table = ident::snap_table(name);
    let lock_table = ident::lock_table(name);

    Spi::run(&format!("DROP VIEW IF EXISTS {} CASCADE", view_name)).ok();
    Spi::run(&format!("DROP TABLE IF EXISTS {} CASCADE", lock_table)).ok();
    Spi::run(&format!("DROP TABLE IF EXISTS {} CASCADE", snap_table)).ok();
    Spi::run(&format!("DROP TABLE IF EXISTS {} CASCADE", audit_table)).ok();
    Spi::run(&format!("DROP TABLE IF EXISTS {} CASCADE", overlay_table)).ok();

    // Remove metadata
    Spi::run_with_args(
        "DELETE FROM pgsheet._pivots WHERE sheet_name = $1",
        &[name.into()],
    )
    .map_err(|e| e.to_string())?;

    Spi::run_with_args(
        "DELETE FROM pgsheet._columns WHERE sheet_name = $1",
        &[name.into()],
    )
    .map_err(|e| e.to_string())?;

    Spi::run_with_args(
        "DELETE FROM pgsheet._snapshots WHERE sheet_name = $1",
        &[name.into()],
    )
    .map_err(|e| e.to_string())?;

    Spi::run_with_args(
        "DELETE FROM pgsheet._sheets WHERE name = $1",
        &[name.into()],
    )
    .map_err(|e| e.to_string())?;

    Ok(true)
}

/// A column of a sheet.
pub struct Column {
    pub name: String,
    /// Source columns: the type in the source table. Others: as declared.
    pub sql_type: String,
    pub is_source: bool,
    /// Set for formula columns.
    pub formula: Option<String>,
}

/// A sheet's definition, as needed to build queries over it.
pub struct Sheet {
    name: String,
    source_schema: String,
    source_table: String,
    source_filter: Option<String>,
    /// False only for sheets from before 0.4.0 that override source values.
    pub source_readonly: bool,
    pub columns: Vec<Column>,
    /// Runs of a simulation, see design/pg_sheet/simulation.md.
    pub runs: i32,
}

impl Sheet {
    pub fn load(name: &str) -> Result<Self, String> {
        let (source_schema, source_table, source_filter) = get_sheet_meta(name)?;
        let source_readonly = Spi::get_one_with_args::<bool>(
            "SELECT source_readonly FROM pgsheet._sheets WHERE name = $1",
            &[name.into()],
        )
        .map_err(|e| e.to_string())?
        .unwrap_or(true);

        // Source types come from the source table: _columns holds the name
        // from information_schema, which for an enum is just USER-DEFINED.
        let columns = Spi::connect(|client| {
            let table = client.select(
                r#"SELECT c.col_name, c.is_source, c.is_formula, c.formula_expr,
                          COALESCE(pg_catalog.format_type(a.atttypid, a.atttypmod), c.col_type)
                   FROM pgsheet._columns c
                   LEFT JOIN pg_catalog.pg_attribute a
                          ON c.is_source
                         AND a.attrelid = pg_catalog.to_regclass($2)
                         AND a.attname = c.col_name
                         AND NOT a.attisdropped
                   WHERE c.sheet_name = $1
                   ORDER BY c.col_name"#,
                None,
                &[
                    name.into(),
                    ident::qualified(&source_schema, &source_table).into(),
                ],
            )?;
            let mut columns = Vec::new();
            for row in table {
                let is_formula: bool = row.get(3)?.unwrap_or(false);
                let formula: Option<String> = row.get(4)?;
                columns.push(Column {
                    name: row.get(1)?.unwrap_or_default(),
                    is_source: row.get(2)?.unwrap_or(false),
                    formula: formula.filter(|_| is_formula),
                    sql_type: row.get(5)?.unwrap_or_default(),
                });
            }
            Ok::<_, pgrx::spi::Error>(columns)
        })
        .map_err(|e| e.to_string())?;

        Ok(Self {
            name: name.to_string(),
            source_schema,
            source_table,
            source_filter,
            source_readonly,
            columns,
            runs: simulation::runs_of(name),
        })
    }

    /// A sheet that does not exist yet, to try its formulas with `query`.
    pub fn draft(columns: Vec<Column>) -> Self {
        Self {
            name: String::new(),
            source_schema: String::new(),
            source_table: String::new(),
            source_filter: None,
            source_readonly: true,
            columns,
            runs: translate::DEFAULT_RUNS,
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// `None` for a draft.
    fn real_name(&self) -> Option<&str> {
        Some(self.name.as_str()).filter(|n| !n.is_empty())
    }

    /// Compile a formula: to SQL if possible, otherwise for the engine.
    /// `otherwise` is the type of the result if the formula does not tell.
    pub fn compile(
        &self,
        formula: &str,
        resolve: translate::Resolver,
        otherwise: Kind,
    ) -> Result<Value, String> {
        let expr = formulas::parse_expr(formula)?;
        translate::compile(&expr, resolve).or_else(|reason| {
            // Predictions are SQL only, and so are distributions
            if uses_predictions(formula) {
                return Err(reason);
            }
            if uses_distributions(formula, resolve) {
                return Err(
                    if reason.contains("distribution") || reason.contains("SIM") {
                        reason
                    } else {
                        format!(
                            "Excel's functions do not work on a distribution ({reason}): \
                         use SIM.MEAN, SIM.PERCENTILE or SIM.PROB_ABOVE in a column of its own"
                        )
                    },
                );
            }
            engine::compile(self.real_name(), formula, resolve, otherwise)
        })
    }

    /// A column of the sheet's query `v`, as a formula sees it. `types` are
    /// those of the formula columns, from [`Sheet::query`].
    pub fn shown(&self, name: &str, types: &[(String, &'static str)]) -> Result<Value, String> {
        if let Some(name) = names::of_column(name) {
            return names::resolve(name);
        }
        let column = self.column(name)?;
        let sql_type = match types.iter().find(|(n, _)| n == name) {
            Some((_, sql_type)) => sql_type,
            None => column.sql_type.as_str(),
        };
        let reference = format!("v.{}", ident::quote_ident(name));
        Ok(Value {
            // NULL in a formula column is an error, in any other an empty cell
            empty_is_null: column.formula.is_none(),
            ..Value::column(&reference, sql_type)
        })
    }

    /// Source columns in the order of their table.
    pub fn source_order(&self) -> Result<Vec<String>, String> {
        Spi::get_one_with_args::<Vec<String>>(
            "SELECT array_agg(attname::text ORDER BY attnum) FROM pg_catalog.pg_attribute
             WHERE attrelid = pg_catalog.to_regclass($1) AND attnum > 0 AND NOT attisdropped",
            &[ident::qualified(&self.source_schema, &self.source_table).into()],
        )
        .map(Option::unwrap_or_default)
        .map_err(|e| e.to_string())
    }

    pub fn column(&self, name: &str) -> Result<&Column, String> {
        self.columns
            .iter()
            .find(|c| c.name == name)
            .ok_or_else(|| format!("Column '{}' not found in sheet '{}'", name, self.name))
    }

    /// The column, if users may put values and formulas in its cells.
    pub fn editable_column(&self, name: &str) -> Result<&Column, String> {
        let column = self.column(name)?;
        if column.formula.is_some() {
            return Err(format!(
                "Column '{name}' is a formula column; change its formula with add_formula"
            ));
        }
        if column.is_source && self.source_readonly {
            return Err(format!(
                "Column '{}' comes from the source table and is read-only in sheet '{}'",
                name, self.name
            ));
        }
        Ok(column)
    }

    /// Names of the formula columns whose formula uses `name` directly.
    pub fn formulas_using(&self, name: &str) -> Vec<&Column> {
        self.columns
            .iter()
            .filter(|c| {
                c.formula
                    .as_deref()
                    .is_some_and(|f| column_refs(f).iter().any(|r| r == name))
            })
            .collect()
    }

    /// Whether any of `refs` is `name`, or a formula column that leads to it.
    pub fn depends_on(&self, refs: &[String], name: &str) -> bool {
        let mut todo = refs.to_vec();
        let mut seen: Vec<String> = Vec::new();
        while let Some(next) = todo.pop() {
            if next == name {
                return true;
            }
            if !seen.contains(&next) {
                let formula = self.column(&next).ok().and_then(|c| c.formula.as_deref());
                todo.extend(formula.map(column_refs).unwrap_or_default());
                seen.push(next);
            }
        }
        false
    }

    /// The columns with cells behind `refs`: formula columns are followed to
    /// the columns they use.
    pub fn cells_behind(&self, refs: &[String]) -> Vec<String> {
        let mut todo = refs.to_vec();
        let mut seen: Vec<String> = Vec::new();
        while let Some(next) = todo.pop() {
            if !seen.contains(&next) {
                let formula = self.column(&next).ok().and_then(|c| c.formula.as_deref());
                todo.extend(formula.map(column_refs).unwrap_or_default());
                seen.push(next);
            }
        }
        seen.retain(|name| self.column(name).is_ok_and(|c| c.formula.is_none()));
        seen
    }

    /// Formula columns, each after the ones it depends on.
    fn formula_order(&self) -> Result<Vec<(&Column, &str)>, String> {
        let mut pending: Vec<(&Column, &str)> = self
            .columns
            .iter()
            .filter_map(|c| c.formula.as_deref().map(|f| (c, f)))
            .collect();
        let mut ordered = Vec::with_capacity(pending.len());
        while !pending.is_empty() {
            let waiting: Vec<String> = pending.iter().map(|(c, _)| c.name.clone()).collect();
            let (ready, blocked): (Vec<_>, Vec<_>) = pending
                .into_iter()
                .partition(|(_, f)| !dependencies(f).iter().any(|r| waiting.contains(r)));
            if ready.is_empty() {
                return Err(format!(
                    "Circular reference between formula columns: {}",
                    waiting.join(", ")
                ));
            }
            ordered.extend(ready);
            pending = blocked;
        }
        Ok(ordered)
    }

    /// The source table, schema-qualified and quoted.
    pub fn source(&self) -> String {
        ident::qualified(&self.source_schema, &self.source_table)
    }

    /// The query behind the merged view, and the SQL type of each formula
    /// column.
    ///
    /// ```sql
    /// SELECT b."id", b."revenue", f0.v AS "weighted"
    /// FROM (SELECT s."id", s."revenue", (SELECT ...) AS "confidence"
    ///       FROM "sales"."deals" s WHERE ...) b
    /// CROSS JOIN LATERAL (SELECT <formula> AS v) f0
    /// ```
    ///
    /// The inner query gives every cell its shown value and its type, so that
    /// formulas see exactly what the user sees.
    pub fn query(&self) -> Result<(String, Vec<(String, &'static str)>), String> {
        let mut base = Vec::new();
        for column in self.columns.iter().filter(|c| c.formula.is_none()) {
            let cell = match Kind::of_type(&column.sql_type) {
                Kind::Dist => self.shared(&column.name, &self.cell_sql(column), "s"),
                _ => self.cell_sql(column),
            };
            base.push(format!("{cell} AS {}", ident::quote_ident(&column.name)));
        }

        // The stored predictions of each model PREDICT uses, joined once:
        // a hit is a hash join, and a query that uses no prediction drops it
        let ordered = self.formula_order()?;
        let mut scored: Vec<String> = Vec::new();
        for (_, formula) in &ordered {
            for model in crate::predict::projects_in(formula) {
                if !scored.contains(&model) {
                    scored.push(model);
                }
            }
        }
        // The source row's version, when the source is a table
        let versioned = !scored.is_empty()
            && Spi::get_one_with_args::<bool>(
                "SELECT c.relkind IN ('r', 'p', 'm') FROM pg_catalog.pg_class c
                 WHERE c.oid = pg_catalog.to_regclass($1)",
                &[ident::qualified(&self.source_schema, &self.source_table).into()],
            )
            .map_err(|e| e.to_string())?
            .unwrap_or(false);
        if versioned {
            base.push(format!(
                "{} AS {}",
                translate::row_version("s"),
                ident::quote_ident(translate::ROW_VERSION)
            ));
        }
        let joins: String = scored
            .iter()
            .enumerate()
            .map(|(i, model)| {
                format!(
                    " LEFT JOIN pgsheet._scores sc{i} ON sc{i}.model = {} AND sc{i}.row_id = b.\"id\"",
                    ident::quote_literal(model)
                )
            })
            .collect();
        let mut laterals = String::new();
        let mut results: Vec<(&str, Value)> = Vec::new();
        for (i, (column, formula)) in ordered.into_iter().enumerate() {
            let resolve = |name: &str| {
                if name == translate::ROW_VERSION {
                    return if versioned {
                        Ok(Value {
                            sql: format!("b.{}", ident::quote_ident(translate::ROW_VERSION)),
                            kind: Kind::Text,
                            empty_is_null: false,
                        })
                    } else {
                        Err("the source has no row versions".into())
                    };
                }
                if let Some(model) = name.strip_prefix(translate::SCORES) {
                    return match scored.iter().position(|m| m == model) {
                        Some(at) => Ok(Value {
                            sql: format!("sc{at}"),
                            kind: Kind::Text,
                            empty_is_null: false,
                        }),
                        None => Err(format!("no stored predictions of '{model}' here")),
                    };
                }
                if let Some(name) = names::of_column(name) {
                    return names::resolve(name);
                }
                if let Some(value) = self.simulation_input(name) {
                    return Ok(value);
                }
                if let Some((_, value)) = results.iter().find(|(n, _)| *n == name) {
                    return Ok(value.clone());
                }
                let column = self.column(name)?;
                let reference = format!("b.{}", ident::quote_ident(name));
                Ok(Value::column(&reference, &column.sql_type))
            };
            let value = self
                .compile(formula, &resolve, Kind::of_type(&column.sql_type))
                .map_err(|e| format!("Formula column '{}': {}", column.name, e))?;
            let sql = match value.kind {
                Kind::Dist => self.shared(&column.name, &value.sql, "b"),
                _ => value.sql.clone(),
            };
            laterals.push_str(&format!(" CROSS JOIN LATERAL (SELECT {sql} AS v) f{i}"));
            let result = Value {
                sql: format!("f{i}.v"),
                ..value
            };
            results.push((&column.name, result));
        }

        // id first, the rest by name
        let mut select = vec!["b.\"id\"".to_string()];
        let mut types = Vec::new();
        for column in self.columns.iter().filter(|c| c.name != "id") {
            let name = ident::quote_ident(&column.name);
            match results.iter().find(|(n, _)| *n == column.name) {
                Some((_, value)) => {
                    select.push(format!("{} AS {name}", value.output()));
                    types.push((column.name.clone(), value.kind.sql_type()));
                }
                None => select.push(format!("b.{name}")),
            }
        }

        let filter = match self.source_filter.as_deref() {
            Some(f) if !f.trim().is_empty() => format!(" WHERE ({f}\n)"),
            _ => String::new(),
        };
        let query = format!(
            "SELECT {} FROM (SELECT {} FROM {} s{filter}) b{joins}{laterals}",
            select.join(", "),
            base.join(", "),
            ident::qualified(&self.source_schema, &self.source_table),
        );
        Ok((query, types))
    }

    /// Every distribution cell is one input, drawn once per run wherever it
    /// is used: `pgprob.shared` with the sheet, column and row as its id.
    /// `row` is the alias of the query that has the row's id.
    fn shared(&self, column: &str, sql: &str, row: &str) -> String {
        let id = ident::quote_literal(&format!("{}/{column}/", self.name));
        format!("pgprob.shared({id} || {row}.\"id\"::text, {sql})")
    }

    /// The row's key and the number of runs, for summaries of distributions.
    fn simulation_input(&self, name: &str) -> Option<Value> {
        let sql = match name {
            translate::ROW_KEY => simulation::row_key_sql(&self.name, "b.\"id\""),
            translate::RUNS => self.runs.to_string(),
            _ => return None,
        };
        Some(Value {
            sql,
            kind: Kind::Text,
            empty_is_null: false,
        })
    }

    /// The shown value of a source or overlay column, in its own type.
    fn cell_sql(&self, column: &Column) -> String {
        let source = format!("s.{}", ident::quote_ident(&column.name));
        if column.is_source && (self.source_readonly || column.name == "id") {
            return source;
        }
        let stored = "COALESCE(o.evaluated, o.value)";
        let value = match column.sql_type.as_str() {
            "text" => stored.to_string(),
            // Checked when it is typed; pg_prob's input cannot be asked softly
            "pgprob.dist" => format!("({stored})::pgprob.dist"),
            // Values are checked on write, but older versions did not
            ty => format!(
                "CASE WHEN pg_catalog.pg_input_is_valid({stored}, {}) THEN {stored}::{ty} END",
                ident::quote_literal(ty)
            ),
        };
        let overlay = format!(
            "(SELECT {value} FROM {} o WHERE o.entity_id = s.\"id\" AND o.col_name = {})",
            ident::overlay_table(&self.name),
            ident::quote_literal(&column.name)
        );
        if column.is_source {
            format!("COALESCE({overlay}, {source})")
        } else {
            overlay
        }
    }
}

/// Whether a formula uses PREDICT or PREDICT.PROBA.
pub(crate) fn uses_predictions(formula: &str) -> bool {
    formulas::parse_formula(formula).is_ok_and(|parsed| {
        parsed
            .functions
            .iter()
            .any(|f| f.eq_ignore_ascii_case("PREDICT") || f.eq_ignore_ascii_case("PREDICT.PROBA"))
    })
}

/// Whether a formula uses SIM functions or a distribution column.
fn uses_distributions(formula: &str, resolve: translate::Resolver) -> bool {
    let Ok(parsed) = formulas::parse_formula(formula) else {
        return false;
    };
    parsed
        .functions
        .iter()
        .any(|f| f.to_uppercase().starts_with("SIM."))
        || column_refs(formula)
            .iter()
            .any(|c| matches!(resolve(c), Ok(v) if v.kind == Kind::Dist))
}

/// Columns a formula needs computed before it: those it refers to, and the
/// features of the models it predicts with, which PREDICT reads by name.
fn dependencies(formula: &str) -> Vec<String> {
    let mut found = column_refs(formula);
    for project in crate::predict::projects_in(formula) {
        if let Ok(project) = crate::predict::project(&project) {
            found.extend(project.features);
        }
    }
    found
}

/// Columns of its own sheet that a formula refers to. A formula that does not
/// parse has none; it is reported when it is compiled.
pub fn column_refs(formula: &str) -> Vec<String> {
    let Ok(parsed) = formulas::parse_formula(formula) else {
        return Vec::new();
    };
    let own = parsed.areas.into_iter().filter(|a| a.sheet.is_none());
    parsed
        .col_refs
        .into_iter()
        .chain(own.flat_map(|a| a.columns))
        .collect()
}

/// Columns of other sheets that a formula refers to.
fn foreign_refs(formula: &str) -> Vec<(String, String)> {
    let areas = formulas::parse_formula(formula)
        .map(|p| p.areas)
        .unwrap_or_default();
    let mut refs = Vec::new();
    for area in areas {
        if let Some(sheet) = area.sheet {
            refs.extend(area.columns.into_iter().map(|c| (sheet.clone(), c)));
        }
    }
    refs
}

/// Formula columns of other sheets that use this sheet, or one column of it:
/// their sheet, name and formula.
pub fn used_elsewhere(
    sheet: &str,
    column: Option<&str>,
) -> Result<Vec<(String, String, String)>, String> {
    let all: Vec<(String, String, String)> = Spi::connect(|client| {
        let table = client.select(
            "SELECT sheet_name, col_name, formula_expr FROM pgsheet._columns
             WHERE is_formula AND sheet_name <> $1 AND formula_expr LIKE '%{{%'
             ORDER BY 1, 2",
            None,
            &[sheet.into()],
        )?;
        let mut found = Vec::new();
        for row in table {
            if let (Some(s), Some(c), Some(f)) = (row.get(1)?, row.get(2)?, row.get(3)?) {
                found.push((s, c, f));
            }
        }
        Ok::<_, pgrx::spi::Error>(found)
    })
    .map_err(|e| e.to_string())?;
    let uses = |formula: &str| {
        let refs = foreign_refs(formula);
        refs.iter()
            .any(|(s, c)| s == sheet && column.is_none_or(|column| c == column))
    };
    Ok(all.into_iter().filter(|(_, _, f)| uses(f)).collect())
}

/// Refuse a formula column that leads back to itself through other sheets.
fn check_circles(sheet: &Sheet) -> Result<(), String> {
    let own = |s: &str, f: &str| -> Vec<(String, String)> {
        let refs = column_refs(f).into_iter().map(|c| (s.to_string(), c));
        refs.chain(foreign_refs(f)).collect()
    };
    let mut loaded: HashMap<String, Sheet> = HashMap::new();
    for column in &sheet.columns {
        let Some(formula) = &column.formula else {
            continue;
        };
        let mut todo = own(&sheet.name, formula);
        let mut seen: HashSet<(String, String)> = HashSet::new();
        while let Some(next) = todo.pop() {
            if next.0 == sheet.name && next.1 == column.name {
                return Err(format!(
                    "Circular reference: the formula of column '{}' leads back to itself",
                    column.name
                ));
            }
            if !seen.insert(next.clone()) {
                continue;
            }
            if !loaded.contains_key(&next.0) {
                loaded.insert(next.0.clone(), Sheet::load(&next.0)?);
            }
            // An unknown column is reported when the formula is compiled
            let column = loaded[&next.0].column(&next.1).ok();
            let formula = column.and_then(|c| c.formula.as_deref());
            todo.extend(formula.map(|f| own(&next.0, f)).unwrap_or_default());
        }
    }
    Ok(())
}

/// Give formula columns whose formula does not tell the type of its result
/// the type of their results. Returns whether any type changed.
pub fn settle_types(sheet_name: &str) -> Result<bool, String> {
    let sheet = Sheet::load(sheet_name)?;
    let names: Vec<(String, String)> = sheet
        .formula_order()?
        .into_iter()
        .map(|(c, f)| (c.name.clone(), f.to_string()))
        .collect();
    check_circles(&sheet)?;
    let mut changed = false;
    for (name, formula) in names {
        // Again for each column: the types of the ones before count
        let sheet = Sheet::load(sheet_name)?;
        let (_, types) = sheet.query()?;
        let resolve = |name: &str| sheet.shown(name, &types);
        let by_sql = translate::compile(&formulas::parse_expr(&formula)?, &resolve).is_ok();
        if by_sql || !engine::needs_results(&formula, &resolve) {
            continue;
        }
        let Some(kind) = engine::kind_of_results(&sheet, &formula)? else {
            continue;
        };
        if Kind::of_type(&sheet.column(&name)?.sql_type) != kind {
            store_type(sheet_name, &name, kind.sql_type())?;
            changed = true;
        }
    }
    Ok(changed)
}

fn store_type(sheet: &str, column: &str, sql_type: &str) -> Result<(), String> {
    Spi::run_with_args(
        "UPDATE pgsheet._columns SET col_type = $3
         WHERE sheet_name = $1 AND col_name = $2 AND col_type <> $3",
        &[sheet.into(), column.into(), sql_type.into()],
    )
    .map_err(|e| e.to_string())
}

/// Rebuild the merged view after column changes.
pub fn rebuild_merged_view(sheet_name: &str) -> Result<(), String> {
    sync_source_columns(sheet_name)?;
    settle_types(sheet_name)?;
    let (query, types) = Sheet::load(sheet_name)?.query()?;
    for (column, sql_type) in types {
        store_type(sheet_name, &column, sql_type)?;
    }

    // DROP first because CREATE OR REPLACE VIEW cannot add/rename columns
    let view_name = ident::view_name(sheet_name);
    Spi::run(&format!("DROP VIEW IF EXISTS {view_name} CASCADE")).map_err(|e| e.to_string())?;

    // security_invoker: the reader's own rights and row-level security apply
    // to the source table, not those of whoever created the sheet.
    Spi::run(&format!(
        "CREATE VIEW {view_name} WITH (security_invoker = true) AS {query}"
    ))
    .map_err(|e| format!("Failed to create merged view: {}", e))?;

    // Re-grant SELECT to app_user after view recreation
    grant_to_app_user("SELECT", &view_name)?;
    crate::predict::remember(sheet_name)?;
    crate::models::check_states(sheet_name)?;
    pivots::rebuild_views(sheet_name)
}

/// Make the sheet's source columns the source table's columns as they are now.
///
/// They are recorded when the sheet is made, so a column dropped from the table
/// later (or renamed: dropped under one name, added under another) stayed in
/// the sheet and its merged view could no longer be built, and one added never
/// appeared. Input and formula columns are left alone, also when a new source
/// column has the same name: their cells are what people typed.
fn sync_source_columns(sheet_name: &str) -> Result<(), String> {
    let source = Spi::get_one_with_args::<String>(
        "SELECT pg_catalog.quote_ident(source_schema) || '.' || pg_catalog.quote_ident(source_table)
           FROM pgsheet._sheets WHERE name = $1",
        &[sheet_name.into()],
    )
    .map_err(|e| e.to_string())?
    .ok_or_else(|| format!("Sheet '{}' not found", sheet_name))?;
    let exists = Spi::get_one_with_args::<bool>(
        "SELECT pg_catalog.to_regclass($1) IS NOT NULL",
        &[source.as_str().into()],
    )
    .map_err(|e| e.to_string())?
    .unwrap_or(false);
    if !exists {
        return Err(format!(
            "The source table {} of sheet '{}' no longer exists",
            source, sheet_name
        ));
    }
    Spi::run_with_args(
        "DELETE FROM pgsheet._columns c
          WHERE c.sheet_name = $1 AND c.is_source
            AND NOT EXISTS (
                SELECT 1 FROM pg_catalog.pg_attribute a
                 WHERE a.attrelid = pg_catalog.to_regclass($2)
                   AND a.attname = c.col_name AND a.attnum > 0 AND NOT a.attisdropped)",
        &[sheet_name.into(), source.as_str().into()],
    )
    .map_err(|e| e.to_string())?;
    Spi::run_with_args(
        "INSERT INTO pgsheet._columns (sheet_name, col_name, col_type, is_source, is_formula)
         SELECT $1, a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod), true, false
           FROM pg_catalog.pg_attribute a
          WHERE a.attrelid = pg_catalog.to_regclass($2) AND a.attnum > 0 AND NOT a.attisdropped
         ORDER BY a.attnum
         ON CONFLICT (sheet_name, col_name) DO NOTHING",
        &[sheet_name.into(), source.as_str().into()],
    )
    .map_err(|e| e.to_string())?;
    Ok(())
}

/// GRANT `privileges` ON `object` TO app_user, if that role exists.
///
/// A failing GRANT raises an ERROR that aborts the calling transaction —
/// discarding the `Result` does not survive it — so a database without an
/// app_user role must skip the statement rather than attempt it.
pub fn grant_to_app_user(privileges: &str, object: &str) -> Result<(), String> {
    let has_role = Spi::get_one::<bool>(
        "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'app_user')",
    )
    .map_err(|e| e.to_string())?
    .unwrap_or(false);
    if has_role {
        Spi::run(&format!("GRANT {} ON {} TO app_user", privileges, object))
            .map_err(|e| e.to_string())?;
    }
    Ok(())
}

/// Get sheet metadata for view rebuilding.
pub fn get_sheet_meta(name: &str) -> Result<(String, String, Option<String>), String> {
    let result: (String, String, Option<String>) = Spi::connect(|client| {
        let mut table = client.select(
            "SELECT source_schema, source_table, source_filter FROM pgsheet._sheets WHERE name = $1",
            None,
            &[name.into()],
        )?;
        if let Some(row) = table.next() {
            let schema: String = row.get(1)?.unwrap_or_default();
            let tbl: String = row.get(2)?.unwrap_or_default();
            let filter: Option<String> = row.get(3)?;
            return Ok((schema, tbl, filter));
        }
        Err(pgrx::spi::Error::InvalidPosition)
    })
    .map_err(|_| format!("Sheet '{}' not found", name))?;

    Ok(result)
}
