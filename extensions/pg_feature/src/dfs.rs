//! Deep Feature Synthesis (DFS) implementation
//!
//! The core algorithm for automated feature generation from relational data.
//! Generates features by traversing relationships and applying primitives.
//! Generation itself (`generate_features`) is pure: it works on a
//! `SchemaInfo` snapshot loaded up front.

use crate::interesting_values::pinned_values;
use crate::primitives::{
    geo_primitive, get_primitives_by_name, is_applicable, is_numeric, Input, Prim,
};
use crate::primitives::{STACKABLE_OUTER, STACKABLE_OVER_TRANSFORM};
use crate::relationships::{get_all_relationships, Relationship};
use crate::schema::{
    get_primary_key_columns, get_table_columns, parse_column_ref, parse_table_ref,
    quote_identifier, ColumnInfo, PgType, TableRef,
};
use crate::spatial::{get_all_spatial_relationships, is_geo, radius_suffix, SpatialRelationship};
use crate::sql_gen::{CutoffSpec, IfExists, SqlGenerator};
use crate::time_indexes::get_time_index;
use crate::{get_max_features, PgFeatureError};
use pgrx::datum::TimestampWithTimeZone;
use pgrx::prelude::*;
use std::collections::{HashMap, HashSet};

/// PostgreSQL's identifier length limit (NAMEDATALEN - 1)
const MAX_IDENTIFIER_BYTES: usize = 63;

/// A column with more distinct values than this is not categorical, so it has
/// no interesting values
const MAX_CATEGORICAL_CARDINALITY: i64 = 100;

/// Escape a string literal for use in SQL
fn escape_literal(s: &str) -> String {
    s.replace('\'', "''")
}

/// A generated feature specification
#[derive(Debug, Clone)]
pub struct FeatureSpec {
    /// Name of the feature (e.g., "orders_COUNT", "orders_SUM_amount")
    pub name: String,
    /// The primitive applied last (the outer one at depth 2)
    pub primitive: Prim,
    /// The grandchild-level primitive of a depth-2 feature
    pub inner: Option<Prim>,
    /// Table the base column lives in
    pub source_table: TableRef,
    /// Base column (the key column for row counts, the time index for time primitives)
    pub source_column: String,
    /// Relationships from the target down to `source_table`; empty for transforms
    pub path: Vec<Relationship>,
    /// Depth at which this feature was generated
    pub depth: i32,
    /// Human-readable description
    pub description: String,
    /// Rolling window interval (e.g., "30 days", "90 days") - None means all-time
    pub window: Option<String>,
    /// Only child rows where a categorical column has this value (conditional aggregation)
    pub condition: Option<Condition>,
    /// A window ratio: indices of the (short-window, long-window) features it divides
    pub ratio: Option<(usize, usize)>,
    /// An aggregated transform: the transform applied to the child column first
    pub transform: Option<Prim>,
    /// A parent feature: the relationship `parent ← target` it goes up by. `path`
    /// then starts at the parent (`parent ← sibling`), empty for parent transforms
    pub up: Option<Relationship>,
    /// A novelty count: rows whose value in this target column equals this row's
    pub same: Option<String>,
    /// A deviation of the target column `source_column` from a parent's history:
    /// indices of the (mean, std) features; no std = `c / mean`, else a z-score
    pub deviation: Option<(usize, Option<usize>)>,
    /// A geographic feature
    pub geo: Option<Geo>,
}

/// What a geographic feature measures. `geography` flags say whether a side's
/// column is `geography` (else `geometry`, transformed to geography)
#[derive(Debug, Clone, PartialEq)]
pub enum Geo {
    /// An aggregation (`primitive`, `source_column`) of the rows of `rel.other`
    /// within `rel.radius` of the target row; flags: (target column, other column)
    Within {
        rel: SpatialRelationship,
        geography: (bool, bool),
    },
    /// Meters to the nearest row of `rel.other`
    Nearest {
        rel: SpatialRelationship,
        geography: (bool, bool),
    },
    /// Meters from the target column `column` to the parent's `source_column`
    Distance {
        column: String,
        geography: (bool, bool),
    },
    /// Meters (or meters per second, `speed`) from the previous row under the
    /// same parent (`path[0]`), through the target column `column`
    Prev {
        column: String,
        geography: bool,
        speed: bool,
    },
}

/// `child.{column} = '{value}'`: the rows a conditional aggregation sees
#[derive(Debug, Clone, PartialEq)]
pub struct Condition {
    pub column: String,
    pub value: String,
}

impl FeatureSpec {
    /// "aggregation" or "transform"
    pub fn feature_type(&self) -> &'static str {
        let spatial = matches!(self.geo, Some(Geo::Within { .. } | Geo::Nearest { .. }));
        if self.path.is_empty() && !spatial {
            "transform"
        } else {
            "aggregation"
        }
    }

    /// Primitive as stored in the catalog: `mean(sum)` for stacked features,
    /// `ratio(sum)` for window ratios
    pub fn primitive_label(&self) -> String {
        match (self.inner.or(self.transform), self.ratio) {
            (Some(inner), _) => format!("{}({})", self.primitive.name(), inner.name()),
            (None, Some(_)) => format!("ratio({})", self.primitive.name()),
            (None, None) => self.primitive.name().to_string(),
        }
    }
}

/// Columns, keys and time indexes of the tables DFS touches
#[derive(Debug, Default)]
pub struct SchemaInfo {
    pub columns: HashMap<TableRef, Vec<ColumnInfo>>,
    pub primary_keys: HashMap<TableRef, Vec<String>>,
    pub time_indexes: HashMap<TableRef, String>,
    /// `known_after` delays (interval text) of time-indexed tables that have one
    pub known_after: HashMap<TableRef, String>,
    /// Interesting values per child table: (column, values), in column order
    pub interesting_values: HashMap<TableRef, Vec<(String, Vec<String>)>>,
    /// Columns no primitive reads (`ignore_columns`)
    pub ignored: HashSet<(TableRef, String)>,
}

impl SchemaInfo {
    fn columns(&self, table: &TableRef) -> Result<&[ColumnInfo], PgFeatureError> {
        self.columns
            .get(table)
            .map(Vec::as_slice)
            .ok_or_else(|| PgFeatureError::TableNotFound(table.qualified_name()))
    }

    fn is_ignored(&self, table: &TableRef, column: &str) -> bool {
        self.ignored.contains(&(table.clone(), column.to_string()))
    }

    /// Columns no primitive reads: the keys, plus the ignored columns
    fn excluded_columns(&self, table: &TableRef, rels: &[Relationship]) -> HashSet<String> {
        let mut out = self.key_columns(table, rels);
        out.extend(
            self.ignored
                .iter()
                .filter(|(t, _)| t == table)
                .map(|(_, c)| c.clone()),
        );
        out
    }

    /// Columns that identify rows rather than describe them: the primary key
    /// and both sides of every relationship touching the table
    fn key_columns(&self, table: &TableRef, rels: &[Relationship]) -> HashSet<String> {
        let mut keys: HashSet<String> = self
            .primary_keys
            .get(table)
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .collect();
        for r in rels {
            if &r.child == table {
                keys.insert(r.child_column.clone());
            }
            if &r.parent == table {
                keys.insert(r.parent_column.clone());
            }
        }
        keys
    }
}

/// Result of feature synthesis
#[derive(Debug)]
pub struct SynthesisResult {
    pub project_name: String,
    pub feature_count: i32,
    pub row_count: i64,
    pub output_name: String,
}

/// What `synthesize_features` was called with, defaults resolved: stored with
/// the matrix (`feature_matrices.params`) so `build_matrix` can generate the
/// same features again
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub(crate) struct SynthParams {
    pub project_name: String,
    pub target_table: String,
    pub target_id: String,
    /// ISO 8601
    pub cutoff_time: Option<String>,
    pub cutoff_times_table: Option<String>,
    pub cutoff_time_column: String,
    pub cutoff_interval: Option<String>,
    pub windows: Option<Vec<String>>,
    pub tables: Option<Vec<String>>,
    pub agg_primitives: Vec<String>,
    pub trans_primitives: Vec<String>,
    pub where_primitives: Vec<String>,
    pub max_interesting_values: i32,
    pub window_ratios: bool,
    pub prune: bool,
    pub ignore_columns: Vec<String>,
    pub agg_trans_primitives: Vec<String>,
    pub parents: bool,
    pub novelty_columns: Vec<String>,
    pub deviations: bool,
    pub same_columns: Vec<String>,
    pub max_depth: i32,
    pub output_name: String,
}

/// The features of a project and what their SQL needs
pub(crate) struct Plan {
    pub target: TableRef,
    pub target_id: String,
    /// Every cutoff is its row's own time (`SqlGenerator::event_time_tick`)
    pub event_time_tick: Option<&'static str>,
    pub output: TableRef,
    pub features: Vec<FeatureSpec>,
    pub schema: SchemaInfo,
    pub cutoff: CutoffSpec,
    /// The cutoffs table the matrix reads, if any (auto cutoffs: pgft's)
    pub cutoffs_table: Option<String>,
}

impl Plan {
    pub fn generator(&self) -> SqlGenerator<'_> {
        SqlGenerator {
            target: &self.target,
            target_id: &self.target_id,
            features: &self.features,
            time_indexes: &self.schema.time_indexes,
            known_after: &self.schema.known_after,
            event_time_tick: self.event_time_tick,
            running_tables: None,
            restrict_running: false,
            duckdb: false,
        }
    }

    pub fn per_entity(&self) -> bool {
        matches!(self.cutoff, CutoffSpec::PerEntity { .. })
    }
}

/// Validate the parameters and generate the features. `make_cutoffs`: create
/// the auto-cutoff table (`synthesize_features`) rather than read the one it
/// made (`build_matrix`).
pub(crate) fn plan(p: &SynthParams, make_cutoffs: bool) -> Result<Plan, PgFeatureError> {
    let target_ref = parse_table_ref(&p.target_table)?;
    let output_ref = parse_table_ref(&p.output_name)?;

    let agg_prims = get_primitives_by_name(&p.agg_primitives, true)
        .map_err(PgFeatureError::InvalidParameter)?;
    let trans_prims = get_primitives_by_name(&p.trans_primitives, false)
        .map_err(PgFeatureError::InvalidParameter)?;
    let agg_trans_prims = get_primitives_by_name(&p.agg_trans_primitives, false)
        .map_err(|e| PgFeatureError::InvalidParameter(format!("agg_trans_primitives: {}", e)))?;
    let where_prims = get_primitives_by_name(&p.where_primitives, true)
        .map_err(|e| PgFeatureError::InvalidParameter(format!("where_primitives: {}", e)))?;
    if p.max_interesting_values < 0 {
        return Err(PgFeatureError::InvalidParameter(format!(
            "max_interesting_values must not be negative, got {}",
            p.max_interesting_values
        )));
    }

    check_cutoff_modes(
        p.cutoff_time.is_some(),
        p.cutoff_times_table.is_some(),
        p.cutoff_interval.is_some(),
    )?;
    if let Some(interval) = p.cutoff_interval.as_deref() {
        if !is_positive_interval(interval)? {
            return Err(PgFeatureError::InvalidParameter(format!(
                "cutoff_interval must be a positive interval, got '{}'",
                interval
            )));
        }
    }
    for window in p.windows.as_deref().unwrap_or(&[]) {
        if !is_positive_interval(window)? {
            return Err(PgFeatureError::InvalidParameter(format!(
                "window '{}' is not a positive interval",
                window
            )));
        }
    }

    let relationships =
        filter_relationships(&target_ref, get_all_relationships()?, p.tables.as_deref())?;
    let spatial = filter_spatial(
        &target_ref,
        get_all_spatial_relationships()?,
        p.tables.as_deref(),
    )?;

    let mut schema = load_schema(&target_ref, &relationships, &spatial, p.parents)?;
    for entry in &p.ignore_columns {
        let (table, column) = parse_column_ref(entry)
            .map_err(|e| PgFeatureError::InvalidParameter(format!("ignore_columns: {}", e)))?;
        let known = match schema.columns.get(&table) {
            Some(cols) => cols.iter().any(|c| c.name == column),
            None => get_table_columns(&table)?.iter().any(|c| c.name == column),
        };
        if !known {
            return Err(PgFeatureError::InvalidParameter(format!(
                "ignore_columns: {} has no column {}",
                table.qualified_name(),
                column
            )));
        }
        schema.ignored.insert((table, column));
    }
    if !p.parents && (p.deviations || !p.novelty_columns.is_empty()) {
        return Err(PgFeatureError::InvalidParameter(
            "novelty_columns and deviations need parents => true".to_string(),
        ));
    }
    for column in &p.novelty_columns {
        require_column(&target_ref, schema.columns(&target_ref)?, column)
            .map_err(|e| PgFeatureError::InvalidParameter(format!("novelty_columns: {}", e)))?;
        if schema.is_ignored(&target_ref, column) {
            return Err(PgFeatureError::InvalidParameter(format!(
                "novelty_columns: {} is in ignore_columns",
                column
            )));
        }
    }
    for column in &p.same_columns {
        require_column(&target_ref, schema.columns(&target_ref)?, column)
            .map_err(|e| PgFeatureError::InvalidParameter(format!("same_columns: {}", e)))?;
        if schema.is_ignored(&target_ref, column) {
            return Err(PgFeatureError::InvalidParameter(format!(
                "same_columns: {} is in ignore_columns",
                column
            )));
        }
    }
    if !where_prims.is_empty() {
        load_interesting_values(
            &mut schema,
            &target_ref,
            &relationships,
            p.max_interesting_values,
            p.parents,
        )?;
    }
    require_column(&target_ref, schema.columns(&target_ref)?, &p.target_id)?;

    // Build cutoff specification
    let mut cutoffs_table_used = p.cutoff_times_table.clone();
    let cutoff_spec = if let Some(cutoff_table) = p.cutoff_times_table.as_deref() {
        let table = parse_table_ref(cutoff_table)?;
        let columns = get_table_columns(&table)?;
        require_column(&table, &columns, &p.target_id)?;
        require_column(&table, &columns, &p.cutoff_time_column)?;
        CutoffSpec::PerEntity {
            table,
            id_column: p.target_id.clone(),
            time_column: p.cutoff_time_column.clone(),
            filter: None,
        }
    } else if let Some(interval) = p.cutoff_interval.as_deref() {
        // Kept after the build: the matrix reads from it, and build_matrix
        // rebuilds from it
        let table = TableRef::new("pgft", &format!("_cutoffs_{}", p.project_name));
        if make_cutoffs {
            generate_auto_cutoffs(
                &target_ref,
                &p.target_id,
                interval,
                &relationships,
                &schema.time_indexes,
                &table,
            )?;
        } else if !relation_exists(&table)? {
            return Err(PgFeatureError::InvalidParameter(format!(
                "the cutoffs {} made by synthesize_features are gone: run it again",
                table.qualified_name()
            )));
        }
        cutoffs_table_used = Some(table.qualified_name());
        CutoffSpec::PerEntity {
            table,
            id_column: p.target_id.clone(),
            time_column: "cutoff_time".to_string(),
            filter: None,
        }
    } else if let Some(cutoff) = p.cutoff_time.as_deref() {
        CutoffSpec::Single(format!("'{}'::timestamptz", escape_literal(cutoff)))
    } else {
        CutoffSpec::None
    };

    let pairs = if p.window_ratios {
        ratio_pairs(&sort_windows(p.windows.as_deref().unwrap_or(&[]))?)
    } else {
        Vec::new()
    };
    let features = generate_features(
        &target_ref,
        &p.target_id,
        &relationships,
        &schema,
        &GenOptions {
            agg: &agg_prims,
            trans: &trans_prims,
            wheres: &where_prims,
            max_depth: p.max_depth,
            windows: p.windows.as_deref().unwrap_or(&[]),
            ratio_pairs: &pairs,
            agg_trans: &agg_trans_prims,
            parents: p.parents,
            novelty: &p.novelty_columns,
            deviations: p.deviations,
            spatial: &spatial,
            same: &p.same_columns,
        },
    )?;

    let max_features = get_max_features();
    if features.len() > max_features as usize {
        return Err(PgFeatureError::FeatureGenError(format!(
            "Generated {} features, exceeds maximum of {}. Reduce max_depth or primitives.",
            features.len(),
            max_features
        )));
    }

    let event_time_tick = event_time_tick(&target_ref, &p.target_id, &schema, &cutoff_spec)?;
    Ok(Plan {
        target: target_ref,
        target_id: p.target_id.clone(),
        event_time_tick,
        output: output_ref,
        features,
        schema,
        cutoff: cutoff_spec,
        cutoffs_table: cutoffs_table_used,
    })
}

/// Whether every cutoff is its target row's own time index (one cutoff per
/// row, equal to it), so all-time parent aggregations can run as window
/// aggregates: then the time index's smallest step. `None` when running
/// aggregations are off, or the cutoffs are anything else.
fn event_time_tick(
    target: &TableRef,
    target_id: &str,
    schema: &SchemaInfo,
    cutoff: &CutoffSpec,
) -> Result<Option<&'static str>, PgFeatureError> {
    let CutoffSpec::PerEntity {
        table,
        id_column,
        time_column,
        ..
    } = cutoff
    else {
        return Ok(None);
    };
    let Some(tc) = schema.time_indexes.get(target) else {
        return Ok(None);
    };
    if !crate::running_aggregates_enabled() {
        return Ok(None);
    }
    let tick = match schema
        .columns(target)?
        .iter()
        .find(|c| &c.name == tc)
        .map(|c| c.pg_type)
    {
        Some(PgType::Date) => "1 day",
        Some(PgType::Timestamp) => "1 microsecond",
        _ => return Ok(None),
    };
    let (ct_id, ct_time, t_id, t_time) = (
        quote_identifier(id_column),
        quote_identifier(time_column),
        quote_identifier(target_id),
        quote_identifier(tc),
    );
    let events = Spi::get_one::<bool>(&format!(
        "SELECT NOT EXISTS (SELECT 1 FROM {ct} ct LEFT JOIN {t} t ON t.{t_id} = ct.{ct_id}
                            WHERE ct.{ct_time} IS DISTINCT FROM t.{t_time}::timestamptz)
            AND NOT EXISTS (SELECT 1 FROM {ct} GROUP BY {ct_id} HAVING COUNT(*) > 1)",
        ct = table.sql_identifier(),
        t = target.sql_identifier(),
    ))?
    .unwrap_or(false);
    Ok(events.then_some(tick))
}

/// Main entry point for feature synthesis: define the features, create the
/// (empty) matrix table, its views and catalog rows, and unless `build` is
/// false fill the matrix in this transaction
pub(crate) fn synthesize_features_impl(
    p: &SynthParams,
    if_exists: &str,
    build: bool,
) -> Result<SynthesisResult, PgFeatureError> {
    let output_ref = parse_table_ref(&p.output_name)?;
    let exists_behavior = IfExists::from_str(if_exists).ok_or_else(|| {
        PgFeatureError::InvalidParameter(format!("Invalid if_exists: {}", if_exists))
    })?;
    if exists_behavior == IfExists::Error && relation_exists(&output_ref)? {
        return Err(PgFeatureError::InvalidParameter(format!(
            "{} already exists (use if_exists => 'replace')",
            output_ref.qualified_name()
        )));
    }

    let plan = plan(p, true)?;
    for statement in missing_indexes(&plan)? {
        pgrx::notice!(
            "pg_feature: no index on a parent key the features read: per-row subqueries \
             (and the _live view) scan the whole table for every row; {}",
            statement
        );
    }
    drop_output(&plan.output)?;
    // A build of the project's previous definition means nothing now
    Spi::run_with_args(
        "DELETE FROM pgft.build_jobs WHERE project_name = $1",
        &[p.project_name.as_str().into()],
    )?;
    Spi::run(&format!(
        "DROP TABLE IF EXISTS {}",
        TableRef::new("pgft", &format!("_work_{}", p.project_name)).sql_identifier()
    ))?;
    crate::build::drop_running_tables(&p.project_name)?;
    let generator = plan.generator();
    Spi::run(&generator.create_matrix_sql(&plan.output, &plan.cutoff))?;
    if plan.per_entity() {
        create_views(&plan)?;
    }
    store_feature_definitions(&p.project_name, &plan.features)?;
    store_feature_matrix_metadata(p, &plan, plan.features.len() as i32, 0)?;

    let (row_count, feature_count) = if build {
        crate::build::build_in_transaction(&p.project_name)?
    } else {
        (0, plan.features.len() as i32)
    };
    Ok(SynthesisResult {
        project_name: p.project_name.clone(),
        feature_count,
        row_count,
        output_name: output_ref.qualified_name(),
    })
}

/// `{output}_train` and `{output}_live`, (re)created for the plan's features
pub(crate) fn create_views(plan: &Plan) -> Result<(), PgFeatureError> {
    drop_views(&plan.output)?;
    let generator = plan.generator();
    Spi::run(&generator.train_view_sql(&plan.output))?;
    Spi::run(&generator.live_view_sql(&plan.output))?;
    Ok(())
}

pub(crate) fn drop_views(output: &TableRef) -> Result<(), PgFeatureError> {
    for suffix in ["_train", "_live"] {
        Spi::run(&format!(
            "DROP VIEW IF EXISTS {}.{}",
            quote_identifier(&output.schema),
            quote_identifier(&format!("{}{}", output.name, suffix))
        ))?;
    }
    Ok(())
}

/// Drop the output, whatever kind it is (a table; a materialized view made by
/// 0.5.0 or earlier; a view), with whatever depends on it
fn drop_output(output: &TableRef) -> Result<(), PgFeatureError> {
    let kind = Spi::get_one_with_args::<String>(
        "SELECT (SELECT c.relkind::text FROM pg_class c WHERE c.oid = to_regclass($1))",
        &[output.sql_identifier().into()],
    )?;
    let keyword = match kind.as_deref() {
        None => return Ok(()),
        Some("r") | Some("p") => "TABLE",
        Some("m") => "MATERIALIZED VIEW",
        Some("v") => "VIEW",
        Some(other) => {
            return Err(PgFeatureError::InvalidParameter(format!(
                "{} exists and is not a table or view (relkind {})",
                output.qualified_name(),
                other
            )))
        }
    };
    Spi::run(&format!(
        "DROP {} {} CASCADE",
        keyword,
        output.sql_identifier()
    ))?;
    Ok(())
}

/// Windows sorted by length; equal lengths keep their given order
fn sort_windows(windows: &[String]) -> Result<Vec<String>, PgFeatureError> {
    if windows.len() < 2 {
        return Ok(windows.to_vec());
    }
    Ok(Spi::get_one_with_args::<Vec<String>>(
        "SELECT array_agg(w ORDER BY w::interval, n) FROM unnest($1::text[]) WITH ORDINALITY u(w, n)",
        &[windows.to_vec().into()],
    )?
    .unwrap_or_default())
}

/// Features per statistics query (each takes two target-list entries)
const STATS_CHUNK: usize = 400;

/// Per feature, over every matrix row: distinct values counting NULL as one,
/// and an order-independent hash of (row, value) pairs, so two features hash
/// alike iff (barring collisions) they agree on every row
pub(crate) fn matrix_stats(
    output: &TableRef,
    target_id: &str,
    has_cutoff: bool,
    features: &[FeatureSpec],
) -> Result<Vec<(i64, i64)>, PgFeatureError> {
    let row_key = if has_cutoff {
        format!("{}::text, cutoff_time::text", quote_identifier(target_id))
    } else {
        format!("{}::text", quote_identifier(target_id))
    };
    let mut stats = Vec::with_capacity(features.len());
    for chunk in features.chunks(STATS_CHUNK) {
        let cols: Vec<String> = chunk
            .iter()
            .map(|f| {
                let c = quote_identifier(&f.name);
                format!(
                    "COUNT(DISTINCT {c}) + MAX(({c} IS NULL)::int), \
                     COALESCE(bit_xor(hashtextextended(concat_ws(chr(31), {row_key}, \
                     COALESCE({c}::text, chr(30))), 0)), 0)"
                )
            })
            .collect();
        let sql = format!(
            "SELECT {} FROM {}",
            cols.join(",\n"),
            output.sql_identifier()
        );
        Spi::connect(|client| {
            let row = client.select(&sql, Some(1), &[])?.first();
            for i in 0..chunk.len() {
                let distinct: i64 = row.get(2 * i + 1)?.unwrap_or(0);
                let hash: i64 = row.get(2 * i + 2)?.unwrap_or(0);
                stats.push((distinct, hash));
            }
            Ok::<_, pgrx::spi::Error>(())
        })?;
    }
    Ok(stats)
}

/// Only one way of choosing cutoffs may be given
fn check_cutoff_modes(single: bool, table: bool, interval: bool) -> Result<(), PgFeatureError> {
    if [single, table, interval].iter().filter(|m| **m).count() > 1 {
        return Err(PgFeatureError::InvalidParameter(
            "pass only one of cutoff_time, cutoff_times_table and cutoff_interval".to_string(),
        ));
    }
    Ok(())
}

/// Keep the relationships among the target and the listed tables; the target is
/// always included, so `tables` only needs to name the related tables
fn filter_relationships(
    target: &TableRef,
    relationships: Vec<Relationship>,
    tables: Option<&[String]>,
) -> Result<Vec<Relationship>, PgFeatureError> {
    let Some(tables) = tables else {
        return Ok(relationships);
    };
    let mut included = vec![target.clone()];
    for t in tables {
        included.push(parse_table_ref(t)?);
    }
    Ok(relationships
        .into_iter()
        .filter(|r| included.contains(&r.parent) && included.contains(&r.child))
        .collect())
}

/// The target's spatial relationships whose other table is the target or
/// listed in `tables` (all of them without `tables`)
fn filter_spatial(
    target: &TableRef,
    spatial: Vec<SpatialRelationship>,
    tables: Option<&[String]>,
) -> Result<Vec<SpatialRelationship>, PgFeatureError> {
    let mut included = vec![target.clone()];
    if let Some(tables) = tables {
        for t in tables {
            included.push(parse_table_ref(t)?);
        }
    }
    Ok(spatial
        .into_iter()
        .filter(|s| &s.table == target && (tables.is_none() || included.contains(&s.other)))
        .collect())
}

/// Whether `value` is an interval greater than zero; a value that is not an
/// interval at all raises PostgreSQL's own input error
fn is_positive_interval(value: &str) -> Result<bool, PgFeatureError> {
    Ok(
        Spi::get_one_with_args::<bool>("SELECT $1::interval > interval '0'", &[value.into()])?
            .unwrap_or(false),
    )
}

fn require_column(
    table: &TableRef,
    columns: &[ColumnInfo],
    column: &str,
) -> Result<(), PgFeatureError> {
    if columns.iter().any(|c| c.name == column) {
        Ok(())
    } else {
        Err(PgFeatureError::ColumnNotFound(
            table.qualified_name(),
            column.to_string(),
        ))
    }
}

/// `CREATE INDEX` statements for the child tables the features read through a
/// parent key that no index leads with: `(key, time index)` when the table
/// has one. A per-row subquery (and `_live`) finds a parent's rows by that key
pub(crate) fn missing_indexes(plan: &Plan) -> Result<Vec<String>, PgFeatureError> {
    let mut seen: Vec<(TableRef, String)> = Vec::new();
    for f in &plan.features {
        for r in f.path.iter().chain(f.up.iter()) {
            let key = (r.child.clone(), r.child_column.clone());
            if !seen.contains(&key) {
                seen.push(key);
            }
        }
    }
    let mut statements = Vec::new();
    for (table, column) in seen {
        let indexed = Spi::get_one_with_args::<bool>(
            "SELECT EXISTS (SELECT 1 FROM pg_index i
                            JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0]
                            WHERE i.indrelid = to_regclass($1) AND a.attname = $2)",
            &[table.sql_identifier().into(), column.as_str().into()],
        )?
        .unwrap_or(true);
        if !indexed {
            let mut cols = vec![quote_identifier(&column)];
            if let Some(tc) = plan.schema.time_indexes.get(&table) {
                cols.push(quote_identifier(tc));
            }
            statements.push(format!(
                "CREATE INDEX ON {} ({})",
                table.sql_identifier(),
                cols.join(", ")
            ));
        }
    }
    Ok(statements)
}

pub(crate) fn relation_exists(table: &TableRef) -> Result<bool, PgFeatureError> {
    Ok(Spi::get_one_with_args::<bool>(
        "SELECT to_regclass($1) IS NOT NULL",
        &[table.sql_identifier().into()],
    )?
    .unwrap_or(false))
}

/// Load columns, primary keys and time indexes for the target, its children
/// and its grandchildren
fn load_schema(
    target: &TableRef,
    relationships: &[Relationship],
    spatial: &[SpatialRelationship],
    parents: bool,
) -> Result<SchemaInfo, PgFeatureError> {
    let mut tables = vec![target.clone()];
    tables.extend(spatial.iter().map(|s| s.other.clone()));
    for rel in relationships.iter().filter(|r| &r.parent == target) {
        tables.push(rel.child.clone());
        for gc in relationships.iter().filter(|r| r.parent == rel.child) {
            tables.push(gc.child.clone());
        }
    }
    if parents {
        for up in relationships.iter().filter(|r| &r.child == target) {
            tables.push(up.parent.clone());
            for sib in relationships.iter().filter(|r| r.parent == up.parent) {
                tables.push(sib.child.clone());
            }
        }
    }

    let mut schema = SchemaInfo::default();
    for table in tables {
        if schema.columns.contains_key(&table) {
            continue;
        }
        schema
            .columns
            .insert(table.clone(), get_table_columns(&table)?);
        schema
            .primary_keys
            .insert(table.clone(), get_primary_key_columns(&table)?);
        if let Some((tc, known_after)) = get_time_index(&table)? {
            if let Some(delay) = known_after {
                schema.known_after.insert(table.clone(), delay);
            }
            schema.time_indexes.insert(table, tc);
        }
    }
    Ok(schema)
}

/// Interesting values of each direct child's columns, in column order: the
/// pinned ones, and for unpinned columns (with `max_values > 0`) discovered
/// ones — non-key `text` columns with 2..=MAX_CATEGORICAL_CARDINALITY distinct
/// values, their `max_values` most frequent values, from the whole table (no
/// cutoff). Ignored columns have none.
fn load_interesting_values(
    schema: &mut SchemaInfo,
    target: &TableRef,
    relationships: &[Relationship],
    max_values: i32,
    parents: bool,
) -> Result<(), PgFeatureError> {
    // The target's children, and with parents its parents' children on the same key
    let mut scan: Vec<&Relationship> = relationships
        .iter()
        .filter(|r| &r.parent == target)
        .collect();
    if parents {
        for up in relationships.iter().filter(|r| &r.child == target) {
            scan.extend(
                relationships
                    .iter()
                    .filter(|r| r.parent == up.parent && r.parent_column == up.parent_column),
            );
        }
    }
    for rel in scan {
        if schema.interesting_values.contains_key(&rel.child) {
            continue;
        }
        let keys = schema.excluded_columns(&rel.child, relationships);
        let mut pinned = pinned_values(&rel.child)?;
        let mut found = Vec::new();
        for column in schema.columns(&rel.child)? {
            if schema.is_ignored(&rel.child, &column.name) {
                continue;
            }
            if let Some(values) = pinned.remove(&column.name) {
                found.push((column.name.clone(), values));
                continue;
            }
            if max_values <= 0 || column.pg_type != PgType::Text || keys.contains(&column.name) {
                continue;
            }
            let values = interesting_values_of(&rel.child, &column.name, max_values)?;
            if !values.is_empty() {
                found.push((column.name.clone(), values));
            }
        }
        schema.interesting_values.insert(rel.child.clone(), found);
    }
    Ok(())
}

fn interesting_values_of(
    table: &TableRef,
    column: &str,
    max_values: i32,
) -> Result<Vec<String>, PgFeatureError> {
    let col = quote_identifier(column);
    let sql = format!(
        "SELECT v FROM (
             SELECT {col}::text AS v, count(*) AS n, count(*) OVER () AS d
             FROM {table} WHERE {col} IS NOT NULL GROUP BY {col}
         ) s
         WHERE d BETWEEN 2 AND {max_card}
         ORDER BY n DESC, v COLLATE \"C\"
         LIMIT {max_values}",
        table = table.sql_identifier(),
        max_card = MAX_CATEGORICAL_CARDINALITY,
    );
    Ok(Spi::connect(|client| {
        let mut values = Vec::new();
        for row in client.select(&sql, None, &[])? {
            if let Some(v) = row.get::<String>(1)? {
                values.push(v);
            }
        }
        Ok::<_, pgrx::spi::Error>(values)
    })?)
}

/// Window configurations: all-time, plus each window if the rows have a time index
fn window_configs(windows: &[String], has_time_index: bool) -> Vec<Option<String>> {
    let mut configs = vec![None];
    if has_time_index {
        configs.extend(windows.iter().map(|w| Some(w.clone())));
    }
    configs
}

/// Name for a related table in feature names; disambiguated by the foreign key
/// when the parent has several relationships to the same table
fn table_label(rel: &Relationship, rels: &[Relationship]) -> String {
    let parallel = rels
        .iter()
        .filter(|r| r.parent == rel.parent && r.child == rel.child)
        .count();
    if parallel > 1 {
        format!("{}_{}", rel.child.name, rel.child_column)
    } else {
        rel.child.name.clone()
    }
}

/// Name for a parent in feature names; disambiguated by the target's column
/// when the target references the same parent more than once
fn parent_label(up: &Relationship, rels: &[Relationship]) -> String {
    let parallel = rels
        .iter()
        .filter(|r| r.parent == up.parent && r.child == up.child)
        .count();
    if parallel > 1 {
        format!("{}_{}", up.parent.name, up.child_column)
    } else {
        up.parent.name.clone()
    }
}

fn with_window(name: String, window: &Option<String>) -> String {
    match window {
        None => name,
        Some(w) => format!("{}_{}", name, window_to_suffix(w)),
    }
}

fn window_phrase(window: &Option<String>) -> String {
    match window {
        None => String::new(),
        Some(w) => format!(" in last {}", w),
    }
}

/// An input to an aggregation at one level: (primitive, column, column type, name part)
struct AggInput {
    prim: Prim,
    column: String,
    column_type: PgType,
    /// "" for row/time inputs, "_{column}" for column inputs
    name_part: String,
}

/// Every aggregation applicable to a table, in feature order:
/// row/time primitives first, then per column, per primitive
fn aggregation_inputs(
    table: &TableRef,
    key_column: &str,
    schema: &SchemaInfo,
    rels: &[Relationship],
    aggs: &[Prim],
) -> Result<Vec<AggInput>, PgFeatureError> {
    let time = schema.time_indexes.get(table);
    let mut inputs = Vec::new();
    for &p in aggs {
        match p.input() {
            Input::Rows => inputs.push(AggInput {
                prim: p,
                column: key_column.to_string(),
                column_type: PgType::Other,
                name_part: String::new(),
            }),
            Input::TimeIndex => {
                if let Some(tc) = time {
                    inputs.push(AggInput {
                        prim: p,
                        column: tc.clone(),
                        column_type: PgType::Timestamp,
                        name_part: String::new(),
                    })
                }
            }
            Input::Column => {}
        }
    }
    let keys = schema.excluded_columns(table, rels);
    // Foreign keys to other tables: only num_unique reads them
    let other_fks: HashSet<&str> = rels
        .iter()
        .filter(|r| &r.child == table && r.child_column != key_column)
        .map(|r| r.child_column.as_str())
        .collect();
    let pk = schema.primary_keys.get(table);
    for column in schema.columns(table)? {
        let fk_only = other_fks.contains(column.name.as_str())
            && !schema.is_ignored(table, &column.name)
            && !pk.is_some_and(|pk| pk.contains(&column.name));
        if keys.contains(&column.name) && !fk_only {
            continue;
        }
        for &p in aggs {
            if fk_only && keys.contains(&column.name) && p.name() != "num_unique" {
                continue;
            }
            if is_applicable(p, column.pg_type) && (!p.needs_time_index() || time.is_some()) {
                inputs.push(AggInput {
                    prim: p,
                    column: column.name.clone(),
                    column_type: column.pg_type,
                    name_part: format!("_{}", column.name),
                });
            }
        }
    }
    Ok(inputs)
}

/// What to generate: primitives, depth, windows and the opt-in feature kinds
#[derive(Debug, Default, Clone, Copy)]
pub struct GenOptions<'a> {
    /// Aggregation primitives
    pub agg: &'a [Prim],
    /// Transform primitives (target columns, parent columns)
    pub trans: &'a [Prim],
    /// Aggregations computed per interesting value
    pub wheres: &'a [Prim],
    /// Transforms of child columns, aggregated
    pub agg_trans: &'a [Prim],
    /// Parent transforms and parent aggregations
    pub parents: bool,
    /// Target columns to count earlier matching rows of (needs `parents`)
    pub novelty: &'a [String],
    /// Deviations of target columns from the parent's history (needs `parents`)
    pub deviations: bool,
    /// Spatial relationships of the target
    pub spatial: &'a [SpatialRelationship],
    /// Target columns the rows of a spatial relationship must share with the row
    pub same: &'a [String],
    pub max_depth: i32,
    pub windows: &'a [String],
    /// (short, long) window pairs for window ratios
    pub ratio_pairs: &'a [(String, String)],
}

/// Generate features using the DFS algorithm
pub(crate) fn generate_features(
    target: &TableRef,
    target_id: &str,
    relationships: &[Relationship],
    schema: &SchemaInfo,
    opts: &GenOptions,
) -> Result<Vec<FeatureSpec>, PgFeatureError> {
    let GenOptions {
        agg: agg_primitives,
        trans: trans_primitives,
        wheres: where_primitives,
        agg_trans: agg_trans_primitives,
        parents,
        novelty,
        deviations,
        spatial,
        same,
        max_depth,
        windows,
        ratio_pairs,
    } = *opts;
    let mut features = Vec::new();

    // Depth 0: transforms of target columns
    for column in schema.columns(target)? {
        if column.name == target_id || schema.is_ignored(target, &column.name) {
            continue;
        }
        for &primitive in trans_primitives {
            if is_applicable(primitive, column.pg_type) {
                features.push(FeatureSpec {
                    name: format!("{}_{}", column.name, primitive.name().to_uppercase()),
                    primitive,
                    inner: None,
                    source_table: target.clone(),
                    source_column: column.name.clone(),
                    path: vec![],
                    depth: 0,
                    description: format!(
                        "{} of {} from {}",
                        primitive.description(),
                        column.name,
                        target.name
                    ),
                    window: None,
                    condition: None,
                    ratio: None,
                    transform: None,
                    up: None,
                    same: None,
                    deviation: None,
                    geo: None,
                });
            }
        }
    }

    let child_rels: Vec<&Relationship> = relationships
        .iter()
        .filter(|r| &r.parent == target)
        .collect();

    // Depth 1: aggregations of each child
    if max_depth >= 1 {
        for rel in &child_rels {
            let label = table_label(rel, relationships);
            let has_time = schema.time_indexes.contains_key(&rel.child);
            let inputs = aggregation_inputs(
                &rel.child,
                &rel.child_column,
                schema,
                relationships,
                agg_primitives,
            )?;
            for input in &inputs {
                for window in window_configs(windows, has_time) {
                    features.push(FeatureSpec {
                        name: with_window(
                            format!(
                                "{}_{}{}",
                                label,
                                input.prim.name().to_uppercase(),
                                input.name_part
                            ),
                            &window,
                        ),
                        primitive: input.prim,
                        inner: None,
                        source_table: rel.child.clone(),
                        source_column: input.column.clone(),
                        path: vec![(*rel).clone()],
                        depth: 1,
                        description: format!(
                            "{} of {} from {}{} grouped by {}",
                            input.prim.description(),
                            input.column,
                            rel.child.name,
                            window_phrase(&window),
                            rel.parent.name
                        ),
                        window,
                        condition: None,
                        ratio: None,
                        transform: None,
                        up: None,
                        same: None,
                        deviation: None,
                        geo: None,
                    });
                }
            }
        }
    }

    // Depth 2: aggregate each child's aggregation of its grandchildren
    if max_depth >= 2 {
        let outers: Vec<Prim> = agg_primitives
            .iter()
            .copied()
            .filter(|p| STACKABLE_OUTER.contains(&p.name()))
            .collect();

        for rel in &child_rels {
            let label = table_label(rel, relationships);
            let grandchild_rels = relationships
                .iter()
                .filter(|r| r.parent == rel.child && r.child != *target && r.id != rel.id);
            for gc_rel in grandchild_rels {
                let gc_label = table_label(gc_rel, relationships);
                let has_time = schema.time_indexes.contains_key(&rel.child)
                    || schema.time_indexes.contains_key(&gc_rel.child);
                let inputs = aggregation_inputs(
                    &gc_rel.child,
                    &gc_rel.child_column,
                    schema,
                    relationships,
                    agg_primitives,
                )?;
                // A timed child's own time covers its grandchildren's: their
                // time aggregations would restate the child's at depth 1
                let child_timed = schema.time_indexes.contains_key(&rel.child);
                for input in inputs.iter().filter(|i| {
                    is_numeric(i.prim.output_type(i.column_type))
                        && !(child_timed && i.prim.input() == Input::TimeIndex)
                }) {
                    // A sum of ages or gaps measures nothing
                    for &outer in outers
                        .iter()
                        .filter(|o| !(o.name() == "sum" && input.prim.input() == Input::TimeIndex))
                    {
                        for window in window_configs(windows, has_time) {
                            features.push(FeatureSpec {
                                name: with_window(
                                    format!(
                                        "{}_{}_{}_{}{}",
                                        label,
                                        outer.name().to_uppercase(),
                                        gc_label,
                                        input.prim.name().to_uppercase(),
                                        input.name_part
                                    ),
                                    &window,
                                ),
                                primitive: outer,
                                inner: Some(input.prim),
                                source_table: gc_rel.child.clone(),
                                source_column: input.column.clone(),
                                path: vec![(*rel).clone(), gc_rel.clone()],
                                depth: 2,
                                description: format!(
                                    "{} of ({} of {} from {}) from {}{} grouped by {}",
                                    outer.description(),
                                    input.prim.description(),
                                    input.column,
                                    gc_rel.child.name,
                                    rel.child.name,
                                    window_phrase(&window),
                                    target.name
                                ),
                                window,
                                condition: None,
                                ratio: None,
                                transform: None,
                                up: None,
                                same: None,
                                deviation: None,
                                geo: None,
                            });
                        }
                    }
                }
            }
        }
    }

    // Conditional aggregations: depth 1, restricted to one interesting value
    if max_depth >= 1 && !where_primitives.is_empty() {
        for rel in &child_rels {
            let Some(columns) = schema.interesting_values.get(&rel.child) else {
                continue;
            };
            let label = table_label(rel, relationships);
            let has_time = schema.time_indexes.contains_key(&rel.child);
            let inputs = aggregation_inputs(
                &rel.child,
                &rel.child_column,
                schema,
                relationships,
                where_primitives,
            )?;
            for (cond_column, values) in columns {
                let parts = value_name_parts(values);
                for (value, part) in values.iter().zip(&parts) {
                    for input in inputs
                        .iter()
                        .filter(|i| !(i.prim.input() == Input::Column && &i.column == cond_column))
                    {
                        for window in window_configs(windows, has_time) {
                            features.push(FeatureSpec {
                                name: with_window(
                                    format!(
                                        "{}_{}{}_WHERE_{}_{}",
                                        label,
                                        input.prim.name().to_uppercase(),
                                        input.name_part,
                                        cond_column,
                                        part
                                    ),
                                    &window,
                                ),
                                primitive: input.prim,
                                inner: None,
                                source_table: rel.child.clone(),
                                source_column: input.column.clone(),
                                path: vec![(*rel).clone()],
                                depth: 1,
                                description: format!(
                                    "{} of {} from {} where {} = '{}'{} grouped by {}",
                                    input.prim.description(),
                                    input.column,
                                    rel.child.name,
                                    cond_column,
                                    value,
                                    window_phrase(&window),
                                    rel.parent.name
                                ),
                                window,
                                condition: Some(Condition {
                                    column: cond_column.clone(),
                                    value: value.clone(),
                                }),
                                ratio: None,
                                transform: None,
                                up: None,
                                same: None,
                                deviation: None,
                                geo: None,
                            });
                        }
                    }
                }
            }
        }
    }

    // Aggregated transforms: depth 1, a transform of the child column under an aggregation
    if max_depth >= 1 && !agg_trans_primitives.is_empty() {
        let outers: Vec<Prim> = agg_primitives
            .iter()
            .copied()
            .filter(|p| STACKABLE_OVER_TRANSFORM.contains(&p.name()))
            .collect();
        for rel in &child_rels {
            let label = table_label(rel, relationships);
            let has_time = schema.time_indexes.contains_key(&rel.child);
            let excluded = schema.excluded_columns(&rel.child, relationships);
            for column in schema.columns(&rel.child)? {
                if excluded.contains(&column.name) {
                    continue;
                }
                for &trans in agg_trans_primitives {
                    if !is_applicable(trans, column.pg_type) {
                        continue;
                    }
                    let out = trans.output_type(column.pg_type);
                    for &agg in outers.iter().filter(|a| is_applicable(**a, out)) {
                        for window in window_configs(windows, has_time) {
                            features.push(FeatureSpec {
                                name: with_window(
                                    format!(
                                        "{}_{}_{}_{}",
                                        label,
                                        agg.name().to_uppercase(),
                                        column.name,
                                        trans.name().to_uppercase()
                                    ),
                                    &window,
                                ),
                                primitive: agg,
                                inner: None,
                                source_table: rel.child.clone(),
                                source_column: column.name.clone(),
                                path: vec![(*rel).clone()],
                                depth: 1,
                                description: format!(
                                    "{} of ({} of {}) from {}{} grouped by {}",
                                    agg.description(),
                                    trans.description(),
                                    column.name,
                                    rel.child.name,
                                    window_phrase(&window),
                                    rel.parent.name
                                ),
                                window,
                                condition: None,
                                ratio: None,
                                transform: Some(trans),
                                up: None,
                                same: None,
                                deviation: None,
                                geo: None,
                            });
                        }
                    }
                }
            }
        }
    }

    // Parent features: up by each relationship `parent ← target`
    let up_rels: Vec<&Relationship> = if parents {
        relationships
            .iter()
            .filter(|r| &r.child == target)
            .collect()
    } else {
        Vec::new()
    };
    // Parent transforms (depth 1)
    if max_depth >= 1 {
        for up in &up_rels {
            let plabel = parent_label(up, relationships);
            let excluded = schema.excluded_columns(&up.parent, relationships);
            for column in schema.columns(&up.parent)? {
                if excluded.contains(&column.name) {
                    continue;
                }
                for &primitive in trans_primitives {
                    if is_applicable(primitive, column.pg_type) {
                        features.push(FeatureSpec {
                            name: format!(
                                "{}_{}_{}",
                                plabel,
                                column.name,
                                primitive.name().to_uppercase()
                            ),
                            primitive,
                            inner: None,
                            source_table: up.parent.clone(),
                            source_column: column.name.clone(),
                            path: vec![],
                            depth: 1,
                            description: format!(
                                "{} of {} from {} (the {} of this {})",
                                primitive.description(),
                                column.name,
                                up.parent.name,
                                up.parent.name,
                                target.name
                            ),
                            window: None,
                            condition: None,
                            ratio: None,
                            transform: None,
                            up: Some((*up).clone()),
                            same: None,
                            deviation: None,
                            geo: None,
                        });
                    }
                }
            }
        }
    }
    // Parent aggregations (depth 2): the parent's depth-1 aggregations of each sibling
    if max_depth >= 2 {
        for up in &up_rels {
            let plabel = parent_label(up, relationships);
            let siblings = relationships
                .iter()
                .filter(|r| r.parent == up.parent && r.parent_column == up.parent_column);
            for sib in siblings {
                let slabel = table_label(sib, relationships);
                let has_time = schema.time_indexes.contains_key(&sib.child);
                let inputs = aggregation_inputs(
                    &sib.child,
                    &sib.child_column,
                    schema,
                    relationships,
                    agg_primitives,
                )?;
                for input in &inputs {
                    for window in window_configs(windows, has_time) {
                        features.push(FeatureSpec {
                            name: with_window(
                                format!(
                                    "{}_{}_{}{}",
                                    plabel,
                                    slabel,
                                    input.prim.name().to_uppercase(),
                                    input.name_part
                                ),
                                &window,
                            ),
                            primitive: input.prim,
                            inner: None,
                            source_table: sib.child.clone(),
                            source_column: input.column.clone(),
                            path: vec![sib.clone()],
                            depth: 2,
                            description: format!(
                                "{} of {} from {}{} grouped by {} (the {} of this {}{})",
                                input.prim.description(),
                                input.column,
                                sib.child.name,
                                window_phrase(&window),
                                up.parent.name,
                                up.parent.name,
                                target.name,
                                if &sib.child == target {
                                    ", this row excluded"
                                } else {
                                    ""
                                }
                            ),
                            window,
                            condition: None,
                            ratio: None,
                            transform: None,
                            up: Some((*up).clone()),
                            same: None,
                            deviation: None,
                            geo: None,
                        });
                    }
                }
            }
        }
    }

    // Parent conditional aggregations (depth 2): the siblings' interesting values
    if max_depth >= 2 && !where_primitives.is_empty() {
        for up in &up_rels {
            let plabel = parent_label(up, relationships);
            let siblings = relationships
                .iter()
                .filter(|r| r.parent == up.parent && r.parent_column == up.parent_column);
            for sib in siblings {
                let Some(columns) = schema.interesting_values.get(&sib.child) else {
                    continue;
                };
                let slabel = table_label(sib, relationships);
                let has_time = schema.time_indexes.contains_key(&sib.child);
                let inputs = aggregation_inputs(
                    &sib.child,
                    &sib.child_column,
                    schema,
                    relationships,
                    where_primitives,
                )?;
                for (cond_column, values) in columns {
                    let parts = value_name_parts(values);
                    for (value, part) in values.iter().zip(&parts) {
                        for input in inputs.iter().filter(|i| {
                            !(i.prim.input() == Input::Column && &i.column == cond_column)
                        }) {
                            for window in window_configs(windows, has_time) {
                                features.push(FeatureSpec {
                                    name: with_window(
                                        format!(
                                            "{}_{}_{}{}_WHERE_{}_{}",
                                            plabel,
                                            slabel,
                                            input.prim.name().to_uppercase(),
                                            input.name_part,
                                            cond_column,
                                            part
                                        ),
                                        &window,
                                    ),
                                    primitive: input.prim,
                                    inner: None,
                                    source_table: sib.child.clone(),
                                    source_column: input.column.clone(),
                                    path: vec![sib.clone()],
                                    depth: 2,
                                    description: format!(
                                        "{} of {} from {} where {} = '{}'{} grouped by {} (the {} of this {})",
                                        input.prim.description(),
                                        input.column,
                                        sib.child.name,
                                        cond_column,
                                        value,
                                        window_phrase(&window),
                                        up.parent.name,
                                        up.parent.name,
                                        target.name
                                    ),
                                    window,
                                    condition: Some(Condition {
                                        column: cond_column.clone(),
                                        value: value.clone(),
                                    }),
                                    ratio: None,
                                    transform: None,
                                    up: Some((*up).clone()),
                                    same: None,
                                    deviation: None,
                                    geo: None,
                                });
                            }
                        }
                    }
                }
            }
        }
    }

    // Novelty counts (depth 2): the target's other rows under the same parent
    // with this row's value
    if max_depth >= 2 {
        let count = agg_count();
        for up in &up_rels {
            let plabel = parent_label(up, relationships);
            let slabel = table_label(up, relationships);
            let has_time = schema.time_indexes.contains_key(target);
            for column in novelty {
                for window in window_configs(windows, has_time) {
                    features.push(FeatureSpec {
                        name: with_window(
                            format!("{}_{}_COUNT_SAME_{}", plabel, slabel, column),
                            &window,
                        ),
                        primitive: count,
                        inner: None,
                        source_table: target.clone(),
                        source_column: up.child_column.clone(),
                        path: vec![(*up).clone()],
                        depth: 2,
                        description: format!(
                            "Number of other {} rows of this {} with the same {}{}",
                            target.name,
                            up.parent.name,
                            column,
                            window_phrase(&window)
                        ),
                        window,
                        condition: None,
                        ratio: None,
                        transform: None,
                        up: Some((*up).clone()),
                        same: Some(column.clone()),
                        deviation: None,
                        geo: None,
                    });
                }
            }
        }
    }

    // Spatial aggregations (depth 1): the rows of another table within a radius
    if max_depth >= 1 {
        features.extend(spatial_features(
            target,
            spatial,
            schema,
            relationships,
            agg_primitives,
            same,
            windows,
        )?);
    }

    // Parent distances (depth 1): from the row's geo columns to the parent's
    let target_geo: Vec<&ColumnInfo> = schema
        .columns(target)?
        .iter()
        .filter(|c| is_geo(c.pg_type) && !schema.is_ignored(target, &c.name))
        .collect();
    if max_depth >= 1 {
        for up in &up_rels {
            let plabel = parent_label(up, relationships);
            let excluded = schema.excluded_columns(&up.parent, relationships);
            for g in &target_geo {
                for h in schema.columns(&up.parent)? {
                    if !is_geo(h.pg_type) || excluded.contains(&h.name) {
                        continue;
                    }
                    features.push(FeatureSpec {
                        name: format!("{}_DISTANCE_{}_{}", g.name, plabel, h.name),
                        primitive: geo_primitive("distance"),
                        inner: None,
                        source_table: up.parent.clone(),
                        source_column: h.name.clone(),
                        path: vec![],
                        depth: 1,
                        description: format!(
                            "Meters from {} to {} of the {} of this {}",
                            g.name, h.name, up.parent.name, target.name
                        ),
                        window: None,
                        condition: None,
                        ratio: None,
                        transform: None,
                        up: Some((*up).clone()),
                        same: None,
                        deviation: None,
                        geo: Some(Geo::Distance {
                            column: g.name.clone(),
                            geography: (
                                g.pg_type == PgType::Geography,
                                h.pg_type == PgType::Geography,
                            ),
                        }),
                    });
                }
            }
        }
    }

    // Travel features (depth 2): from the previous row under the same parent
    if max_depth >= 2 && schema.time_indexes.contains_key(target) {
        for up in &up_rels {
            let plabel = parent_label(up, relationships);
            for g in &target_geo {
                for speed in [false, true] {
                    let (what, prim) = if speed {
                        ("SPEED", "speed")
                    } else {
                        ("DISTANCE", "distance")
                    };
                    features.push(FeatureSpec {
                        name: format!("{}_{}_PREV_{}", g.name, what, plabel),
                        primitive: geo_primitive(prim),
                        inner: None,
                        source_table: target.clone(),
                        source_column: g.name.clone(),
                        path: vec![(*up).clone()],
                        depth: 2,
                        description: format!(
                            "{} from the previous {} of this {} with a {}",
                            if speed { "Meters per second" } else { "Meters" },
                            target.name,
                            up.parent.name,
                            g.name
                        ),
                        window: None,
                        condition: None,
                        ratio: None,
                        transform: None,
                        up: Some((*up).clone()),
                        same: None,
                        deviation: None,
                        geo: Some(Geo::Prev {
                            column: g.name.clone(),
                            geography: g.pg_type == PgType::Geography,
                            speed,
                        }),
                    });
                }
            }
        }
    }

    // Window ratios: short-window value over the next-longer window's
    let ratios = window_ratios(&features, ratio_pairs);
    features.extend(ratios);

    // Deviations: a target column against the parent's mean (and std) of the
    // target's other rows
    if deviations {
        let devs = deviation_features(&features, target, schema, relationships);
        features.extend(devs);
    }

    finalize_names(&mut features, target_id)?;
    Ok(features)
}

/// Within and nearest features of the target's spatial relationships, in id
/// order; a relationship on an ignored column is not used
fn spatial_features(
    target: &TableRef,
    spatial: &[SpatialRelationship],
    schema: &SchemaInfo,
    rels: &[Relationship],
    aggs: &[Prim],
    same: &[String],
    windows: &[String],
) -> Result<Vec<FeatureSpec>, PgFeatureError> {
    let geo_type = |table: &TableRef, column: &str| -> Result<PgType, PgFeatureError> {
        Ok(schema
            .columns(table)?
            .iter()
            .find(|c| c.name == column)
            .map(|c| c.pg_type)
            .unwrap_or(PgType::Other))
    };
    let used: Vec<&SpatialRelationship> = spatial
        .iter()
        .filter(|s| {
            &s.table == target
                && !schema.is_ignored(target, &s.column)
                && !schema.is_ignored(&s.other, &s.other_column)
        })
        .collect();
    let label = |s: &SpatialRelationship| {
        let pairs: HashSet<(&str, &str)> = used
            .iter()
            .filter(|o| o.other == s.other)
            .map(|o| (o.column.as_str(), o.other_column.as_str()))
            .collect();
        if pairs.len() > 1 {
            format!("{}_{}", s.other.name, s.other_column)
        } else {
            s.other.name.clone()
        }
    };
    let mut out = Vec::new();
    let mut nearest_done: HashSet<(&str, &TableRef, &str)> = HashSet::new();
    for s in &used {
        let geography = (
            geo_type(target, &s.column)? == PgType::Geography,
            geo_type(&s.other, &s.other_column)? == PgType::Geography,
        );
        let other_label = label(s);
        let wlabel = format!("{}_WITHIN_{}", other_label, radius_suffix(s.radius));
        let has_time = schema.time_indexes.contains_key(&s.other);
        let base = |name: String, prim: Prim, column: &str, window: Option<String>, geo: Geo| {
            FeatureSpec {
                name: with_window(name, &window),
                primitive: prim,
                inner: None,
                source_table: s.other.clone(),
                source_column: column.to_string(),
                path: vec![],
                depth: 1,
                description: String::new(),
                window,
                condition: None,
                ratio: None,
                transform: None,
                up: None,
                same: None,
                deviation: None,
                geo: Some(geo),
            }
        };
        let inputs = aggregation_inputs(&s.other, &s.other_column, schema, rels, aggs)?;
        for input in &inputs {
            for window in window_configs(windows, has_time) {
                let mut f = base(
                    format!(
                        "{}_{}{}",
                        wlabel,
                        input.prim.name().to_uppercase(),
                        input.name_part
                    ),
                    input.prim,
                    &input.column,
                    window.clone(),
                    Geo::Within {
                        rel: (*s).clone(),
                        geography,
                    },
                );
                f.description = format!(
                    "{} of {} from {} within {} m of {}{}",
                    input.prim.description(),
                    input.column,
                    s.other.name,
                    s.radius,
                    s.column,
                    window_phrase(&window)
                );
                out.push(f);
            }
        }
        // The same aggregations over the rows sharing this row's value in a column
        let other_columns = schema.columns(&s.other)?;
        for column in same.iter().filter(|c| {
            other_columns.iter().any(|oc| &oc.name == *c) && !schema.is_ignored(&s.other, c)
        }) {
            for input in inputs
                .iter()
                .filter(|i| !(i.prim.input() == Input::Column && &i.column == column))
            {
                for window in window_configs(windows, has_time) {
                    let mut f = base(
                        format!(
                            "{}_{}{}_SAME_{}",
                            wlabel,
                            input.prim.name().to_uppercase(),
                            input.name_part,
                            column
                        ),
                        input.prim,
                        &input.column,
                        window.clone(),
                        Geo::Within {
                            rel: (*s).clone(),
                            geography,
                        },
                    );
                    f.same = Some(column.clone());
                    f.description = format!(
                        "{} of {} from {} within {} m of {} with the same {}{}",
                        input.prim.description(),
                        input.column,
                        s.other.name,
                        s.radius,
                        s.column,
                        column,
                        window_phrase(&window)
                    );
                    out.push(f);
                }
            }
        }
        if nearest_done.insert((s.column.as_str(), &s.other, s.other_column.as_str())) {
            for window in window_configs(windows, has_time) {
                let mut f = base(
                    format!("{}_NEAREST_DISTANCE", other_label),
                    geo_primitive("nearest_distance"),
                    &s.other_column,
                    window.clone(),
                    Geo::Nearest {
                        rel: (*s).clone(),
                        geography,
                    },
                );
                f.description = format!(
                    "Meters from {} to the nearest {}{}",
                    s.column,
                    s.other.name,
                    window_phrase(&window)
                );
                out.push(f);
            }
        }
    }
    Ok(out)
}

/// The `count` primitive
fn agg_count() -> Prim {
    get_primitives_by_name(&["count".to_string()], true).expect("count is registered")[0]
}

/// One `c / mean` and, when the matching std exists, one z-score per parent
/// `mean` feature whose sibling is the target over the same relationship
fn deviation_features(
    features: &[FeatureSpec],
    target: &TableRef,
    schema: &SchemaInfo,
    rels: &[Relationship],
) -> Vec<FeatureSpec> {
    let own_history = |f: &FeatureSpec| {
        f.up.as_ref()
            .is_some_and(|up| f.path.len() == 1 && f.path[0].id == up.id)
            && f.condition.is_none()
            && f.same.is_none()
            && f.transform.is_none()
            && f.ratio.is_none()
            && f.deviation.is_none()
            && !schema.is_ignored(target, &f.source_column)
    };
    let mut out = Vec::new();
    for (i, mean) in features.iter().enumerate() {
        if mean.primitive.name() != "mean" || !own_history(mean) {
            continue;
        }
        let up = mean.up.as_ref().expect("own_history has up");
        let std = features.iter().position(|f| {
            f.primitive.name() == "std"
                && own_history(f)
                && f.up.as_ref().map(|r| r.id) == Some(up.id)
                && f.source_column == mean.source_column
                && f.window == mean.window
        });
        let base = format!("{}_{}", parent_label(up, rels), table_label(up, rels));
        let mut push = |kind: &str, std: Option<usize>, what: &str| {
            out.push(FeatureSpec {
                name: with_window(
                    format!("{}_{}_{}", mean.source_column, kind, base),
                    &mean.window,
                ),
                description: format!(
                    "{} {} of this row against ({})",
                    what, mean.source_column, mean.description
                ),
                source_table: target.clone(),
                ratio: None,
                deviation: Some((i, std)),
                geo: None,
                ..mean.clone()
            });
        };
        push("PER_MEAN", None, "Ratio of");
        if std.is_some() {
            push("ZSCORE", std, "Standard score of");
        }
    }
    out
}

/// Primitives whose short-window / long-window ratio is meaningful
const RATIO_PRIMITIVES: &[&str] = &["count", "sum", "mean"];

/// Consecutive pairs of windows sorted by length: (shorter, next longer)
pub(crate) fn ratio_pairs(sorted_windows: &[String]) -> Vec<(String, String)> {
    sorted_windows
        .windows(2)
        .map(|p| (p[0].clone(), p[1].clone()))
        .collect()
}

/// One ratio per depth-1 count/sum/mean feature that exists for both windows
/// of a pair, in the order of the short-window features
fn window_ratios(features: &[FeatureSpec], pairs: &[(String, String)]) -> Vec<FeatureSpec> {
    // Same feature except for the window
    let spatial_id = |f: &FeatureSpec| match &f.geo {
        Some(Geo::Within { rel, .. }) => Some(rel.id),
        _ => None,
    };
    let same = |a: &FeatureSpec, b: &FeatureSpec| {
        a.primitive.name() == b.primitive.name()
            && spatial_id(a) == spatial_id(b)
            && a.same == b.same
            && a.source_column == b.source_column
            && a.condition == b.condition
            && a.path.len() == b.path.len()
            && a.path.iter().zip(&b.path).all(|(x, y)| x.id == y.id)
    };
    let candidate = |f: &FeatureSpec| {
        f.depth == 1
            && (f.path.len() == 1 || spatial_id(f).is_some())
            && f.inner.is_none()
            && f.ratio.is_none()
            && f.transform.is_none()
            && f.up.is_none()
            && RATIO_PRIMITIVES.contains(&f.primitive.name())
    };
    let mut out = Vec::new();
    for (i, short) in features.iter().enumerate() {
        if !candidate(short) {
            continue;
        }
        let Some((sw, lw)) = pairs
            .iter()
            .find(|(sw, _)| short.window.as_deref() == Some(sw.as_str()))
        else {
            continue;
        };
        let find = |window: Option<&str>| {
            features
                .iter()
                .position(|f| candidate(f) && f.window.as_deref() == window && same(f, short))
        };
        let (Some(long), Some(base)) = (find(Some(lw)), find(None)) else {
            continue;
        };
        out.push(FeatureSpec {
            name: format!(
                "{}_{}_PER_{}",
                features[base].name,
                window_to_suffix(sw),
                window_to_suffix(lw)
            ),
            description: format!(
                "Ratio of ({}) to ({})",
                short.description, features[long].description
            ),
            window: None,
            ratio: Some((i, long)),
            ..short.clone()
        });
    }
    out
}

/// Which features pruning keeps, given each one's matrix statistics
/// `(distinct values counting NULL as one, hash of its values row by row)`:
/// drop constants and duplicates of an earlier feature, but keep anything a
/// kept window ratio divides
pub(crate) fn prune_plan(features: &[FeatureSpec], stats: &[(i64, i64)]) -> Vec<bool> {
    let mut seen = HashSet::new();
    let keep: Vec<bool> = stats
        .iter()
        .map(|&(distinct, hash)| distinct > 1 && seen.insert(hash))
        .collect();
    with_dependencies(features, keep)
}

/// Which features `keep_features` keeps: the named ones and what they need.
/// Err: the names that are not features of the plan, in the order given
pub(crate) fn keep_named(
    features: &[FeatureSpec],
    names: &[String],
) -> Result<Vec<bool>, Vec<String>> {
    let known: HashSet<&str> = features.iter().map(|f| f.name.as_str()).collect();
    let unknown: Vec<String> = names
        .iter()
        .filter(|n| !known.contains(n.as_str()))
        .cloned()
        .collect();
    if !unknown.is_empty() {
        return Err(unknown);
    }
    let named: HashSet<&str> = names.iter().map(String::as_str).collect();
    let keep = features
        .iter()
        .map(|f| named.contains(f.name.as_str()))
        .collect();
    Ok(with_dependencies(features, keep))
}

/// `keep` plus the features a kept window ratio divides or a kept deviation
/// is measured against (those are plain aggregates, so one pass suffices)
fn with_dependencies(features: &[FeatureSpec], mut keep: Vec<bool>) -> Vec<bool> {
    for (i, f) in features.iter().enumerate() {
        if !keep[i] {
            continue;
        }
        if let Some((num, den)) = f.ratio {
            keep[num] = true;
            keep[den] = true;
        }
        if let Some((mean, std)) = f.deviation {
            keep[mean] = true;
            if let Some(std) = std {
                keep[std] = true;
            }
        }
    }
    keep
}

/// The kept features, with window-ratio indices renumbered
pub(crate) fn retain(features: Vec<FeatureSpec>, keep: &[bool]) -> Vec<FeatureSpec> {
    let mut new_index = Vec::with_capacity(keep.len());
    let mut next = 0;
    for &k in keep {
        new_index.push(next);
        if k {
            next += 1;
        }
    }
    features
        .into_iter()
        .zip(keep)
        .filter(|(_, k)| **k)
        .map(|(mut f, _)| {
            f.ratio = f.ratio.map(|(n, d)| (new_index[n], new_index[d]));
            f.deviation = f
                .deviation
                .map(|(m, sd)| (new_index[m], sd.map(|sd| new_index[sd])));
            f
        })
        .collect()
}

/// The `{value}` part of conditional feature names, one per value: runs of
/// characters outside `[A-Za-z0-9]` become `_`, trimmed; empty or clashing
/// results get an 8-hex-digit hash of the raw value appended
fn value_name_parts(values: &[String]) -> Vec<String> {
    let cleaned: Vec<String> = values
        .iter()
        .map(|v| {
            let mut out = String::new();
            for ch in v.chars() {
                if ch.is_ascii_alphanumeric() {
                    out.push(ch);
                } else if !out.ends_with('_') {
                    out.push('_');
                }
            }
            out.trim_matches('_').to_string()
        })
        .collect();
    cleaned
        .iter()
        .zip(values)
        .map(|(c, raw)| {
            if c.is_empty() || cleaned.iter().filter(|o| *o == c).count() > 1 {
                format!("{}_{:08x}", c, fnv1a(raw))
            } else {
                c.clone()
            }
        })
        .collect()
}

/// FNV-1a, for stable short suffixes
fn fnv1a(s: &str) -> u32 {
    let mut h: u32 = 0x811c_9dc5;
    for b in s.bytes() {
        h ^= b as u32;
        h = h.wrapping_mul(0x0100_0193);
    }
    h
}

/// Fit a name into PostgreSQL's identifier limit, keeping it unique
pub fn fit_identifier(name: &str) -> String {
    if name.len() <= MAX_IDENTIFIER_BYTES {
        return name.to_string();
    }
    let suffix = format!("_{:08x}", fnv1a(name));
    let mut cut = MAX_IDENTIFIER_BYTES - suffix.len();
    while !name.is_char_boundary(cut) {
        cut -= 1;
    }
    format!("{}{}", &name[..cut], suffix)
}

/// Shorten over-long names and reject duplicates
fn finalize_names(features: &mut [FeatureSpec], target_id: &str) -> Result<(), PgFeatureError> {
    let mut seen: HashSet<String> = [target_id.to_string(), "cutoff_time".to_string()]
        .into_iter()
        .collect();
    for f in features.iter_mut() {
        if f.name.len() > MAX_IDENTIFIER_BYTES {
            f.description = format!("{} [full name: {}]", f.description, f.name);
            f.name = fit_identifier(&f.name);
        }
        if !seen.insert(f.name.clone()) {
            return Err(PgFeatureError::FeatureGenError(format!(
                "duplicate feature name '{}'; rename the column or restrict tables/primitives",
                f.name
            )));
        }
    }
    Ok(())
}

/// Convert a window interval string to a suffix (e.g., "30 days" -> "30d")
pub fn window_to_suffix(window: &str) -> String {
    window
        .trim()
        .to_lowercase()
        .replace(" days", "d")
        .replace(" day", "d")
        .replace(" months", "m")
        .replace(" month", "m")
        .replace(" weeks", "w")
        .replace(" week", "w")
        .replace(" years", "y")
        .replace(" year", "y")
        .replace(' ', "")
}

/// Store feature definitions in the catalog
pub(crate) fn store_feature_definitions(
    project_name: &str,
    features: &[FeatureSpec],
) -> Result<(), PgFeatureError> {
    let delete_sql = format!(
        "DELETE FROM pgft.feature_definitions WHERE project_name = '{}'",
        escape_literal(project_name)
    );
    Spi::run(&delete_sql)?;

    for feature in features {
        let insert_sql = format!(
            r#"
            INSERT INTO pgft.feature_definitions
                (project_name, feature_name, feature_type, primitive, base_column, source_table, depth, description)
            VALUES ('{}', '{}', '{}', '{}', '{}', '{}', {}, '{}')
            "#,
            escape_literal(project_name),
            escape_literal(&feature.name),
            feature.feature_type(),
            escape_literal(&feature.primitive_label()),
            escape_literal(&feature.source_column),
            escape_literal(&feature.source_table.qualified_name()),
            feature.depth,
            escape_literal(&feature.description)
        );
        Spi::run(&insert_sql)?;
    }
    Ok(())
}

/// Store feature matrix metadata, with the parameters `build_matrix` plans from
fn store_feature_matrix_metadata(
    p: &SynthParams,
    plan: &Plan,
    feature_count: i32,
    row_count: i64,
) -> Result<(), PgFeatureError> {
    let params = serde_json::to_string(p)
        .map_err(|e| PgFeatureError::FeatureGenError(format!("params: {}", e)))?;
    Spi::run_with_args(
        r#"
        INSERT INTO pgft.feature_matrices
            (project_name, target_schema, target_table, target_id_column,
             cutoff_time, cutoff_times_table, cutoff_interval, windows,
             output_schema, output_name, output_type, feature_count, row_count, params)
        VALUES ($1, $2, $3, $4, $5::timestamptz, $6, $7, $8, $9, $10, 'table', $11, $12, $13::jsonb)
        ON CONFLICT (project_name)
        DO UPDATE SET
            target_schema = EXCLUDED.target_schema,
            target_table = EXCLUDED.target_table,
            target_id_column = EXCLUDED.target_id_column,
            cutoff_time = EXCLUDED.cutoff_time,
            cutoff_times_table = EXCLUDED.cutoff_times_table,
            cutoff_interval = EXCLUDED.cutoff_interval,
            windows = EXCLUDED.windows,
            output_schema = EXCLUDED.output_schema,
            output_name = EXCLUDED.output_name,
            output_type = EXCLUDED.output_type,
            feature_count = EXCLUDED.feature_count,
            row_count = EXCLUDED.row_count,
            params = EXCLUDED.params,
            created_at = NOW()
        "#,
        &[
            p.project_name.clone().into(),
            plan.target.schema.clone().into(),
            plan.target.name.clone().into(),
            p.target_id.clone().into(),
            p.cutoff_time.clone().into(),
            plan.cutoffs_table.clone().into(),
            p.cutoff_interval.clone().into(),
            p.windows.clone().filter(|w| !w.is_empty()).into(),
            plan.output.schema.clone().into(),
            plan.output.name.clone().into(),
            feature_count.into(),
            row_count.into(),
            params.into(),
        ],
    )?;
    Ok(())
}

/// Record a built matrix's row and feature counts
pub(crate) fn update_matrix_counts(
    project_name: &str,
    feature_count: i32,
    row_count: i64,
) -> Result<(), PgFeatureError> {
    Spi::run_with_args(
        "UPDATE pgft.feature_matrices SET feature_count = $2, row_count = $3 WHERE project_name = $1",
        &[project_name.into(), feature_count.into(), row_count.into()],
    )?;
    Ok(())
}

/// Create temporal cutoffs table
pub(crate) fn make_temporal_cutoffs_impl(
    target_table: &str,
    target_id: &str,
    start_time: TimestampWithTimeZone,
    end_time: Option<TimestampWithTimeZone>,
    window_size: &str,
    num_windows: Option<i32>,
    output_table: &str,
) -> Result<i64, PgFeatureError> {
    let target_ref = parse_table_ref(target_table)?;
    let output_ref = parse_table_ref(output_table)?;

    if num_windows.is_some_and(|n| n < 1) {
        return Err(PgFeatureError::InvalidParameter(
            "num_windows must be at least 1".to_string(),
        ));
    }
    if !is_positive_interval(window_size)? {
        return Err(PgFeatureError::InvalidParameter(format!(
            "window_size must be a positive interval, got '{}'",
            window_size
        )));
    }

    let series_clause = if let Some(end) = end_time {
        format!(
            "generate_series('{}'::timestamptz, '{}'::timestamptz, '{}'::interval)",
            start_time.to_iso_string(),
            end.to_iso_string(),
            escape_literal(window_size)
        )
    } else if let Some(n) = num_windows {
        format!(
            "generate_series('{}'::timestamptz, '{}'::timestamptz + ({} - 1) * '{}'::interval, '{}'::interval)",
            start_time.to_iso_string(),
            start_time.to_iso_string(),
            n,
            escape_literal(window_size),
            escape_literal(window_size)
        )
    } else {
        return Err(PgFeatureError::InvalidParameter(
            "Must specify either end_time or num_windows".to_string(),
        ));
    };

    // No CASCADE: a feature matrix built on these cutoffs reads from the table,
    // so replacing it must fail rather than silently drop the matrix
    Spi::run(&format!(
        "DROP TABLE IF EXISTS {}",
        output_ref.sql_identifier()
    ))?;
    let id = quote_identifier(target_id);
    Spi::run(&format!(
        "CREATE TABLE {} AS
         SELECT t.{} AS {}, s AS cutoff_time
         FROM {} t
         CROSS JOIN {} s",
        output_ref.sql_identifier(),
        id,
        id,
        target_ref.sql_identifier(),
        series_clause
    ))?;

    Ok(Spi::get_one::<i64>(&format!(
        "SELECT COUNT(*) FROM {}",
        output_ref.sql_identifier()
    ))?
    .unwrap_or(0))
}

/// Auto-generate cutoff times from data
///
/// Queries the min/max timestamps from time-indexed child tables and writes
/// every target id × every `interval` step between them to `output`.
fn generate_auto_cutoffs(
    target: &TableRef,
    target_id: &str,
    interval: &str,
    relationships: &[Relationship],
    time_indexes: &HashMap<TableRef, String>,
    output: &TableRef,
) -> Result<i64, PgFeatureError> {
    let union_parts: Vec<String> = relationships
        .iter()
        .filter(|r| &r.parent == target)
        .filter_map(|r| {
            time_indexes.get(&r.child).map(|tc| {
                format!(
                    "SELECT MIN({c})::timestamptz AS min_ts, MAX({c})::timestamptz AS max_ts FROM {}",
                    r.child.sql_identifier(),
                    c = quote_identifier(tc)
                )
            })
        })
        .collect();

    if union_parts.is_empty() {
        return Err(PgFeatureError::InvalidParameter(
            "No time-indexed tables found for auto-cutoff generation. Use set_time_index() first."
                .to_string(),
        ));
    }

    let bounds_sql = format!(
        "SELECT MIN(min_ts), MAX(max_ts) FROM ({}) b",
        union_parts.join(" UNION ALL ")
    );
    let (min_ts, max_ts) =
        Spi::get_two::<TimestampWithTimeZone, TimestampWithTimeZone>(&bounds_sql)?;
    let (min_ts, max_ts) = match (min_ts, max_ts) {
        (Some(min), Some(max)) => (min, max),
        _ => {
            return Err(PgFeatureError::InvalidParameter(
                "Could not determine time bounds from data".to_string(),
            ))
        }
    };

    // Replacing the previous run's cutoffs also drops the matrix built on them
    Spi::run(&format!(
        "DROP TABLE IF EXISTS {} CASCADE",
        output.sql_identifier()
    ))?;
    let id = quote_identifier(target_id);
    Spi::run(&format!(
        "CREATE TABLE {} AS
         SELECT t.{} AS {}, s AS cutoff_time
         FROM {} t
         CROSS JOIN generate_series('{}'::timestamptz, '{}'::timestamptz, '{}'::interval) s",
        output.sql_identifier(),
        id,
        id,
        target.sql_identifier(),
        min_ts.to_iso_string(),
        max_ts.to_iso_string(),
        escape_literal(interval)
    ))?;

    Ok(
        Spi::get_one::<i64>(&format!("SELECT COUNT(*) FROM {}", output.sql_identifier()))?
            .unwrap_or(0),
    )
}

/// List features for a project
#[allow(clippy::type_complexity)]
pub(crate) fn list_features_impl(
    project_name: &str,
) -> Result<
    Vec<(
        String,
        String,
        String,
        Option<String>,
        Option<String>,
        i32,
        Option<String>,
    )>,
    PgFeatureError,
> {
    let features = Spi::connect(|client| {
        let sql = format!(
            r#"
            SELECT feature_name, feature_type, primitive, base_column, source_table, depth, description
            FROM pgft.feature_definitions
            WHERE project_name = '{}'
            ORDER BY id
            "#,
            escape_literal(project_name)
        );
        let result = client.select(&sql, None, &[])?;

        let mut features = Vec::new();
        for row in result {
            let feature_name: String = row.get(1)?.unwrap_or_default();
            let feature_type: String = row.get(2)?.unwrap_or_default();
            let primitive: String = row.get(3)?.unwrap_or_default();
            let base_column: Option<String> = row.get(4)?;
            let source_table: Option<String> = row.get(5)?;
            let depth: i32 = row.get(6)?.unwrap_or(0);
            let description: Option<String> = row.get(7)?;
            features.push((
                feature_name,
                feature_type,
                primitive,
                base_column,
                source_table,
                depth,
                description,
            ));
        }
        Ok::<_, pgrx::spi::Error>(features)
    })?;

    Ok(features)
}

/// Explain how a feature was derived
pub(crate) fn explain_feature_impl(
    project_name: &str,
    feature_name: &str,
) -> Result<String, PgFeatureError> {
    let explanation = Spi::connect(|client| {
        let sql = format!(
            r#"
            SELECT description, primitive, base_column, source_table, depth
            FROM pgft.feature_definitions
            WHERE project_name = '{}' AND feature_name = '{}'
            "#,
            escape_literal(project_name),
            escape_literal(feature_name)
        );
        let mut result = client.select(&sql, None, &[])?;

        if let Some(row) = result.next() {
            let description: Option<String> = row.get(1)?;
            let primitive: String = row.get(2)?.unwrap_or_default();
            let base_column: Option<String> = row.get(3)?;
            let source_table: Option<String> = row.get(4)?;
            let depth: i32 = row.get(5)?.unwrap_or(0);

            let explanation = format!(
                "Feature: {}\nPrimitive: {}\nSource Table: {}\nBase Column: {}\nDepth: {}\n\n{}",
                feature_name,
                primitive,
                source_table.unwrap_or_else(|| "N/A".to_string()),
                base_column.unwrap_or_else(|| "N/A".to_string()),
                depth,
                description.unwrap_or_else(|| "No description available".to_string())
            );
            Ok(explanation)
        } else {
            Err(PgFeatureError::FeatureGenError(format!(
                "Feature '{}' not found in project '{}'",
                feature_name, project_name
            )))
        }
    })?;

    Ok(explanation)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::primitives::get_primitives_by_name;

    fn t(name: &str) -> TableRef {
        TableRef::new("public", name)
    }

    fn col(name: &str, data_type: &str) -> ColumnInfo {
        ColumnInfo {
            name: name.to_string(),
            data_type: data_type.to_string(),
            pg_type: PgType::from_data_type(data_type),
            is_nullable: true,
            ordinal_position: 0,
        }
    }

    fn rel(id: i64, parent: &str, pcol: &str, child: &str, ccol: &str) -> Relationship {
        Relationship {
            id,
            parent: t(parent),
            parent_column: pcol.to_string(),
            child: t(child),
            child_column: ccol.to_string(),
            name: None,
        }
    }

    fn prims(names: &[&str], agg: bool) -> Vec<Prim> {
        let names: Vec<String> = names.iter().map(|s| s.to_string()).collect();
        get_primitives_by_name(&names, agg).unwrap()
    }

    /// customers <- orders <- items; orders has a time index
    fn shop() -> (Vec<Relationship>, SchemaInfo) {
        let rels = vec![
            rel(1, "customers", "id", "orders", "customer_id"),
            rel(2, "orders", "id", "items", "order_id"),
        ];
        let mut s = SchemaInfo::default();
        s.columns.insert(
            t("customers"),
            vec![
                col("id", "integer"),
                col("signup", "date"),
                col("name", "text"),
            ],
        );
        s.columns.insert(
            t("orders"),
            vec![
                col("id", "integer"),
                col("customer_id", "integer"),
                col("amount", "numeric"),
                col("ordered_at", "timestamp with time zone"),
                col("channel", "text"),
            ],
        );
        s.columns.insert(
            t("items"),
            vec![
                col("id", "bigint"),
                col("order_id", "integer"),
                col("qty", "integer"),
            ],
        );
        s.primary_keys.insert(t("orders"), vec!["id".to_string()]);
        s.primary_keys.insert(t("items"), vec!["id".to_string()]);
        s.time_indexes.insert(t("orders"), "ordered_at".to_string());
        (rels, s)
    }

    fn names(features: &[FeatureSpec]) -> Vec<&str> {
        features.iter().map(|f| f.name.as_str()).collect()
    }

    fn generate(depth: i32, aggs: &[&str], trans: &[&str], windows: &[&str]) -> Vec<FeatureSpec> {
        let (rels, schema) = shop();
        let windows: Vec<String> = windows.iter().map(|s| s.to_string()).collect();
        generate_features(
            &t("customers"),
            "id",
            &rels,
            &schema,
            &GenOptions {
                agg: &prims(aggs, true),
                trans: &prims(trans, false),
                wheres: &[],
                max_depth: depth,
                windows: &windows,
                ratio_pairs: &[],
                ..Default::default()
            },
        )
        .unwrap()
    }

    #[test]
    fn test_tables_filter_keeps_target() {
        let (rels, _) = shop();
        let kept =
            filter_relationships(&t("customers"), rels, Some(&["orders".to_string()])).unwrap();
        // customers <- orders is kept although customers is not listed; orders <- items is not
        assert_eq!(kept.iter().map(|r| r.id).collect::<Vec<_>>(), vec![1]);
    }

    #[test]
    fn test_tables_filter_rejects_bad_names() {
        let (rels, _) = shop();
        assert!(filter_relationships(&t("customers"), rels, Some(&["a.b.c".to_string()])).is_err());
    }

    #[test]
    fn test_only_one_cutoff_mode() {
        assert!(check_cutoff_modes(false, false, false).is_ok());
        assert!(check_cutoff_modes(true, false, false).is_ok());
        let err = check_cutoff_modes(true, false, true)
            .unwrap_err()
            .to_string();
        assert!(err.contains("only one of cutoff_time, cutoff_times_table and cutoff_interval"));
    }

    #[test]
    fn test_count_is_one_feature_per_relationship() {
        let f = generate(1, &["count"], &[], &[]);
        assert_eq!(names(&f), vec!["orders_COUNT"]);
        assert_eq!(f[0].source_column, "customer_id");
    }

    #[test]
    fn test_key_columns_are_not_aggregated() {
        let f = generate(1, &["sum", "max"], &[], &[]);
        // orders.id (pk) and orders.customer_id (fk) are keys; only amount is numeric
        assert_eq!(names(&f), vec!["orders_SUM_amount", "orders_MAX_amount"]);
    }

    #[test]
    fn test_transforms_skip_target_id() {
        let f = generate(0, &["count"], &["year", "num_characters"], &[]);
        assert_eq!(names(&f), vec!["signup_YEAR", "name_NUM_CHARACTERS"]);
        assert!(f.iter().all(|f| f.feature_type() == "transform"));
    }

    #[test]
    fn test_windows_only_for_time_indexed_children() {
        let f = generate(2, &["count", "sum"], &[], &["30 days"]);
        assert!(names(&f).contains(&"orders_SUM_amount_30d"));
        assert!(names(&f).contains(&"orders_COUNT_30d"));
        // depth-2 window: orders has a time index, so the path does
        assert!(names(&f).contains(&"orders_SUM_items_SUM_qty_30d"));
    }

    #[test]
    fn test_windows_skipped_without_time_index() {
        let (mut rels, mut schema) = shop();
        schema.time_indexes.clear();
        rels.truncate(1);
        let f = generate_features(
            &t("customers"),
            "id",
            &rels,
            &schema,
            &GenOptions {
                agg: &prims(&["count"], true),
                trans: &[],
                wheres: &[],
                max_depth: 1,
                windows: &["30 days".to_string()],
                ratio_pairs: &[],
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(names(&f), vec!["orders_COUNT"]);
    }

    #[test]
    fn test_depth2_stacks_numeric_inner_under_numeric_outer() {
        let f = generate(2, &["count", "sum", "mean", "mode"], &[], &[]);
        let d2: Vec<&str> = f
            .iter()
            .filter(|f| f.depth == 2)
            .map(|f| f.name.as_str())
            .collect();
        assert_eq!(
            d2,
            vec![
                "orders_SUM_items_COUNT",
                "orders_MEAN_items_COUNT",
                "orders_SUM_items_SUM_qty",
                "orders_MEAN_items_SUM_qty",
                "orders_SUM_items_MEAN_qty",
                "orders_MEAN_items_MEAN_qty",
                // the mode of an integer column is numeric, so it stacks too
                "orders_SUM_items_MODE_qty",
                "orders_MEAN_items_MODE_qty",
            ]
        );
        let stacked = f
            .iter()
            .find(|f| f.name == "orders_MEAN_items_SUM_qty")
            .unwrap();
        assert_eq!(stacked.primitive_label(), "mean(sum)");
        assert_eq!(stacked.path.len(), 2);
        assert_eq!(stacked.source_table, t("items"));
        // count/mode are never outer
        assert!(!d2
            .iter()
            .any(|n| n.starts_with("orders_COUNT_") || n.starts_with("orders_MODE_")));
    }

    #[test]
    fn test_depth_one_has_no_depth2() {
        let f = generate(1, &["count", "sum"], &[], &[]);
        assert!(f.iter().all(|f| f.depth <= 1));
    }

    /// The shop with a time index on items; orders keeps its own only if `orders_timed`
    fn depth2_time_names(orders_timed: bool) -> Vec<String> {
        let (rels, mut schema) = shop();
        schema
            .columns
            .get_mut(&t("items"))
            .unwrap()
            .push(col("added_at", "timestamp with time zone"));
        schema
            .time_indexes
            .insert(t("items"), "added_at".to_string());
        if !orders_timed {
            schema.time_indexes.remove(&t("orders"));
        }
        let f = generate_features(
            &t("customers"),
            "id",
            &rels,
            &schema,
            &GenOptions {
                agg: &prims(
                    &["sum", "mean", "max", "time_since_last", "avg_time_between"],
                    true,
                ),
                trans: &[],
                wheres: &[],
                max_depth: 2,
                windows: &[],
                ratio_pairs: &[],
                ..Default::default()
            },
        )
        .unwrap();
        f.into_iter().map(|f| f.name).collect()
    }

    #[test]
    fn test_depth2_never_sums_time_aggregations() {
        // A sum of ages (or of gaps) measures nothing; their mean and max do
        let n = depth2_time_names(false);
        let has = |name: &str| n.iter().any(|x| x == name);
        assert!(has("orders_MEAN_items_TIME_SINCE_LAST"), "{n:?}");
        assert!(has("orders_MAX_items_AVG_TIME_BETWEEN"), "{n:?}");
        assert!(has("orders_SUM_items_SUM_qty"), "{n:?}");
        assert!(
            !n.iter()
                .any(|n| n.starts_with("orders_SUM_items_TIME_SINCE")
                    || n.starts_with("orders_SUM_items_AVG_TIME_BETWEEN")),
            "{n:?}"
        );
    }

    #[test]
    fn test_depth2_time_aggregations_only_through_untimed_children() {
        // Items of a timed order are stamped (about) when the order is: the
        // time since an order's last item restates the time since the order,
        // which depth 1 already has. Only an untimed child needs them.
        let n = depth2_time_names(true);
        assert!(
            !n.iter()
                .any(|n| n.contains("items_TIME_SINCE") || n.contains("items_AVG_TIME_BETWEEN")),
            "{n:?}"
        );
        assert!(n.iter().any(|x| x == "orders_TIME_SINCE_LAST"), "{n:?}");
        assert!(n.iter().any(|x| x == "orders_MEAN_items_SUM_qty"), "{n:?}");
    }

    #[test]
    fn test_time_primitives_need_time_index() {
        let f = generate(2, &["time_since_last", "last", "mean"], &[], &[]);
        let n = names(&f);
        assert!(n.contains(&"orders_TIME_SINCE_LAST"));
        assert!(n.contains(&"orders_LAST_amount"));
        assert!(n.contains(&"orders_LAST_channel"));
        // items has no time index: no time-based inner features
        assert!(!n
            .iter()
            .any(|n| n.contains("items_TIME_SINCE_LAST") || n.contains("items_LAST")));
    }

    #[test]
    fn test_generation_is_deterministic() {
        let a = generate(
            2,
            &["count", "sum", "mean", "max"],
            &["year"],
            &["30 days", "90 days"],
        );
        let b = generate(
            2,
            &["count", "sum", "mean", "max"],
            &["year"],
            &["30 days", "90 days"],
        );
        assert_eq!(names(&a), names(&b));
    }

    #[test]
    fn test_parallel_relationships_are_disambiguated() {
        let rels = vec![
            rel(1, "accounts", "id", "transfers", "from_account"),
            rel(2, "accounts", "id", "transfers", "to_account"),
        ];
        let mut s = SchemaInfo::default();
        s.columns.insert(t("accounts"), vec![col("id", "integer")]);
        s.columns.insert(
            t("transfers"),
            vec![
                col("from_account", "integer"),
                col("to_account", "integer"),
                col("amount", "numeric"),
            ],
        );
        let f = generate_features(
            &t("accounts"),
            "id",
            &rels,
            &s,
            &GenOptions {
                agg: &prims(&["count", "sum"], true),
                trans: &[],
                wheres: &[],
                max_depth: 2,
                windows: &[],
                ratio_pairs: &[],
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(
            names(&f),
            vec![
                "transfers_from_account_COUNT",
                "transfers_from_account_SUM_amount",
                "transfers_to_account_COUNT",
                "transfers_to_account_SUM_amount",
            ]
        );
    }

    #[test]
    fn test_fit_identifier() {
        assert_eq!(fit_identifier("short"), "short");
        let long = "a".repeat(80);
        let fitted = fit_identifier(&long);
        assert_eq!(fitted.len(), 63);
        assert_ne!(fit_identifier(&"a".repeat(81)), fitted);
        assert_eq!(fit_identifier(&long), fitted);
    }

    #[test]
    fn test_duplicate_names_rejected() {
        let year = prims(&["year"], false)[0];
        let spec = |name: &str| FeatureSpec {
            name: name.into(),
            primitive: year,
            inner: None,
            source_table: t("c"),
            source_column: "d".into(),
            path: vec![],
            depth: 0,
            description: String::new(),
            window: None,
            condition: None,
            ratio: None,
            transform: None,
            up: None,
            same: None,
            deviation: None,
            geo: None,
        };
        assert!(finalize_names(&mut [spec("a"), spec("b")], "id").is_ok());
        assert!(finalize_names(&mut [spec("a"), spec("a")], "id").is_err());
        // may not shadow the id or cutoff_time columns
        assert!(finalize_names(&mut [spec("cutoff_time")], "id").is_err());
        assert!(finalize_names(&mut [spec("id")], "id").is_err());
    }

    #[test]
    fn test_long_names_are_fitted() {
        let year = prims(&["year"], false)[0];
        let mut f = [FeatureSpec {
            name: "x".repeat(70),
            primitive: year,
            inner: None,
            source_table: t("c"),
            source_column: "d".into(),
            path: vec![],
            depth: 0,
            description: "desc".into(),
            window: None,
            condition: None,
            ratio: None,
            transform: None,
            up: None,
            same: None,
            deviation: None,
            geo: None,
        }];
        finalize_names(&mut f, "id").unwrap();
        assert_eq!(f[0].name.len(), 63);
        assert!(f[0].description.contains(&"x".repeat(70)));
    }

    fn generate_where(
        values: &[(&str, &[&str])],
        aggs: &[&str],
        wheres: &[&str],
        windows: &[&str],
    ) -> Vec<FeatureSpec> {
        let (rels, mut schema) = shop();
        schema.interesting_values.insert(
            t("orders"),
            values
                .iter()
                .map(|(c, vs)| (c.to_string(), vs.iter().map(|v| v.to_string()).collect()))
                .collect(),
        );
        let windows: Vec<String> = windows.iter().map(|s| s.to_string()).collect();
        generate_features(
            &t("customers"),
            "id",
            &rels,
            &schema,
            &GenOptions {
                agg: &prims(aggs, true),
                trans: &[],
                wheres: &prims(wheres, true),
                max_depth: 2,
                windows: &windows,
                ratio_pairs: &[],
                ..Default::default()
            },
        )
        .unwrap()
    }

    #[test]
    fn test_conditional_features_follow_depth2() {
        let f = generate_where(
            &[("channel", &["web", "store"])],
            &["count", "sum"],
            &["count", "sum"],
            &["30 days"],
        );
        let cond: Vec<&str> = f
            .iter()
            .filter(|f| f.condition.is_some())
            .map(|f| f.name.as_str())
            .collect();
        assert_eq!(
            cond,
            vec![
                "orders_COUNT_WHERE_channel_web",
                "orders_COUNT_WHERE_channel_web_30d",
                "orders_SUM_amount_WHERE_channel_web",
                "orders_SUM_amount_WHERE_channel_web_30d",
                "orders_COUNT_WHERE_channel_store",
                "orders_COUNT_WHERE_channel_store_30d",
                "orders_SUM_amount_WHERE_channel_store",
                "orders_SUM_amount_WHERE_channel_store_30d",
            ]
        );
        // after every unconditional feature, which keep their positions
        let first_cond = f.iter().position(|f| f.condition.is_some()).unwrap();
        assert!(f[..first_cond].iter().all(|f| f.condition.is_none()));
        assert!(f[first_cond..].iter().all(|f| f.condition.is_some()));
        assert_eq!(f[first_cond - 1].depth, 2);

        let c = &f[first_cond + 2];
        assert_eq!(c.depth, 1);
        assert_eq!(c.path.len(), 1);
        assert_eq!(c.window, None);
        let cond = c.condition.as_ref().unwrap();
        assert_eq!(
            (cond.column.as_str(), cond.value.as_str()),
            ("channel", "web")
        );
        assert!(
            c.description.contains("where channel = 'web'"),
            "{}",
            c.description
        );
    }

    #[test]
    fn test_conditional_skips_condition_column() {
        let f = generate_where(&[("channel", &["web"])], &["count"], &["num_unique"], &[]);
        let cond: Vec<&str> = f
            .iter()
            .filter(|f| f.condition.is_some())
            .map(|f| f.name.as_str())
            .collect();
        // num_unique of amount and ordered_at, never of channel itself
        assert_eq!(
            cond,
            vec![
                "orders_NUM_UNIQUE_amount_WHERE_channel_web",
                "orders_NUM_UNIQUE_ordered_at_WHERE_channel_web",
            ]
        );
    }

    #[test]
    fn test_no_conditional_features_without_where_primitives_or_values() {
        let f = generate_where(&[("channel", &["web"])], &["count"], &[], &[]);
        assert!(f.iter().all(|f| f.condition.is_none()));
        let f = generate_where(&[], &["count"], &["count"], &[]);
        assert!(f.iter().all(|f| f.condition.is_none()));
    }

    #[test]
    fn test_value_name_parts() {
        let v = |xs: &[&str]| xs.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert_eq!(
            value_name_parts(&v(&["paid", "Credit Card", " a--b! "])),
            vec!["paid", "Credit_Card", "a_b"]
        );
        // empty after cleaning, or a clash within the column: hashed
        let parts = value_name_parts(&v(&["a b", "a-b", "!!", "c"]));
        assert_eq!(parts[0], format!("a_b_{:08x}", fnv1a("a b")));
        assert_eq!(parts[1], format!("a_b_{:08x}", fnv1a("a-b")));
        assert_eq!(parts[2], format!("_{:08x}", fnv1a("!!")));
        assert_eq!(parts[3], "c");
    }

    fn generate_ratios(aggs: &[&str], wheres: &[&str], windows: &[&str]) -> Vec<FeatureSpec> {
        let (rels, mut schema) = shop();
        schema
            .interesting_values
            .insert(t("orders"), vec![("channel".into(), vec!["web".into()])]);
        let windows: Vec<String> = windows.iter().map(|s| s.to_string()).collect();
        let mut sorted = windows.clone();
        sorted.sort_by_key(|w| w.split(' ').next().unwrap().parse::<i32>().unwrap());
        generate_features(
            &t("customers"),
            "id",
            &rels,
            &schema,
            &GenOptions {
                agg: &prims(aggs, true),
                trans: &[],
                wheres: &prims(wheres, true),
                max_depth: 2,
                windows: &windows,
                ratio_pairs: &ratio_pairs(&sorted),
                ..Default::default()
            },
        )
        .unwrap()
    }

    #[test]
    fn test_ratio_pairs_are_consecutive() {
        let w = |xs: &[&str]| xs.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert!(ratio_pairs(&w(&["30 days"])).is_empty());
        assert_eq!(
            ratio_pairs(&w(&["7 days", "30 days", "90 days"])),
            vec![
                ("7 days".to_string(), "30 days".to_string()),
                ("30 days".to_string(), "90 days".to_string())
            ]
        );
    }

    #[test]
    fn test_window_ratios() {
        // user order 90 then 30: pairs still go short over long
        let f = generate_ratios(
            &["count", "sum", "max"],
            &["count"],
            &["90 days", "30 days"],
        );
        let ratios: Vec<&FeatureSpec> = f.iter().filter(|f| f.ratio.is_some()).collect();
        assert_eq!(
            ratios.iter().map(|f| f.name.as_str()).collect::<Vec<_>>(),
            vec![
                "orders_COUNT_30d_PER_90d",
                "orders_SUM_amount_30d_PER_90d",
                "orders_COUNT_WHERE_channel_web_30d_PER_90d",
            ]
        );
        // last, after everything else
        let first = f.iter().position(|f| f.ratio.is_some()).unwrap();
        assert!(f[first..].iter().all(|f| f.ratio.is_some()));
        // and pointing at the right features, which come before them
        for r in &ratios {
            let (num, den) = r.ratio.unwrap();
            assert!(num < first && den < first);
            assert_eq!(f[num].window.as_deref(), Some("30 days"));
            assert_eq!(f[den].window.as_deref(), Some("90 days"));
            assert_eq!(f[num].primitive.name(), r.primitive.name());
            assert_eq!(f[num].condition, r.condition);
            assert_eq!(f[den].condition, r.condition);
            assert_eq!(f[num].source_column, f[den].source_column);
            assert_eq!(r.depth, 1);
        }
        assert_eq!(ratios[1].primitive_label(), "ratio(sum)");
    }

    #[test]
    fn test_no_ratios_with_one_window() {
        let f = generate_ratios(&["count", "sum"], &[], &["30 days"]);
        assert!(f.iter().all(|f| f.ratio.is_none()));
    }

    fn spec(name: &str, ratio: Option<(usize, usize)>) -> FeatureSpec {
        FeatureSpec {
            name: name.into(),
            primitive: prims(&["count"], true)[0],
            inner: None,
            source_table: t("orders"),
            source_column: "customer_id".into(),
            path: vec![],
            depth: 1,
            description: String::new(),
            window: None,
            condition: None,
            ratio,
            transform: None,
            up: None,
            same: None,
            deviation: None,
            geo: None,
        }
    }

    #[test]
    fn test_prune_plan() {
        let f = vec![
            spec("a", None),
            spec("constant", None),
            spec("dup_of_a", None),
            spec("b", None),
        ];
        // (distinct values counting NULL, hash)
        let stats = [(5, 1), (1, 2), (5, 1), (3, 4)];
        assert_eq!(prune_plan(&f, &stats), vec![true, false, false, true]);
        // all NULL: one "value"
        assert_eq!(prune_plan(&f[..1], &[(1, 9)]), vec![false]);
    }

    #[test]
    fn test_keep_named_keeps_the_named_and_what_they_need() {
        let mut dev = spec("dev", None);
        dev.deviation = Some((2, Some(3)));
        let f = vec![
            spec("a", None),
            spec("b", None),
            spec("mean", None),
            spec("std", None),
            dev,
            spec("r", Some((0, 1))),
        ];
        let names = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert_eq!(
            keep_named(&f, &names(&["a", "dev"])),
            Ok(vec![true, false, true, true, true, false])
        );
        assert_eq!(
            keep_named(&f, &names(&["r"])),
            Ok(vec![true, true, false, false, false, true])
        );
        assert_eq!(
            keep_named(&f, &names(&["a", "nope", "gone"])),
            Err(names(&["nope", "gone"]))
        );
    }

    #[test]
    fn test_prune_keeps_what_a_kept_ratio_needs() {
        let f = vec![
            spec("a", None),
            spec("a_30d", None), // duplicate of a
            spec("a_90d", None), // constant
            spec("ratio", Some((1, 2))),
            spec("dropped_ratio", Some((0, 2))),
        ];
        let stats = [(4, 1), (4, 1), (1, 3), (3, 4), (1, 5)];
        assert_eq!(prune_plan(&f, &stats), vec![true, true, true, true, false]);
    }

    #[test]
    fn test_retain_remaps_ratio_indices() {
        let f = vec![
            spec("x", None),
            spec("a", None),
            spec("b", None),
            spec("r", Some((1, 2))),
        ];
        let kept = retain(f, &[false, true, true, true]);
        assert_eq!(
            kept.iter().map(|f| f.name.as_str()).collect::<Vec<_>>(),
            vec!["a", "b", "r"]
        );
        assert_eq!(kept[2].ratio, Some((0, 1)));
    }

    #[test]
    fn test_aggregated_transforms() {
        let (rels, schema) = shop();
        let windows = vec!["30 days".to_string()];
        let f = generate_features(
            &t("customers"),
            "id",
            &rels,
            &schema,
            &GenOptions {
                agg: &prims(
                    &["count", "sum", "mean", "mode", "percent_true", "first"],
                    true,
                ),
                agg_trans: &prims(&["hour", "is_weekend"], false),
                max_depth: 2,
                windows: &windows,
                ..Default::default()
            },
        )
        .unwrap();
        let at: Vec<&FeatureSpec> = f.iter().filter(|f| f.transform.is_some()).collect();
        assert_eq!(
            at.iter().map(|f| f.name.as_str()).collect::<Vec<_>>(),
            vec![
                // ordered_at only (amount and channel take neither transform); sum, count
                // and first never sit over a transform
                "orders_MEAN_ordered_at_HOUR",
                "orders_MEAN_ordered_at_HOUR_30d",
                "orders_MODE_ordered_at_HOUR",
                "orders_MODE_ordered_at_HOUR_30d",
                "orders_MODE_ordered_at_IS_WEEKEND",
                "orders_MODE_ordered_at_IS_WEEKEND_30d",
                "orders_PERCENT_TRUE_ordered_at_IS_WEEKEND",
                "orders_PERCENT_TRUE_ordered_at_IS_WEEKEND_30d",
            ]
        );
        // after depth 2 (no conditional features here)
        let first = f.iter().position(|f| f.transform.is_some()).unwrap();
        assert_eq!(f[first - 1].depth, 2);
        assert!(f[first..].iter().all(|f| f.transform.is_some()));
        let x = at[0];
        assert_eq!((x.depth, x.path.len()), (1, 1));
        assert_eq!(x.primitive_label(), "mean(hour)");
        assert_eq!(x.source_column, "ordered_at");
    }

    #[test]
    fn test_aggregated_transforms_skip_ignored_columns() {
        let (rels, mut schema) = shop();
        schema
            .ignored
            .insert((t("orders"), "ordered_at".to_string()));
        let f = generate_features(
            &t("customers"),
            "id",
            &rels,
            &schema,
            &GenOptions {
                agg: &prims(&["mean"], true),
                agg_trans: &prims(&["hour"], false),
                max_depth: 1,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(f.iter().all(|f| f.transform.is_none()));
    }

    /// shop() plus customers <- tickets (on id) and customers <- refs (on code)
    fn shop_with_siblings() -> (Vec<Relationship>, SchemaInfo) {
        let (mut rels, mut s) = shop();
        rels.push(rel(3, "customers", "id", "tickets", "customer_id"));
        rels.push(rel(4, "customers", "code", "refs", "cust_code"));
        s.columns
            .get_mut(&t("customers"))
            .unwrap()
            .push(col("code", "text"));
        s.columns.insert(
            t("tickets"),
            vec![
                col("id", "integer"),
                col("customer_id", "integer"),
                col("minutes", "integer"),
            ],
        );
        s.columns.insert(
            t("refs"),
            vec![col("cust_code", "text"), col("weight", "numeric")],
        );
        s.primary_keys
            .insert(t("customers"), vec!["id".to_string()]);
        s.primary_keys.insert(t("tickets"), vec!["id".to_string()]);
        (rels, s)
    }

    fn generate_parents(parents: bool, depth: i32) -> Vec<FeatureSpec> {
        let (rels, schema) = shop_with_siblings();
        generate_features(
            &t("orders"),
            "id",
            &rels,
            &schema,
            &GenOptions {
                agg: &prims(&["count", "sum"], true),
                trans: &prims(&["year"], false),
                parents,
                max_depth: depth,
                ..Default::default()
            },
        )
        .unwrap()
    }

    #[test]
    fn test_parent_features() {
        let f = generate_parents(true, 2);
        assert_eq!(
            names(&f),
            vec![
                "ordered_at_YEAR",
                "items_COUNT",
                "items_SUM_qty",
                // parent transforms: keys (id) skipped, code is text
                "customers_signup_YEAR",
                // parent aggregations: the target table itself is a sibling, refs (on
                // customers.code, not the referenced id) is skipped
                "customers_orders_COUNT",
                "customers_orders_SUM_amount",
                "customers_tickets_COUNT",
                "customers_tickets_SUM_minutes",
            ]
        );
        let tr = &f[3];
        assert_eq!(tr.feature_type(), "transform");
        assert_eq!((tr.depth, tr.source_table.clone()), (1, t("customers")));
        assert_eq!(tr.up.as_ref().map(|r| r.id), Some(1));
        let agg = &f[5];
        assert_eq!(agg.depth, 2);
        assert_eq!(agg.up.as_ref().map(|r| r.id), Some(1));
        assert_eq!(agg.path.iter().map(|r| r.id).collect::<Vec<_>>(), vec![1]);
        assert_eq!(agg.source_table, t("orders"));
        let tickets = &f[6];
        assert_eq!(tickets.path[0].id, 3);
    }

    #[test]
    fn test_parent_features_off_or_shallow() {
        assert!(generate_parents(false, 2).iter().all(|f| f.up.is_none()));
        // depth 1: transforms of parent columns, no parent aggregations
        let f = generate_parents(true, 1);
        let up: Vec<&str> = f
            .iter()
            .filter(|f| f.up.is_some())
            .map(|f| f.name.as_str())
            .collect();
        assert_eq!(up, vec!["customers_signup_YEAR"]);
    }

    #[test]
    fn test_parent_label_disambiguates_repeated_parent() {
        let rels = vec![
            rel(1, "accounts", "id", "transfers", "from_account"),
            rel(2, "accounts", "id", "transfers", "to_account"),
        ];
        let mut s = SchemaInfo::default();
        s.columns.insert(
            t("accounts"),
            vec![col("id", "integer"), col("opened", "date")],
        );
        s.columns.insert(
            t("transfers"),
            vec![
                col("id", "integer"),
                col("from_account", "integer"),
                col("to_account", "integer"),
                col("amount", "numeric"),
            ],
        );
        s.primary_keys.insert(t("accounts"), vec!["id".to_string()]);
        s.primary_keys
            .insert(t("transfers"), vec!["id".to_string()]);
        let f = generate_features(
            &t("transfers"),
            "id",
            &rels,
            &s,
            &GenOptions {
                agg: &prims(&["count"], true),
                trans: &prims(&["year"], false),
                parents: true,
                max_depth: 2,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(
            names(&f),
            vec![
                "accounts_from_account_opened_YEAR",
                "accounts_to_account_opened_YEAR",
                "accounts_from_account_transfers_from_account_COUNT",
                "accounts_from_account_transfers_to_account_COUNT",
                "accounts_to_account_transfers_from_account_COUNT",
                "accounts_to_account_transfers_to_account_COUNT",
            ]
        );
    }

    #[test]
    fn test_num_unique_counts_foreign_keys() {
        let rels = vec![
            rel(1, "customers", "id", "orders", "customer_id"),
            rel(2, "merchants", "id", "orders", "merchant_id"),
        ];
        let mut s = SchemaInfo::default();
        s.columns.insert(t("customers"), vec![col("id", "integer")]);
        s.columns.insert(
            t("orders"),
            vec![
                col("id", "integer"),
                col("customer_id", "integer"),
                col("merchant_id", "integer"),
                col("amount", "numeric"),
            ],
        );
        s.primary_keys.insert(t("orders"), vec!["id".to_string()]);
        let f = generate_features(
            &t("customers"),
            "id",
            &rels,
            &s,
            &GenOptions {
                agg: &prims(&["max", "num_unique"], true),
                max_depth: 1,
                ..Default::default()
            },
        )
        .unwrap();
        // merchant_id: a foreign key to another table, so num_unique (only) counts it;
        // never the key aggregated over (customer_id) or the primary key
        assert_eq!(
            names(&f),
            vec![
                "orders_NUM_UNIQUE_merchant_id",
                "orders_MAX_amount",
                "orders_NUM_UNIQUE_amount"
            ]
        );
    }

    fn generate_fraud(novelty: &[&str], deviations: bool) -> Vec<FeatureSpec> {
        let (rels, mut schema) = shop_with_siblings();
        schema
            .interesting_values
            .insert(t("orders"), vec![("channel".into(), vec!["web".into()])]);
        let novelty: Vec<String> = novelty.iter().map(|s| s.to_string()).collect();
        generate_features(
            &t("orders"),
            "id",
            &rels,
            &schema,
            &GenOptions {
                agg: &prims(&["count", "mean", "std"], true),
                wheres: &prims(&["count"], true),
                parents: true,
                novelty: &novelty,
                deviations,
                max_depth: 2,
                ..Default::default()
            },
        )
        .unwrap()
    }

    #[test]
    fn test_parent_conditional_novelty_and_deviations() {
        let f = generate_fraud(&["channel"], true);
        let n = names(&f);
        let tail = &n[n
            .iter()
            .position(|x| *x == "customers_orders_COUNT")
            .unwrap()..];
        assert_eq!(
            tail,
            vec![
                "customers_orders_COUNT",
                "customers_orders_MEAN_amount",
                "customers_orders_STD_amount",
                "customers_tickets_COUNT",
                "customers_tickets_MEAN_minutes",
                "customers_tickets_STD_minutes",
                // parent conditional aggregation over the target's own table
                "customers_orders_COUNT_WHERE_channel_web",
                // novelty count
                "customers_orders_COUNT_SAME_channel",
                // deviations from the customer's other orders
                "amount_PER_MEAN_customers_orders",
                "amount_ZSCORE_customers_orders",
            ]
        );
        let get = |name: &str| f.iter().find(|x| x.name == name).unwrap();
        let cond = get("customers_orders_COUNT_WHERE_channel_web");
        assert_eq!((cond.depth, cond.up.as_ref().map(|r| r.id)), (2, Some(1)));
        assert!(cond.condition.is_some());
        let nov = get("customers_orders_COUNT_SAME_channel");
        assert_eq!(nov.same.as_deref(), Some("channel"));
        assert_eq!((nov.depth, nov.path[0].id), (2, 1));
        let idx = |name: &str| f.iter().position(|x| x.name == name).unwrap();
        assert_eq!(
            get("amount_PER_MEAN_customers_orders").deviation,
            Some((idx("customers_orders_MEAN_amount"), None))
        );
        assert_eq!(
            get("amount_ZSCORE_customers_orders").deviation,
            Some((
                idx("customers_orders_MEAN_amount"),
                Some(idx("customers_orders_STD_amount"))
            ))
        );
        assert_eq!(
            get("amount_ZSCORE_customers_orders").source_column,
            "amount"
        );
    }

    #[test]
    fn test_no_novelty_or_deviations_unless_asked() {
        let f = generate_fraud(&[], false);
        assert!(f.iter().all(|f| f.same.is_none() && f.deviation.is_none()));
    }

    #[test]
    fn test_prune_keeps_what_a_kept_deviation_needs() {
        let mut dev = spec("dev", None);
        dev.deviation = Some((0, Some(1)));
        let f = vec![spec("mean", None), spec("std", None), dev];
        let stats = [(1, 1), (1, 2), (5, 3)];
        assert_eq!(prune_plan(&f, &stats), vec![true, true, true]);
        let mut shifted = f[2].clone();
        shifted.deviation = Some((1, Some(2)));
        let kept = retain(
            vec![spec("x", None), f[0].clone(), f[1].clone(), shifted],
            &[false, true, true, true],
        );
        assert_eq!(kept[2].deviation, Some((0, Some(1))));
    }

    fn srel(id: i64, other: &str, other_column: &str, radius: f64) -> SpatialRelationship {
        SpatialRelationship {
            id,
            table: t("orders"),
            column: "location".to_string(),
            other: t(other),
            other_column: other_column.to_string(),
            radius,
            name: None,
        }
    }

    /// shop_with_siblings() plus geo columns: orders.location (geography),
    /// customers.home (geometry), and stores (geography location, size, opened_at)
    fn geo_shop() -> (Vec<Relationship>, SchemaInfo) {
        let (rels, mut s) = shop_with_siblings();
        s.columns
            .get_mut(&t("orders"))
            .unwrap()
            .push(col("location", "geography"));
        s.columns
            .get_mut(&t("customers"))
            .unwrap()
            .push(col("home", "geometry"));
        s.columns.insert(
            t("stores"),
            vec![
                col("id", "integer"),
                col("location", "geography"),
                col("entrance", "geometry"),
                col("size", "numeric"),
                col("opened_at", "timestamp with time zone"),
            ],
        );
        s.primary_keys.insert(t("stores"), vec!["id".to_string()]);
        s.time_indexes.insert(t("stores"), "opened_at".to_string());
        (rels, s)
    }

    fn generate_geo(
        spatial: &[SpatialRelationship],
        windows: &[&str],
        ignore: &[(&str, &str)],
    ) -> Vec<FeatureSpec> {
        let (rels, mut schema) = geo_shop();
        for (tbl, c) in ignore {
            schema.ignored.insert((t(tbl), c.to_string()));
        }
        let windows: Vec<String> = windows.iter().map(|s| s.to_string()).collect();
        let pairs = ratio_pairs(&windows);
        generate_features(
            &t("orders"),
            "id",
            &rels,
            &schema,
            &GenOptions {
                agg: &prims(&["count", "mean"], true),
                parents: true,
                spatial,
                max_depth: 2,
                windows: &windows,
                ratio_pairs: &pairs,
                ..Default::default()
            },
        )
        .unwrap()
    }

    fn geo_tail(f: &[FeatureSpec]) -> Vec<&str> {
        let n = names(f);
        let start = n.iter().position(|x| x.contains("WITHIN")).unwrap();
        n[start..].to_vec()
    }

    #[test]
    fn test_geographic_features() {
        let f = generate_geo(
            &[
                srel(1, "stores", "location", 1000.0),
                srel(2, "stores", "location", 500.0),
            ],
            &["30 days"],
            &[],
        );
        assert_eq!(
            geo_tail(&f),
            vec![
                // spatial aggregations: the depth-1 rules over the stores within 1 km
                "stores_WITHIN_1km_COUNT",
                "stores_WITHIN_1km_COUNT_30d",
                "stores_WITHIN_1km_MEAN_size",
                "stores_WITHIN_1km_MEAN_size_30d",
                // nearest: once per (column, other table, other column)
                "stores_NEAREST_DISTANCE",
                "stores_NEAREST_DISTANCE_30d",
                "stores_WITHIN_500m_COUNT",
                "stores_WITHIN_500m_COUNT_30d",
                "stores_WITHIN_500m_MEAN_size",
                "stores_WITHIN_500m_MEAN_size_30d",
                // parent distance: orders.location to customers.home
                "location_DISTANCE_customers_home",
                // travel from the customer's previous order
                "location_DISTANCE_PREV_customers",
                "location_SPEED_PREV_customers",
            ]
        );
        let get = |name: &str| f.iter().find(|x| x.name == name).unwrap();
        let within = get("stores_WITHIN_1km_MEAN_size_30d");
        assert_eq!(within.feature_type(), "aggregation");
        assert_eq!(
            (within.depth, within.source_table.clone()),
            (1, t("stores"))
        );
        assert!(within.path.is_empty() && within.up.is_none());
        assert!(matches!(&within.geo, Some(Geo::Within { rel, .. }) if rel.id == 1));
        let nearest = get("stores_NEAREST_DISTANCE");
        assert_eq!(nearest.feature_type(), "aggregation");
        assert_eq!(nearest.primitive_label(), "nearest_distance");
        assert!(matches!(&nearest.geo, Some(Geo::Nearest { .. })));
        let dist = get("location_DISTANCE_customers_home");
        assert_eq!((dist.depth, dist.source_column.as_str()), (1, "home"));
        assert_eq!(dist.up.as_ref().map(|r| r.id), Some(1));
        assert_eq!(
            dist.geo,
            Some(Geo::Distance {
                column: "location".into(),
                geography: (true, false)
            })
        );
        let speed = get("location_SPEED_PREV_customers");
        assert_eq!((speed.depth, speed.path[0].id), (2, 1));
        assert_eq!(speed.primitive_label(), "speed");
        assert_eq!(
            speed.geo,
            Some(Geo::Prev {
                column: "location".into(),
                geography: true,
                speed: true
            })
        );
    }

    #[test]
    fn test_geo_labels_and_ratios() {
        // two column pairs to stores: {other} gets the other column
        let f = generate_geo(
            &[
                srel(1, "stores", "location", 1000.0),
                srel(2, "stores", "entrance", 0.0),
            ],
            &["7 days", "30 days"],
            &[],
        );
        let n = geo_tail(&f);
        assert!(n.contains(&"stores_location_WITHIN_1km_COUNT_7d"));
        assert!(n.contains(&"stores_location_NEAREST_DISTANCE"));
        assert!(n.contains(&"stores_entrance_WITHIN_0m_COUNT"));
        assert!(n.contains(&"stores_entrance_NEAREST_DISTANCE_30d"));
        // window ratios apply to within features (count, mean), not to nearest
        assert!(n.contains(&"stores_location_WITHIN_1km_COUNT_7d_PER_30d"));
        assert!(n.contains(&"stores_entrance_WITHIN_0m_MEAN_size_7d_PER_30d"));
        assert!(!n.iter().any(|x| x.contains("NEAREST_DISTANCE_7d_PER")));
    }

    #[test]
    fn test_geo_features_respect_ignore_and_parents() {
        let spatial = [srel(1, "stores", "location", 1000.0)];
        let f = generate_geo(&spatial, &[], &[("orders", "location")]);
        assert!(f.iter().all(|f| f.geo.is_none()), "{:?}", names(&f));
        let f = generate_geo(
            &spatial,
            &[],
            &[("stores", "location"), ("customers", "home")],
        );
        assert!(f.iter().all(|f| !matches!(
            f.geo,
            Some(Geo::Within { .. } | Geo::Nearest { .. } | Geo::Distance { .. })
        )));
        // without parents: spatial aggregations only
        let (rels, schema) = geo_shop();
        let f = generate_features(
            &t("orders"),
            "id",
            &rels,
            &schema,
            &GenOptions {
                agg: &prims(&["count"], true),
                spatial: &spatial,
                max_depth: 2,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(
            geo_tail(&f),
            vec!["stores_WITHIN_1km_COUNT", "stores_NEAREST_DISTANCE"]
        );
    }

    #[test]
    fn test_geo_sql() {
        let (rels, schema) = geo_shop();
        let spatial = [
            srel(1, "stores", "entrance", 500.0),
            srel(2, "orders", "location", 0.0),
        ];
        let f = generate_features(
            &t("orders"),
            "id",
            &rels,
            &schema,
            &GenOptions {
                agg: &prims(&["count"], true),
                parents: true,
                spatial: &spatial,
                max_depth: 2,
                ..Default::default()
            },
        )
        .unwrap();
        let sql = crate::sql_gen::SqlGenerator {
            target: &t("orders"),
            target_id: "id",
            features: &f,
            time_indexes: &schema.time_indexes,
            known_after: &schema.known_after,
            event_time_tick: None,
            running_tables: None,
            restrict_running: false,
            duckdb: false,
        }
        .select_query(&crate::sql_gen::CutoffSpec::Single("'2024-01-01'".into()));
        // within: lateral, geometry transformed to geography, NULL when the row has no location
        assert!(
            sql.contains(
                "WHERE ST_DWithin(ST_Transform(child.entrance, 4326)::geography, t.location, 500)"
            ),
            "{}",
            sql
        );
        assert!(sql.contains(
            "CASE WHEN t.location IS NULL THEN NULL ELSE COALESCE(g3.\"stores_WITHIN_500m_COUNT\", 0) END"
        ), "{}", sql);
        assert!(sql.contains("child.opened_at <= '2024-01-01'"), "{}", sql);
        // the target as other table: the row itself left out
        assert!(
            sql.contains("ST_DWithin(child.location, t.location, 0)\n      AND child.id <> t.id"),
            "{}",
            sql
        );
        // nearest
        assert!(sql.contains("ORDER BY ST_Transform(child.entrance, 4326)::geography <-> t.location\n    LIMIT 1"), "{}", sql);
        // parent distance through the parent join
        assert!(sql.contains(
            "ST_Distance(t.location, ST_Transform(p0.home, 4326)::geography) AS \"location_DISTANCE_customers_home\""
        ), "{}", sql);
        // travel: the previous located order of the same customer
        assert!(sql.contains(
            "WHERE child.customer_id = t.customer_id\n      AND child.id <> t.id\n      AND child.location IS NOT NULL\n      AND child.ordered_at < t.ordered_at"
        ), "{}", sql);
        assert!(
            sql.contains("ORDER BY child.ordered_at DESC, child.id DESC\n    LIMIT 1"),
            "{}",
            sql
        );
        assert!(sql.contains(
            "ST_Distance(child.location, t.location) / NULLIF(EXTRACT(EPOCH FROM (t.ordered_at - child.ordered_at)), 0) AS \"location_SPEED_PREV_customers\""
        ), "{}", sql);
    }

    #[test]
    fn test_same_column_features() {
        let (rels, schema) = geo_shop();
        let spatial = [
            srel(1, "orders", "location", 1000.0),
            srel(2, "stores", "location", 500.0),
        ];
        let same = vec!["channel".to_string()];
        let f = generate_features(
            &t("orders"),
            "id",
            &rels,
            &schema,
            &GenOptions {
                agg: &prims(&["count", "mean"], true),
                spatial: &spatial,
                same: &same,
                max_depth: 1,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(
            geo_tail(&f),
            vec![
                "orders_WITHIN_1km_COUNT",
                "orders_WITHIN_1km_MEAN_amount",
                // the other orders nearby with this order's channel; channel itself
                // is not an input
                "orders_WITHIN_1km_COUNT_SAME_channel",
                "orders_WITHIN_1km_MEAN_amount_SAME_channel",
                "orders_NEAREST_DISTANCE",
                // stores has no channel column: no same features
                "stores_WITHIN_500m_COUNT",
                "stores_WITHIN_500m_MEAN_size",
                "stores_NEAREST_DISTANCE",
            ]
        );
        let sf = f
            .iter()
            .find(|x| x.name == "orders_WITHIN_1km_MEAN_amount_SAME_channel")
            .unwrap();
        assert_eq!(sf.same.as_deref(), Some("channel"));
        assert_eq!((sf.depth, sf.source_column.as_str()), (1, "amount"));

        let sql = crate::sql_gen::SqlGenerator {
            target: &t("orders"),
            target_id: "id",
            features: &f,
            time_indexes: &schema.time_indexes,
            known_after: &schema.known_after,
            event_time_tick: None,
            running_tables: None,
            restrict_running: false,
            duckdb: false,
        }
        .select_query(&crate::sql_gen::CutoffSpec::None);
        assert!(
            sql.contains(
                "AVG(CASE WHEN child.channel = t.channel THEN child.amount END) AS \"orders_WITHIN_1km_MEAN_amount_SAME_channel\""
            ),
            "{}",
            sql
        );
        assert!(
            sql.contains(
                "CASE WHEN t.location IS NULL OR t.channel IS NULL THEN NULL ELSE COALESCE("
            ),
            "{}",
            sql
        );
        // no same features without same_columns
        assert!(generate_geo(&spatial, &[], &[])
            .iter()
            .all(|f| f.same.is_none()));
    }

    #[test]
    fn test_window_suffix() {
        assert_eq!(window_to_suffix("30 days"), "30d");
        assert_eq!(window_to_suffix("1 month"), "1m");
        assert_eq!(window_to_suffix("3 months"), "3m");
        assert_eq!(window_to_suffix("1 week"), "1w");
        assert_eq!(window_to_suffix("1 year"), "1y");
    }
}
