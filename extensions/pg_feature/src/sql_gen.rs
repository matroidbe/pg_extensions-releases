//! SQL query generator for feature synthesis
//!
//! One generator renders both the feature matrix and the `_live` view, so a
//! feature's SQL expression is produced the same way for training and serving.
//!
//! Every aggregation feature belongs to a *group* — one relationship path plus
//! one window — and each group becomes one subquery joined to the target:
//! - lateral style (per-entity cutoffs, `now()`): `LEFT JOIN LATERAL (...) ON true`
//! - grouped style (no cutoff, single cutoff): `LEFT JOIN (... GROUP BY key) ON key`

use crate::dfs::{Condition, FeatureSpec, Geo};
use crate::primitives::SqlCtx;
use crate::relationships::Relationship;
use crate::schema::{quote_identifier, TableRef};
use crate::spatial::{geog, SpatialRelationship};
use std::collections::HashMap;

/// How to handle existing output object
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum IfExists {
    Error,
    Replace,
}

impl IfExists {
    pub fn from_str(s: &str) -> Option<Self> {
        match s.to_lowercase().as_str() {
            "error" => Some(IfExists::Error),
            "replace" => Some(IfExists::Replace),
            _ => None,
        }
    }
}

/// The moment features are computed "as of"
#[derive(Debug, Clone)]
pub enum CutoffSpec {
    /// No cutoff - use all data
    None,
    /// Single cutoff for all entities, as a SQL timestamptz expression
    Single(String),
    /// Per-entity cutoffs from a table
    PerEntity {
        table: TableRef,
        id_column: String,
        time_column: String,
    },
    /// `now()` - used for the `_live` view
    Now,
}

impl CutoffSpec {
    /// SQL expression rows are filtered against, if any
    fn filter_expr(&self) -> Option<String> {
        match self {
            CutoffSpec::None => None,
            CutoffSpec::Single(expr) => Some(expr.clone()),
            CutoffSpec::PerEntity { time_column, .. } => {
                Some(format!("ct.{}", quote_identifier(time_column)))
            }
            CutoffSpec::Now => Some("now()".to_string()),
        }
    }

    /// Reference point for windows and `time_since*` (`now()` without a cutoff)
    fn reference_expr(&self) -> String {
        self.filter_expr().unwrap_or_else(|| "now()".to_string())
    }

    /// Per-entity and live queries correlate per target row
    fn is_lateral(&self) -> bool {
        matches!(self, CutoffSpec::PerEntity { .. } | CutoffSpec::Now)
    }
}

/// SQL generator for feature queries
pub struct SqlGenerator<'a> {
    /// Target table to generate features for
    pub target: &'a TableRef,
    /// Primary key column in target
    pub target_id: &'a str,
    /// Features to generate, in output column order
    pub features: &'a [FeatureSpec],
    /// Time index columns by table
    pub time_indexes: &'a HashMap<TableRef, String>,
    /// `known_after` delays (interval text) by table: its rows feed features
    /// only at cutoffs at least this much after their time
    pub known_after: &'a HashMap<TableRef, String>,
}

/// What a group's subquery reads
#[derive(Clone, Copy)]
enum Kind<'f> {
    /// Rows related by `path`
    Rel,
    /// Rows within a spatial relationship's radius; (target, other) geography flags
    Within(&'f SpatialRelationship, (bool, bool)),
    /// The nearest row of a spatial relationship's other table
    Nearest(&'f SpatialRelationship, (bool, bool)),
    /// The previous row under the same parent, through a geo column
    Prev(&'f str, bool),
}

impl<'f> Kind<'f> {
    fn of(f: &'f FeatureSpec) -> Self {
        match &f.geo {
            Some(Geo::Within { rel, geography }) => Kind::Within(rel, *geography),
            Some(Geo::Nearest { rel, geography }) => Kind::Nearest(rel, *geography),
            Some(Geo::Prev {
                column, geography, ..
            }) => Kind::Prev(column, *geography),
            _ => Kind::Rel,
        }
    }

    fn same(self, other: Kind) -> bool {
        match (self, other) {
            (Kind::Rel, Kind::Rel) => true,
            (Kind::Within(a, _), Kind::Within(b, _))
            | (Kind::Nearest(a, _), Kind::Nearest(b, _)) => a.id == b.id,
            (Kind::Prev(a, _), Kind::Prev(b, _)) => a == b,
            _ => false,
        }
    }
}

/// A set of aggregation features sharing a relationship path and window
struct Group<'f> {
    kind: Kind<'f>,
    /// `parent ← target` for parent aggregations
    up: Option<&'f Relationship>,
    path: &'f [Relationship],
    window: Option<&'f str>,
    features: Vec<&'f FeatureSpec>,
}

fn escape_literal(s: &str) -> String {
    s.replace('\'', "''")
}

fn group_alias(idx: usize) -> String {
    format!("g{}", idx)
}

impl<'a> SqlGenerator<'a> {
    /// Statements that create the feature matrix materialized view
    pub fn matrix_statements(
        &self,
        output: &TableRef,
        cutoff: &CutoffSpec,
        if_exists: IfExists,
    ) -> Vec<String> {
        let mut statements = Vec::new();
        if if_exists == IfExists::Replace {
            statements.push(format!(
                "DROP MATERIALIZED VIEW IF EXISTS {} CASCADE",
                output.sql_identifier()
            ));
        }
        statements.push(format!(
            "CREATE MATERIALIZED VIEW {} AS\n{}",
            output.sql_identifier(),
            self.select_query(cutoff)
        ));
        statements
    }

    /// `{output}_train`: the matrix without `cutoff_time`
    pub fn train_view_sql(&self, output: &TableRef) -> String {
        let mut cols = vec![quote_identifier(self.target_id)];
        cols.extend(self.features.iter().map(|f| quote_identifier(&f.name)));
        format!(
            "CREATE VIEW {}.{} AS SELECT {} FROM {}",
            quote_identifier(&output.schema),
            quote_identifier(&format!("{}_train", output.name)),
            cols.join(", "),
            output.sql_identifier()
        )
    }

    /// `{output}_live`: the same features with cutoff `now()`
    pub fn live_view_sql(&self, output: &TableRef) -> String {
        format!(
            "CREATE VIEW {}.{} AS\n{}",
            quote_identifier(&output.schema),
            quote_identifier(&format!("{}_live", output.name)),
            self.select_query(&CutoffSpec::Now)
        )
    }

    /// The SELECT computing every feature as of `cutoff`
    pub fn select_query(&self, cutoff: &CutoffSpec) -> String {
        let filter = cutoff.filter_expr();
        let reference = cutoff.reference_expr();
        let groups = self.groups();

        // Feature -> index of its group
        let mut group_of: HashMap<*const FeatureSpec, usize> = HashMap::new();
        for (i, g) in groups.iter().enumerate() {
            for f in &g.features {
                group_of.insert(*f as *const FeatureSpec, i);
            }
        }

        let mut select = Vec::new();
        match cutoff {
            CutoffSpec::PerEntity {
                id_column,
                time_column,
                ..
            } => {
                select.push(format!(
                    "ct.{} AS {}",
                    quote_identifier(id_column),
                    quote_identifier(self.target_id)
                ));
                select.push(format!(
                    "ct.{} AS cutoff_time",
                    quote_identifier(time_column)
                ));
            }
            _ => select.push(format!(
                "t.{} AS {}",
                quote_identifier(self.target_id),
                quote_identifier(self.target_id)
            )),
        }

        // One join per parent that parent transforms read, in first-use order
        let mut parent_alias: Vec<(&Relationship, String)> = Vec::new();
        for f in self.features.iter().filter(|f| f.path.is_empty()) {
            if let Some(up) = &f.up {
                if !parent_alias.iter().any(|(r, _)| r.id == up.id) {
                    let alias = format!("p{}", parent_alias.len());
                    parent_alias.push((up, alias));
                }
            }
        }

        // Select expressions so far, by feature index: window ratios divide two
        // of them (always earlier features)
        let mut exprs: Vec<String> = Vec::with_capacity(self.features.len());
        for feature in self.features {
            let name = quote_identifier(&feature.name);
            let expr = match group_of.get(&(feature as *const FeatureSpec)) {
                None if feature.ratio.is_some() => {
                    let (num, den) = feature.ratio.unwrap();
                    format!("({})::numeric / NULLIF({}, 0)", exprs[num], exprs[den])
                }
                None if feature.deviation.is_some() => {
                    let (mean, std) = feature.deviation.unwrap();
                    let c = format!("(t.{})::numeric", quote_identifier(&feature.source_column));
                    match std {
                        None => format!("{} / NULLIF(({})::numeric, 0)", c, exprs[mean]),
                        Some(std) => format!(
                            "({} - ({})::numeric) / NULLIF(({})::numeric, 0)",
                            c, exprs[mean], exprs[std]
                        ),
                    }
                }
                None if matches!(feature.geo, Some(Geo::Distance { .. })) => {
                    let Some(Geo::Distance { column, geography }) = &feature.geo else {
                        unreachable!()
                    };
                    let up = feature.up.as_ref().expect("a parent distance has a parent");
                    let alias = parent_alias
                        .iter()
                        .find(|(r, _)| r.id == up.id)
                        .map(|(_, a)| a.as_str())
                        .expect("every parent distance has a parent join");
                    let pair = format!(
                        "{}, {}",
                        geog(&format!("t.{}", quote_identifier(column)), geography.0),
                        geog(
                            &format!("{}.{}", alias, quote_identifier(&feature.source_column)),
                            geography.1
                        )
                    );
                    feature.primitive.to_sql(&SqlCtx {
                        column: &pair,
                        time: None,
                        cutoff: &reference,
                    })
                }
                None => {
                    let table = match &feature.up {
                        Some(up) => parent_alias
                            .iter()
                            .find(|(r, _)| r.id == up.id)
                            .map(|(_, a)| a.as_str())
                            .expect("every parent transform has a parent join"),
                        None => "t",
                    };
                    let col = format!("{}.{}", table, quote_identifier(&feature.source_column));
                    feature.primitive.to_sql(&SqlCtx {
                        column: &col,
                        time: None,
                        cutoff: &reference,
                    })
                }
                Some(&i) => {
                    let col = format!("{}.{}", group_alias(i), name);
                    let col = if feature.inner.is_none() && feature.primitive.is_count() {
                        format!("COALESCE({}, 0)", col)
                    } else {
                        col
                    };
                    // No value, no novelty (or neighbours): NULL rather than 0
                    let mut null_if = Vec::new();
                    if let Some(Geo::Within { rel, .. }) = &feature.geo {
                        null_if.push(rel.column.as_str());
                    }
                    if let Some(c) = &feature.same {
                        null_if.push(c.as_str());
                    }
                    if null_if.is_empty() {
                        col
                    } else {
                        let tests: Vec<String> = null_if
                            .iter()
                            .map(|c| format!("t.{} IS NULL", quote_identifier(c)))
                            .collect();
                        format!(
                            "CASE WHEN {} THEN NULL ELSE {} END",
                            tests.join(" OR "),
                            col
                        )
                    }
                }
            };
            select.push(format!("{} AS {}", expr, name));
            exprs.push(expr);
        }

        let mut sql = format!("SELECT\n    {}", select.join(",\n    "));

        match cutoff {
            CutoffSpec::PerEntity {
                table, id_column, ..
            } => {
                sql.push_str(&format!(
                    "\nFROM {} ct\nJOIN {} t ON t.{} = ct.{}",
                    table.sql_identifier(),
                    self.target.sql_identifier(),
                    quote_identifier(self.target_id),
                    quote_identifier(id_column)
                ));
            }
            _ => sql.push_str(&format!("\nFROM {} t", self.target.sql_identifier())),
        }

        for (up, alias) in &parent_alias {
            sql.push_str(&format!(
                "\nLEFT JOIN {} {a} ON {a}.{} = t.{}",
                up.parent.sql_identifier(),
                quote_identifier(&up.parent_column),
                quote_identifier(&up.child_column),
                a = alias
            ));
        }

        for (i, group) in groups.iter().enumerate() {
            sql.push('\n');
            sql.push_str(&self.group_join(
                group,
                &group_alias(i),
                cutoff.is_lateral(),
                filter.as_deref(),
                &reference,
            ));
        }

        // An entity only exists from its own time index on
        if let (Some(f), Some(tc)) = (&filter, self.time_indexes.get(self.target)) {
            sql.push_str(&format!("\nWHERE t.{} <= {}", quote_identifier(tc), f));
        }

        sql
    }

    /// Aggregation features grouped by (path, window), in first-appearance order
    fn groups(&self) -> Vec<Group<'a>> {
        let mut groups: Vec<Group<'a>> = Vec::new();
        for feature in self.features.iter().filter(|f| {
            let spatial = matches!(f.geo, Some(Geo::Within { .. } | Geo::Nearest { .. }));
            (!f.path.is_empty() || spatial) && f.ratio.is_none() && f.deviation.is_none()
        }) {
            let window = feature.window.as_deref();
            let up = feature.up.as_ref();
            let kind = Kind::of(feature);
            let existing = groups.iter_mut().find(|g| {
                g.kind.same(kind)
                    && g.window == window
                    && g.up.map(|r| r.id) == up.map(|r| r.id)
                    && g.path.len() == feature.path.len()
                    && g.path.iter().zip(&feature.path).all(|(a, b)| a.id == b.id)
            });
            match existing {
                Some(g) => g.features.push(feature),
                None => groups.push(Group {
                    kind,
                    up,
                    path: &feature.path,
                    window,
                    features: vec![feature],
                }),
            }
        }
        groups
    }

    /// Time/window predicates for rows of `table` aliased `alias`
    fn row_filters(
        &self,
        table: &TableRef,
        alias: &str,
        filter: Option<&str>,
        reference: &str,
        window: Option<&str>,
    ) -> Vec<String> {
        let mut preds = Vec::new();
        if let Some(tc) = self.time_indexes.get(table) {
            let col = format!("{}.{}", alias, quote_identifier(tc));
            if let Some(f) = filter {
                // the delay moves the cutoff, not the column: an index on it still applies
                match self.known_after.get(table) {
                    Some(delay) => preds.push(format!(
                        "{} <= ({} - '{}'::interval)",
                        col,
                        f,
                        escape_literal(delay)
                    )),
                    None => preds.push(format!("{} <= {}", col, f)),
                }
            }
            if let Some(w) = window {
                preds.push(format!(
                    "{} > ({} - '{}'::interval)",
                    col,
                    reference,
                    escape_literal(w)
                ));
            }
        }
        preds
    }

    fn time_col(&self, table: &TableRef, alias: &str) -> Option<String> {
        self.time_indexes
            .get(table)
            .map(|tc| format!("{}.{}", alias, quote_identifier(tc)))
    }

    /// Render a primitive against a column of `table` aliased `alias`
    fn render(
        &self,
        prim: crate::primitives::Prim,
        table: &TableRef,
        alias: &str,
        column: &str,
        reference: &str,
    ) -> String {
        let col = format!("{}.{}", alias, quote_identifier(column));
        let time = self.time_col(table, alias);
        prim.to_sql(&SqlCtx {
            column: &col,
            time: time.as_deref(),
            cutoff: reference,
        })
    }

    /// Render a conditional aggregation: input column and time index only
    /// keep their value on matching rows, so the (NULL-ignoring) aggregate
    /// sees just those rows
    fn render_where(
        &self,
        f: &FeatureSpec,
        table: &TableRef,
        cond: &Condition,
        reference: &str,
    ) -> String {
        let predicate = format!(
            "child.{} = '{}'",
            quote_identifier(&cond.column),
            escape_literal(&cond.value)
        );
        self.render_only(f, table, &predicate, reference)
    }

    /// Render an aggregation over just the child rows matching `predicate`
    fn render_only(
        &self,
        f: &FeatureSpec,
        table: &TableRef,
        predicate: &str,
        reference: &str,
    ) -> String {
        let only = |expr: String| format!("CASE WHEN {} THEN {} END", predicate, expr);
        let col = only(format!("child.{}", quote_identifier(&f.source_column)));
        let time = self.time_col(table, "child").map(only);
        f.primitive.to_sql(&SqlCtx {
            column: &col,
            time: time.as_deref(),
            cutoff: reference,
        })
    }

    /// The join for one aggregation group
    fn group_join(
        &self,
        group: &Group,
        alias: &str,
        lateral: bool,
        filter: Option<&str>,
        reference: &str,
    ) -> String {
        match group.kind {
            Kind::Rel => {}
            Kind::Within(..) | Kind::Nearest(..) => {
                return self.spatial_join(group, alias, filter, reference)
            }
            Kind::Prev(column, geography) => {
                return self.prev_join(group, alias, column, geography, filter, reference)
            }
        }
        let rel = &group.path[0];
        let child = &rel.child;
        let fk = format!("child.{}", quote_identifier(&rel.child_column));
        // A parent aggregation reaches the parent's rows through the target's
        // foreign key, and is lateral so the target row can leave itself out
        let (parent_key, lateral) = match group.up {
            Some(up) => (format!("t.{}", quote_identifier(&up.child_column)), true),
            None => (
                format!("t.{}", quote_identifier(&rel.parent_column)),
                lateral,
            ),
        };

        let mut child_preds = Vec::new();
        if lateral {
            child_preds.push(format!("{} = {}", fk, parent_key));
        }
        if group.up.is_some() && child == self.target {
            let id = quote_identifier(self.target_id);
            child_preds.push(format!("child.{} <> t.{}", id, id));
        }
        child_preds.extend(self.row_filters(child, "child", filter, reference, group.window));
        let child_where = if child_preds.is_empty() {
            String::new()
        } else {
            format!("\n    WHERE {}", child_preds.join("\n      AND "))
        };

        let body = if group.path.len() == 1 {
            let mut cols = Vec::new();
            if !lateral {
                cols.push(format!("{} AS __key", fk));
            }
            for f in &group.features {
                let expr = match (&f.condition, f.transform) {
                    _ if f.same.is_some() => {
                        let c = quote_identifier(f.same.as_deref().unwrap());
                        self.render_only(f, child, &format!("child.{} = t.{}", c, c), reference)
                    }
                    (Some(c), _) => self.render_where(f, child, c, reference),
                    (None, Some(trans)) => {
                        let col = trans.to_sql(&SqlCtx {
                            column: &format!("child.{}", quote_identifier(&f.source_column)),
                            time: None,
                            cutoff: reference,
                        });
                        let time = self.time_col(child, "child");
                        f.primitive.to_sql(&SqlCtx {
                            column: &col,
                            time: time.as_deref(),
                            cutoff: reference,
                        })
                    }
                    (None, None) => {
                        self.render(f.primitive, child, "child", &f.source_column, reference)
                    }
                };
                cols.push(format!("{} AS {}", expr, quote_identifier(&f.name)));
            }
            let mut body = format!(
                "SELECT {}\n    FROM {} child{}",
                cols.join(",\n           "),
                child.sql_identifier(),
                child_where
            );
            if !lateral {
                body.push_str(&format!("\n    GROUP BY {}", fk));
            }
            body
        } else {
            self.depth2_body(group, lateral, filter, reference, &fk, &child_where)
        };

        if lateral {
            format!("LEFT JOIN LATERAL (\n    {}\n) {} ON true", body, alias)
        } else {
            format!(
                "LEFT JOIN (\n    {}\n) {} ON {}.__key = {}",
                body, alias, alias, parent_key
            )
        }
    }

    /// The rows of a spatial relationship's other table within its radius
    /// (aggregated), or the nearest one; always lateral
    fn spatial_join(
        &self,
        group: &Group,
        alias: &str,
        filter: Option<&str>,
        reference: &str,
    ) -> String {
        let (rel, geography, nearest) = match group.kind {
            Kind::Within(rel, g) => (rel, g, false),
            Kind::Nearest(rel, g) => (rel, g, true),
            _ => unreachable!("a spatial group"),
        };
        let other = &rel.other;
        let theirs = geog(
            &format!("child.{}", quote_identifier(&rel.other_column)),
            geography.1,
        );
        let ours = geog(&format!("t.{}", quote_identifier(&rel.column)), geography.0);
        let mut preds = vec![if nearest {
            format!("child.{} IS NOT NULL", quote_identifier(&rel.other_column))
        } else {
            format!("ST_DWithin({}, {}, {})", theirs, ours, rel.radius)
        }];
        if other == self.target {
            let id = quote_identifier(self.target_id);
            preds.push(format!("child.{} <> t.{}", id, id));
        }
        preds.extend(self.row_filters(other, "child", filter, reference, group.window));
        let pair = format!("{}, {}", theirs, ours);
        let cols: Vec<String> = group
            .features
            .iter()
            .map(|f| {
                let expr = if nearest {
                    f.primitive.to_sql(&SqlCtx {
                        column: &pair,
                        time: None,
                        cutoff: reference,
                    })
                } else if let Some(c) = &f.same {
                    let c = quote_identifier(c);
                    self.render_only(f, other, &format!("child.{} = t.{}", c, c), reference)
                } else {
                    self.render(f.primitive, other, "child", &f.source_column, reference)
                };
                format!("{} AS {}", expr, quote_identifier(&f.name))
            })
            .collect();
        let mut body = format!(
            "SELECT {}\n    FROM {} child\n    WHERE {}",
            cols.join(",\n           "),
            other.sql_identifier(),
            preds.join("\n      AND ")
        );
        if nearest {
            body.push_str(&format!(
                "\n    ORDER BY {} <-> {}\n    LIMIT 1",
                theirs, ours
            ));
        }
        format!("LEFT JOIN LATERAL (\n    {}\n) {} ON true", body, alias)
    }

    /// The previous row of the target under the same parent with a value in
    /// the geo column: distance and speed from it
    fn prev_join(
        &self,
        group: &Group,
        alias: &str,
        column: &str,
        geography: bool,
        filter: Option<&str>,
        reference: &str,
    ) -> String {
        let up = &group.path[0];
        let tc = quote_identifier(
            self.time_indexes
                .get(self.target)
                .expect("travel features need the target's time index"),
        );
        let fk = quote_identifier(&up.child_column);
        let id = quote_identifier(self.target_id);
        let col = quote_identifier(column);
        let mut preds = vec![
            format!("child.{} = t.{}", fk, fk),
            format!("child.{} <> t.{}", id, id),
            format!("child.{} IS NOT NULL", col),
            format!("child.{} < t.{}", tc, tc),
        ];
        preds.extend(self.row_filters(self.target, "child", filter, reference, None));
        let pair = format!(
            "{}, {}",
            geog(&format!("child.{}", col), geography),
            geog(&format!("t.{}", col), geography)
        );
        let seconds = format!("EXTRACT(EPOCH FROM (t.{} - child.{}))", tc, tc);
        let cols: Vec<String> = group
            .features
            .iter()
            .map(|f| {
                let expr = f.primitive.to_sql(&SqlCtx {
                    column: &pair,
                    time: Some(&seconds),
                    cutoff: reference,
                });
                format!("{} AS {}", expr, quote_identifier(&f.name))
            })
            .collect();
        format!(
            "LEFT JOIN LATERAL (\n    SELECT {}\n    FROM {} child\n    WHERE {}\n    ORDER BY child.{} DESC, child.{} DESC\n    LIMIT 1\n) {} ON true",
            cols.join(",\n           "),
            self.target.sql_identifier(),
            preds.join("\n      AND "),
            tc,
            id,
            alias
        )
    }

    /// Two-level aggregation: grandchild rows per child row, then per target row
    fn depth2_body(
        &self,
        group: &Group,
        lateral: bool,
        filter: Option<&str>,
        reference: &str,
        fk: &str,
        child_where: &str,
    ) -> String {
        let child = &group.path[0].child;
        let gc_rel = &group.path[1];
        let gc = &gc_rel.child;
        let child_key = format!("child.{}", quote_identifier(&gc_rel.parent_column));

        // Inner aggregations, deduplicated across outer primitives
        let mut inner: Vec<(String, String)> = Vec::new(); // (sql, alias)
        let mut inner_alias_of = Vec::new();
        for f in &group.features {
            let prim = f.inner.expect("depth-2 feature has an inner primitive");
            let sql = self.render(prim, gc, "gc", &f.source_column, reference);
            let idx = match inner.iter().position(|(s, _)| *s == sql) {
                Some(i) => i,
                None => {
                    inner.push((sql, format!("i{}", inner.len())));
                    inner.len() - 1
                }
            };
            inner_alias_of.push(idx);
        }

        let mut on = vec![format!(
            "gc.{} = {}",
            quote_identifier(&gc_rel.child_column),
            child_key
        )];
        on.extend(self.row_filters(gc, "gc", filter, reference, group.window));

        let mut inner_cols = Vec::new();
        if !lateral {
            inner_cols.push(format!("{} AS __key", fk));
        }
        inner_cols.extend(inner.iter().map(|(sql, a)| format!("{} AS {}", sql, a)));
        let mut group_by = vec![child_key.clone()];
        if !lateral {
            group_by.insert(0, fk.to_string());
        }
        let inner_sql = format!(
            "SELECT {}\n        FROM {} child\n        LEFT JOIN {} gc ON {}{}\n        GROUP BY {}",
            inner_cols.join(", "),
            child.sql_identifier(),
            gc.sql_identifier(),
            on.join(" AND "),
            child_where.replace("\n    ", "\n        "),
            group_by.join(", ")
        );

        let mut outer_cols = Vec::new();
        if !lateral {
            outer_cols.push("c.__key".to_string());
        }
        for (f, idx) in group.features.iter().zip(&inner_alias_of) {
            let col = format!("c.{}", inner[*idx].1);
            outer_cols.push(format!(
                "{} AS {}",
                f.primitive.to_sql(&SqlCtx {
                    column: &col,
                    time: None,
                    cutoff: reference,
                }),
                quote_identifier(&f.name)
            ));
        }
        let mut body = format!(
            "SELECT {}\n    FROM (\n        {}\n    ) c",
            outer_cols.join(",\n           "),
            inner_sql
        );
        if !lateral {
            body.push_str("\n    GROUP BY c.__key");
        }
        body
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::primitives::{get_primitives_by_name, Prim};

    fn prim(name: &str) -> Prim {
        get_primitives_by_name(&[name.to_string()], true)
            .or_else(|_| get_primitives_by_name(&[name.to_string()], false))
            .unwrap()[0]
    }

    fn rel(id: i64, parent: &str, pcol: &str, child: &str, ccol: &str) -> Relationship {
        Relationship {
            id,
            parent: TableRef::new("public", parent),
            parent_column: pcol.to_string(),
            child: TableRef::new("public", child),
            child_column: ccol.to_string(),
            name: None,
        }
    }

    fn feature(
        name: &str,
        p: &str,
        path: Vec<Relationship>,
        column: &str,
        window: Option<&str>,
    ) -> FeatureSpec {
        let depth = path.len() as i32;
        FeatureSpec {
            name: name.to_string(),
            primitive: prim(p),
            inner: None,
            source_table: path
                .last()
                .map(|r| r.child.clone())
                .unwrap_or_else(|| TableRef::new("public", "customers")),
            source_column: column.to_string(),
            path,
            depth,
            description: String::new(),
            window: window.map(str::to_string),
            condition: None,
            ratio: None,
            transform: None,
            up: None,
            same: None,
            deviation: None,
            geo: None,
        }
    }

    fn orders() -> Relationship {
        rel(1, "customers", "id", "orders", "customer_id")
    }

    fn items() -> Relationship {
        rel(2, "orders", "order_id", "items", "order_id")
    }

    fn time_indexes() -> HashMap<TableRef, String> {
        let mut m = HashMap::new();
        m.insert(TableRef::new("public", "orders"), "ordered_at".to_string());
        m.insert(TableRef::new("public", "items"), "added_at".to_string());
        m
    }

    fn features() -> Vec<FeatureSpec> {
        let mut d2 = feature(
            "orders_MEAN_items_SUM_qty",
            "mean",
            vec![orders(), items()],
            "qty",
            None,
        );
        d2.inner = Some(prim("sum"));
        vec![
            feature("signup_YEAR", "year", vec![], "signup", None),
            feature("orders_COUNT", "count", vec![orders()], "customer_id", None),
            feature("orders_SUM_amount", "sum", vec![orders()], "amount", None),
            feature(
                "orders_SUM_amount_30d",
                "sum",
                vec![orders()],
                "amount",
                Some("30 days"),
            ),
            d2,
        ]
    }

    fn per_entity() -> CutoffSpec {
        CutoffSpec::PerEntity {
            table: TableRef::new("pgft", "_cutoffs_p"),
            id_column: "id".to_string(),
            time_column: "cutoff_time".to_string(),
        }
    }

    fn generator<'a>(
        target: &'a TableRef,
        features: &'a [FeatureSpec],
        ti: &'a HashMap<TableRef, String>,
    ) -> SqlGenerator<'a> {
        SqlGenerator {
            target,
            target_id: "id",
            features,
            time_indexes: ti,
            known_after: Box::leak(Box::default()),
        }
    }

    #[test]
    fn test_known_after_delays_rows_feeding_features() {
        let target = TableRef::new("public", "customers");
        let feats = features();
        let mut ti = time_indexes();
        ti.insert(target.clone(), "signup".to_string());
        let mut ka = HashMap::new();
        ka.insert(TableRef::new("public", "orders"), "1 day".to_string());
        ka.insert(target.clone(), "2 days".to_string());
        let sql = SqlGenerator {
            known_after: &ka,
            ..generator(&target, &feats, &ti)
        }
        .select_query(&per_entity());
        // an order counts from a day after it was placed
        assert!(
            sql.contains("child.ordered_at <= (ct.cutoff_time - '1 day'::interval)"),
            "{sql}"
        );
        assert!(!sql.contains("child.ordered_at <= ct.cutoff_time"), "{sql}");
        // windows still measure from when it was placed
        assert!(sql.contains("child.ordered_at > (ct.cutoff_time - '30 days'::interval)"));
        // a table without a delay, and the target's own rows, are unchanged
        assert!(sql.contains("gc.added_at <= ct.cutoff_time"), "{sql}");
        assert!(sql.ends_with("\nWHERE t.signup <= ct.cutoff_time"), "{sql}");
    }

    /// Column list of a SELECT, in order
    fn output_columns(sql: &str) -> Vec<String> {
        let head = sql.split("\nFROM").next().unwrap();
        head.lines()
            .skip(1)
            .map(|l| {
                let l = l.trim().trim_end_matches(',');
                l.rsplit(" AS ").next().unwrap().to_string()
            })
            .collect()
    }

    #[test]
    fn test_if_exists_from_str() {
        assert_eq!(IfExists::from_str("error"), Some(IfExists::Error));
        assert_eq!(IfExists::from_str("replace"), Some(IfExists::Replace));
        assert_eq!(IfExists::from_str("invalid"), None);
    }

    #[test]
    fn test_matrix_and_live_share_aggregation_expressions() {
        let target = TableRef::new("public", "customers");
        let feats = features();
        let ti = time_indexes();
        let g = generator(&target, &feats, &ti);
        let matrix = g.select_query(&per_entity());
        let live = g.select_query(&CutoffSpec::Now);

        // Same expressions, only the cutoff reference differs
        assert_eq!(
            matrix.replace("ct.cutoff_time", "now()").replace(
                "SELECT\n    ct.id AS id,\n    now() AS cutoff_time,",
                "SELECT\n    t.id AS id,"
            ),
            live.replace(
                "\nFROM public.customers t",
                "\nFROM pgft._cutoffs_p ct\nJOIN public.customers t ON t.id = ct.id"
            )
        );
        // COUNT is a row count over the key, in both
        assert!(matrix.contains("COUNT(child.customer_id) AS \"orders_COUNT\""));
        assert!(!matrix.contains("COUNT(*)"));
    }

    #[test]
    fn test_column_order_follows_features() {
        let target = TableRef::new("public", "customers");
        let feats = features();
        let ti = time_indexes();
        let g = generator(&target, &feats, &ti);
        let expected = [
            "id",
            "cutoff_time",
            "\"signup_YEAR\"",
            "\"orders_COUNT\"",
            "\"orders_SUM_amount\"",
            "\"orders_SUM_amount_30d\"",
            "\"orders_MEAN_items_SUM_qty\"",
        ];
        assert_eq!(output_columns(&g.select_query(&per_entity())), expected);
        let live: Vec<_> = expected
            .iter()
            .copied()
            .filter(|c| *c != "cutoff_time")
            .collect();
        assert_eq!(output_columns(&g.select_query(&CutoffSpec::Now)), live);
        // Deterministic across runs
        assert_eq!(g.select_query(&per_entity()), g.select_query(&per_entity()));
    }

    #[test]
    fn test_depth2_features_are_computed() {
        let target = TableRef::new("public", "customers");
        let feats = features();
        let ti = time_indexes();
        let sql = generator(&target, &feats, &ti).select_query(&per_entity());
        assert!(
            sql.contains("AVG(c.i0) AS \"orders_MEAN_items_SUM_qty\""),
            "{sql}"
        );
        assert!(sql.contains("SUM(gc.qty) AS i0"), "{sql}");
        assert!(sql.contains("LEFT JOIN public.items gc ON gc.order_id = child.order_id"));
        // cutoff applies to both levels
        assert!(sql.contains("gc.added_at <= ct.cutoff_time"));
        assert!(sql.contains("child.ordered_at <= ct.cutoff_time"));
    }

    #[test]
    fn test_windows_apply_without_per_entity_cutoff() {
        let target = TableRef::new("public", "customers");
        let feats = features();
        let ti = time_indexes();
        let g = generator(&target, &feats, &ti);

        let single = g.select_query(&CutoffSpec::Single(
            "'2024-04-01T00:00:00Z'::timestamptz".to_string(),
        ));
        assert!(single.contains(
            "child.ordered_at > ('2024-04-01T00:00:00Z'::timestamptz - '30 days'::interval)"
        ));
        assert!(single.contains("child.ordered_at <= '2024-04-01T00:00:00Z'::timestamptz"));

        let none = g.select_query(&CutoffSpec::None);
        assert!(none.contains("child.ordered_at > (now() - '30 days'::interval)"));
        assert!(!none.contains("<= now()"));
    }

    #[test]
    fn test_grouped_style_joins_on_parent_column() {
        let target = TableRef::new("public", "customers");
        let r = rel(1, "customers", "customer_code", "orders", "cust_code");
        let feats = vec![feature("orders_SUM_amount", "sum", vec![r], "amount", None)];
        let ti = HashMap::new();
        let sql = generator(&target, &feats, &ti).select_query(&CutoffSpec::None);
        assert!(sql.contains("child.cust_code AS __key"), "{sql}");
        assert!(sql.contains("GROUP BY child.cust_code"));
        assert!(sql.contains(") g0 ON g0.__key = t.customer_code"), "{sql}");
        assert!(!sql.contains("LATERAL"));
    }

    #[test]
    fn test_count_coalesced_in_both_styles() {
        let target = TableRef::new("public", "customers");
        let feats = features();
        let ti = time_indexes();
        let g = generator(&target, &feats, &ti);
        for cutoff in [CutoffSpec::None, per_entity()] {
            let sql = g.select_query(&cutoff);
            assert!(sql.contains("COALESCE(g0.\"orders_COUNT\", 0) AS \"orders_COUNT\""));
            assert!(sql.contains("g0.\"orders_SUM_amount\" AS \"orders_SUM_amount\""));
        }
    }

    #[test]
    fn test_target_time_index_limits_rows_to_existing_entities() {
        let target = TableRef::new("public", "customers");
        let feats = features();
        let mut ti = time_indexes();
        ti.insert(target.clone(), "signup".to_string());
        let g = generator(&target, &feats, &ti);
        assert!(g
            .select_query(&per_entity())
            .ends_with("\nWHERE t.signup <= ct.cutoff_time"));
        assert!(!g.select_query(&CutoffSpec::None).contains("WHERE t.signup"));
    }

    #[test]
    fn test_time_since_transform_uses_cutoff() {
        let target = TableRef::new("public", "customers");
        let feats = vec![feature(
            "signup_TIME_SINCE",
            "time_since",
            vec![],
            "signup",
            None,
        )];
        let ti = HashMap::new();
        let sql = generator(&target, &feats, &ti).select_query(&per_entity());
        assert!(sql.contains("EXTRACT(EPOCH FROM (ct.cutoff_time - t.signup))"));
    }

    #[test]
    fn test_conditional_feature_filters_input_and_time() {
        let target = TableRef::new("public", "customers");
        let cond = |mut f: FeatureSpec| {
            f.condition = Some(crate::dfs::Condition {
                column: "status".to_string(),
                value: "it's".to_string(),
            });
            f
        };
        let feats = vec![
            feature("orders_COUNT", "count", vec![orders()], "customer_id", None),
            cond(feature(
                "orders_COUNT_WHERE_status_x",
                "count",
                vec![orders()],
                "customer_id",
                None,
            )),
            cond(feature(
                "orders_TIME_SINCE_LAST_WHERE_status_x",
                "time_since_last",
                vec![orders()],
                "ordered_at",
                None,
            )),
        ];
        let ti = time_indexes();
        for cutoff in [CutoffSpec::None, per_entity(), CutoffSpec::Now] {
            let sql = generator(&target, &feats, &ti).select_query(&cutoff);
            let when = "CASE WHEN child.status = 'it''s' THEN";
            assert!(
                sql.contains(&format!(
                    "COUNT({when} child.customer_id END) AS \"orders_COUNT_WHERE_status_x\""
                )),
                "{sql}"
            );
            // the time index is filtered too, so time primitives see only matching rows
            assert!(
                sql.contains(&format!("MAX({when} child.ordered_at END)")),
                "{sql}"
            );
            // same group as the unconditional count: one join
            assert_eq!(sql.matches("public.orders child").count(), 1, "{sql}");
            assert!(sql.contains(
                "COALESCE(g0.\"orders_COUNT_WHERE_status_x\", 0) AS \"orders_COUNT_WHERE_status_x\""
            ));
        }
    }

    #[test]
    fn test_window_ratio_divides_select_expressions() {
        let target = TableRef::new("public", "customers");
        let mut ratio = feature(
            "orders_COUNT_30d_PER_90d",
            "count",
            vec![orders()],
            "customer_id",
            None,
        );
        ratio.ratio = Some((0, 1));
        let feats = vec![
            feature(
                "orders_COUNT_30d",
                "count",
                vec![orders()],
                "customer_id",
                Some("30 days"),
            ),
            feature(
                "orders_COUNT_90d",
                "count",
                vec![orders()],
                "customer_id",
                Some("90 days"),
            ),
            ratio,
        ];
        let ti = time_indexes();
        for cutoff in [CutoffSpec::None, per_entity(), CutoffSpec::Now] {
            let sql = generator(&target, &feats, &ti).select_query(&cutoff);
            assert!(
                sql.contains(
                    "(COALESCE(g0.\"orders_COUNT_30d\", 0))::numeric / NULLIF(COALESCE(g1.\"orders_COUNT_90d\", 0), 0) AS \"orders_COUNT_30d_PER_90d\""
                ),
                "{sql}"
            );
            // computed outside the aggregation groups: two joins, not three
            assert_eq!(sql.matches("public.orders child").count(), 2, "{sql}");
            assert_eq!(
                sql.matches("AS \"orders_COUNT_30d_PER_90d\"").count(),
                1,
                "{sql}"
            );
        }
    }

    #[test]
    fn test_aggregated_transform_renders_transform_inside_aggregate() {
        let target = TableRef::new("public", "customers");
        let mut f = feature(
            "orders_MEAN_ordered_at_TIME_SINCE",
            "mean",
            vec![orders()],
            "ordered_at",
            None,
        );
        f.transform = Some(prim("time_since"));
        let feats = vec![f];
        let ti = time_indexes();
        let sql = generator(&target, &feats, &ti).select_query(&per_entity());
        assert!(
            sql.contains(
                "AVG(EXTRACT(EPOCH FROM (ct.cutoff_time - child.ordered_at))) AS \"orders_MEAN_ordered_at_TIME_SINCE\""
            ),
            "{sql}"
        );
    }

    #[test]
    fn test_parent_features_sql() {
        let target = TableRef::new("public", "orders");
        let up = rel(1, "customers", "id", "orders", "customer_id");
        let tickets = rel(3, "customers", "id", "tickets", "customer_id");
        let mut tr = feature("customers_signup_YEAR", "year", vec![], "signup", None);
        tr.up = Some(up.clone());
        tr.source_table = TableRef::new("public", "customers");
        tr.depth = 1;
        let mut own = feature(
            "customers_orders_COUNT",
            "count",
            vec![up.clone()],
            "customer_id",
            None,
        );
        own.up = Some(up.clone());
        let mut other = feature(
            "customers_tickets_COUNT",
            "count",
            vec![tickets],
            "customer_id",
            None,
        );
        other.up = Some(up.clone());
        let feats = vec![tr, own, other];
        let ti = time_indexes();
        for cutoff in [CutoffSpec::None, per_entity(), CutoffSpec::Now] {
            let sql = generator(&target, &feats, &ti).select_query(&cutoff);
            assert!(
                sql.contains("EXTRACT(YEAR FROM p0.signup) AS \"customers_signup_YEAR\""),
                "{sql}"
            );
            assert!(
                sql.contains("LEFT JOIN public.customers p0 ON p0.id = t.customer_id"),
                "{sql}"
            );
            // always lateral, and the target row never sees itself
            assert!(
                sql.contains("FROM public.orders child\n    WHERE child.customer_id = t.customer_id\n      AND child.id <> t.id"),
                "{sql}"
            );
            assert!(
                sql.contains(
                    "FROM public.tickets child\n    WHERE child.customer_id = t.customer_id\n"
                ),
                "{sql}"
            );
            assert!(!sql.contains("tickets child\n    WHERE child.customer_id = t.customer_id\n      AND child.id <> t.id"));
            assert_eq!(sql.matches("LEFT JOIN LATERAL").count(), 2, "{sql}");
            assert!(
                sql.contains("COALESCE(g0.\"customers_orders_COUNT\", 0)"),
                "{sql}"
            );
        }
    }

    #[test]
    fn test_novelty_and_deviation_sql() {
        let target = TableRef::new("public", "orders");
        let up = rel(1, "customers", "id", "orders", "customer_id");
        let parent = |name: &str, p: &str, column: &str| {
            let mut f = feature(name, p, vec![up.clone()], column, None);
            f.up = Some(up.clone());
            f
        };
        let mut nov = parent(
            "customers_orders_COUNT_SAME_device_id",
            "count",
            "customer_id",
        );
        nov.same = Some("device_id".to_string());
        let mut z = feature(
            "amount_ZSCORE_customers_orders",
            "mean",
            vec![up.clone()],
            "amount",
            None,
        );
        z.up = Some(up.clone());
        z.deviation = Some((0, Some(1)));
        let mut pm = z.clone();
        pm.name = "amount_PER_MEAN_customers_orders".to_string();
        pm.deviation = Some((0, None));
        let feats = vec![
            parent("customers_orders_MEAN_amount", "mean", "amount"),
            parent("customers_orders_STD_amount", "std", "amount"),
            nov,
            z,
            pm,
        ];
        let ti = time_indexes();
        for cutoff in [CutoffSpec::None, per_entity(), CutoffSpec::Now] {
            let sql = generator(&target, &feats, &ti).select_query(&cutoff);
            assert!(
                sql.contains("COUNT(CASE WHEN child.device_id = t.device_id THEN child.customer_id END) AS \"customers_orders_COUNT_SAME_device_id\""),
                "{sql}"
            );
            assert!(
                sql.contains("CASE WHEN t.device_id IS NULL THEN NULL ELSE COALESCE(g0.\"customers_orders_COUNT_SAME_device_id\", 0) END AS"),
                "{sql}"
            );
            assert!(
                sql.contains("((t.amount)::numeric - (g0.\"customers_orders_MEAN_amount\")::numeric) / NULLIF((g0.\"customers_orders_STD_amount\")::numeric, 0) AS \"amount_ZSCORE_customers_orders\""),
                "{sql}"
            );
            assert!(
                sql.contains("(t.amount)::numeric / NULLIF((g0.\"customers_orders_MEAN_amount\")::numeric, 0) AS \"amount_PER_MEAN_customers_orders\""),
                "{sql}"
            );
            // derived features join nothing: one parent group
            assert_eq!(sql.matches("LEFT JOIN LATERAL").count(), 1, "{sql}");
        }
    }

    #[test]
    fn test_train_view_lists_features_in_order() {
        let target = TableRef::new("public", "customers");
        let feats = features();
        let ti = time_indexes();
        let sql = generator(&target, &feats, &ti).train_view_sql(&TableRef::new("ml", "f"));
        assert_eq!(
            sql,
            "CREATE VIEW ml.f_train AS SELECT id, \"signup_YEAR\", \"orders_COUNT\", \
             \"orders_SUM_amount\", \"orders_SUM_amount_30d\", \"orders_MEAN_items_SUM_qty\" \
             FROM ml.f"
        );
    }
}
