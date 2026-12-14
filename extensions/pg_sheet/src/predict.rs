//! Predictions of pg_augur models in formulas: `PREDICT` and
//! `PREDICT.PROBA`. See design/pg_sheet/simulation.md.
//!
//! pg_sheet does not require pg_augur; formulas that use it need its
//! functions, found by name in its fixed schema `pgaugur`.

use pgrx::prelude::*;

/// A pg_augur project, as a formula needs it.
pub struct Project {
    pub classification: bool,
    pub features: Vec<String>,
    /// Classes of the deployed model, in the order of its probabilities.
    pub classes: Vec<String>,
}

fn error(e: impl ToString) -> String {
    e.to_string()
}

/// pg_augur's prediction functions must be there.
pub fn require_pg_augur() -> Result<(), String> {
    let there = Spi::get_one::<bool>(
        "SELECT pg_catalog.to_regprocedure('pgaugur.predict_row(text,jsonb)') IS NOT NULL",
    )
    .map_err(error)?
    .unwrap_or(false);
    if there {
        Ok(())
    } else {
        Err("PREDICT needs the pg_augur extension: CREATE EXTENSION pg_augur".to_string())
    }
}

/// The project `name` and its deployed model.
#[cfg_attr(test, allow(dead_code))]
pub fn project(name: &str) -> Result<Project, String> {
    require_pg_augur()?;
    let found = Spi::connect(|client| {
        let rows = client.select(
            "SELECT p.task, p.feature_columns, m.label_classes
             FROM pgaugur.projects p
             LEFT JOIN pgaugur.models m ON m.project_id = p.id AND m.deployed
             WHERE p.name = $1",
            None,
            &[name.into()],
        )?;
        let mut found = None;
        for row in rows {
            let task: Option<String> = row.get(1)?;
            let features: Option<Vec<Option<String>>> = row.get(2)?;
            let classes: Option<Vec<Option<String>>> = row.get(3)?;
            found = Some(Project {
                classification: task.as_deref() == Some("classification"),
                features: features.unwrap_or_default().into_iter().flatten().collect(),
                classes: classes.unwrap_or_default().into_iter().flatten().collect(),
            });
        }
        Ok::<_, pgrx::spi::Error>(found)
    })
    .map_err(error)?;
    found.ok_or_else(|| format!("pg_augur has no project '{name}'"))
}

/// The pg_augur projects a formula predicts with.
pub fn projects_in(formula: &str) -> Vec<String> {
    fn walk(expr: &crate::formulas::Expr, found: &mut Vec<String>) {
        use crate::formulas::Expr;
        match expr {
            Expr::Call(name, args) => {
                let upper = name.to_uppercase();
                if upper == "PREDICT" || upper == "PREDICT.PROBA" {
                    if let Some(Expr::Text(project)) = args.first() {
                        if !found.contains(project) {
                            found.push(project.clone());
                        }
                    }
                }
                args.iter().for_each(|a| walk(a, found));
            }
            Expr::Binary(_, a, b) => {
                walk(a, found);
                walk(b, found);
            }
            Expr::Negate(x) | Expr::Percent(x) => walk(x, found),
            _ => {}
        }
    }
    let mut found = Vec::new();
    if let Ok(expr) = crate::formulas::parse_expr(formula) {
        walk(&expr, &mut found);
    }
    found
}

/// After the sheet's view is made: remember the deployed model of each
/// project its formulas use, and forget the others.
pub fn remember(sheet: &str) -> Result<(), String> {
    let formulas: Vec<String> = Spi::connect(|client| {
        let rows = client.select(
            "SELECT formula_expr FROM pgsheet._columns
             WHERE sheet_name = $1 AND is_formula AND formula_expr ILIKE '%PREDICT%'",
            None,
            &[sheet.into()],
        )?;
        let mut formulas = Vec::new();
        for row in rows {
            formulas.extend(row.get::<String>(1)?);
        }
        Ok::<_, pgrx::spi::Error>(formulas)
    })
    .map_err(error)?;
    let mut projects: Vec<String> = Vec::new();
    for formula in &formulas {
        for project in projects_in(formula) {
            if !projects.contains(&project) {
                projects.push(project);
            }
        }
    }
    Spi::run_with_args(
        "DELETE FROM pgsheet._models_seen WHERE sheet_name = $1 AND project <> ALL($2)",
        &[sheet.into(), projects.clone().into()],
    )
    .map_err(error)?;
    if projects.is_empty() {
        return Ok(());
    }
    require_pg_augur()?;
    Spi::run_with_args(
        "INSERT INTO pgsheet._models_seen (sheet_name, project, model_id)
         SELECT $1, p.name, m.id FROM unnest($2::text[]) AS u(name)
         JOIN pgaugur.projects p ON p.name = u.name
         LEFT JOIN pgaugur.models m ON m.project_id = p.id AND m.deployed
         ON CONFLICT (sheet_name, project) DO NOTHING",
        &[sheet.into(), projects.into()],
    )
    .map_err(error)
}

/// Notices for sheets that now predict with another deployed model.
pub fn check_models() -> Result<i64, String> {
    let there = Spi::get_one::<bool>("SELECT pg_catalog.to_regclass('pgaugur.models') IS NOT NULL")
        .map_err(error)?
        .unwrap_or(false);
    if !there {
        return Ok(0);
    }
    Spi::get_one::<i64>(
        "WITH changed AS (
             SELECT s.sheet_name, s.project, s.model_id AS was, m.id AS now, sh.owner
             FROM pgsheet._models_seen s
             JOIN pgsheet._sheets sh ON sh.name = s.sheet_name
             LEFT JOIN pgaugur.projects p ON p.name = s.project
             LEFT JOIN pgaugur.models m ON m.project_id = p.id AND m.deployed
             WHERE s.model_id IS DISTINCT FROM m.id
         ), told AS (
             SELECT pgsheet._tell(sheet_name, owner, 'model_changed',
                 CASE WHEN now IS NULL
                      THEN format('The model \"%s\" that sheet \"%s\" predicts with is no longer deployed',
                                  project, sheet_name)
                      ELSE format('Another model \"%s\" was deployed (model %s, was %s): the predictions of sheet \"%s\" changed',
                                  project, now, COALESCE(was::text, 'none'), sheet_name) END)
             FROM changed
         ), updated AS (
             UPDATE pgsheet._models_seen s SET model_id = c.now
             FROM changed c WHERE s.sheet_name = c.sheet_name AND s.project = c.project
             RETURNING 1
         )
         SELECT (SELECT count(*) FROM told) + 0 * (SELECT count(*) FROM updated)",
    )
    .map_err(error)
    .map(Option::unwrap_or_default)
}
