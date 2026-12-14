//! Models trained from a sheet, with pg_augur. See design/pg_sheet/models.md.

/// The version of pg_augur this test database runs, installing it if it can;
/// None when it is not installed here or does not load (a library it needs is
/// missing). CI does not build pg_augur, so model tests skip without it.
pub(crate) fn pg_augur_version() -> Option<String> {
    pgrx::Spi::run(
        "DO $$ BEGIN CREATE EXTENSION IF NOT EXISTS pg_augur;
         EXCEPTION WHEN OTHERS THEN RAISE WARNING 'pg_augur does not load: %', SQLERRM; END $$",
    )
    .unwrap();
    pgrx::Spi::get_one::<String>(
        "SELECT (SELECT extversion::text FROM pg_extension WHERE extname = 'pg_augur')",
    )
    .unwrap()
}

#[pgrx::pg_schema]
mod tests {
    use pgrx::prelude::*;
    use serde_json::Value as Json;

    fn run(sql: &str) {
        Spi::run(sql).unwrap();
    }

    fn get(sql: &str) -> String {
        Spi::get_one::<String>(sql).unwrap().unwrap_or_default()
    }

    fn json(sql: &str) -> Json {
        Spi::get_one::<pgrx::JsonB>(sql).unwrap().unwrap().0
    }

    /// Runs a statement that must fail, and returns why.
    fn fails(sql: &str) -> String {
        run(
            "CREATE OR REPLACE FUNCTION pg_temp.error_of(q text) RETURNS text LANGUAGE plpgsql
             AS $$ BEGIN EXECUTE q; RETURN NULL; EXCEPTION WHEN OTHERS THEN RETURN SQLERRM; END $$",
        );
        let sql = sql.replace('\'', "''");
        let error = get(&format!("SELECT pg_temp.error_of('{sql}')"));
        assert!(!error.is_empty(), "no error from {sql}");
        error
    }

    /// Whether pg_augur runs here; CI does not build it.
    fn has_pg_augur() -> bool {
        let there = crate::model_tests::pg_augur_version().is_some();
        if !there {
            eprintln!("pg_augur is not installed: model tests skipped");
        }
        there
    }

    /// 100 closed deals, won when the margin is above 0.25, and 20 open ones.
    fn setup() {
        run("CREATE EXTENSION IF NOT EXISTS pg_augur");
        run("CREATE SCHEMA shop;
             CREATE TABLE shop.deals (id uuid PRIMARY KEY DEFAULT uuidv7(), name text, region text,
                                      revenue numeric, margin numeric, stage text);
             INSERT INTO shop.deals (name, region, revenue, margin, stage)
             SELECT 'd' || i, (ARRAY['north', 'south', 'east'])[i % 3 + 1], 1000 + (i * 7919) % 50000,
                    ((i * 37) % 100) / 100.0,
                    CASE WHEN i > 100 THEN 'Open' WHEN ((i * 37) % 100) / 100.0 > 0.25 THEN 'Won' ELSE 'Lost' END
             FROM generate_series(1, 120) i");
        run("SELECT pgsheet.create_sheet('deals', 'shop', 'deals')");
        run("SELECT pgsheet.add_formula('deals', 'size', '={revenue} / 1000')");
        run(
            r#"SELECT pgsheet.set_filter('closed', 'deals', '{"column": "stage", "is": "in", "values": ["Won", "Lost"]}')"#,
        );
    }

    #[pg_test]
    fn test_a_model_learns_and_predicts() {
        if !has_pg_augur() {
            return;
        }
        setup();
        run(r#"SELECT pgsheet.set_model('deal_win', 'deals',
                   '{"predict": "stage", "features": ["region", "margin", "size"],
                     "transforms": {"size": {"scale": "robust"}},
                     "filter": "closed", "action": {"create": "dt"}}', reason => 'Who wins')"#);
        let shown = json("SELECT pgsheet.train_model('deal_win')");
        let result = &shown["result"];
        assert_eq!(result["algorithm"], "dt", "{shown}");
        assert_eq!(result["rows"], 100, "{shown}");
        let accuracy = result["metrics"]["accuracy"].as_f64().unwrap_or(0.0);
        assert!(accuracy > 0.8, "{shown}");
        assert!(
            shown["experiment"]
                .as_str()
                .unwrap()
                .contains(r#"scale robust ["size"]"#),
            "{shown}"
        );
        assert_eq!(shown["stale"], false);
        assert_eq!(
            shown["classes"],
            serde_json::json!(["Lost", "Won"]),
            "{shown}"
        );
        // pg_augur 0.4 and later give a decision tree's class probabilities
        assert_eq!(shown["probabilities"], true, "{shown}");
        // What it learned from: the margin, most of all
        let importance = shown["importance"].as_array().unwrap();
        assert_eq!(importance[0]["feature"], "margin", "{shown}");
        // Its prediction is a column of the sheet
        run(r#"SELECT pgsheet.add_formula('deals', 'predicted', '=PREDICT("deal_win")')"#);
        assert_eq!(
            get(
                r#"SELECT string_agg(DISTINCT predicted, ',') FROM pgsheet."_view_deals"
                   WHERE stage = 'Open' AND margin > 0.5"#
            ),
            "Won"
        );
        assert_eq!(
            get(
                r#"SELECT string_agg(DISTINCT predicted, ',') FROM pgsheet."_view_deals"
                   WHERE stage = 'Open' AND margin < 0.1"#
            ),
            "Lost"
        );
        // A model never learns from predictions by default
        run(
            r#"SELECT pgsheet.set_model('again', 'deals', '{"predict": "stage", "filter": "closed"}')"#,
        );
        let experiment = json("SELECT pgsheet.read_model('again')")["experiment"].to_string();
        assert!(
            experiment.contains("margin") && !experiment.contains("predicted"),
            "{experiment}"
        );
        // What training found stays when the sheet's view is rebuilt
        assert_eq!(
            json("SELECT pgsheet.read_model('deal_win')")["importance"][0]["feature"],
            "margin"
        );
        // Recorded: made, then trained
        assert_eq!(
            get("SELECT string_agg(action, ', ' ORDER BY id) FROM pgsheet._definition_changes WHERE object = 'model' AND object_name = 'deal_win'"),
            "insert, update"
        );
        assert_eq!(
            get("SELECT string_agg(name, ',' ORDER BY name) FROM pgsheet.list_models()"),
            "again,deal_win"
        );
        // A changed definition is stale until trained again
        run(r#"SELECT pgsheet.set_model('deal_win', 'deals',
                   '{"predict": "stage", "features": ["margin"], "filter": "closed", "action": {"create": "dt"}}')"#);
        assert_eq!(json("SELECT pgsheet.read_model('deal_win')")["stale"], true);
    }

    #[pg_test]
    fn test_the_best_of_all_algorithms() {
        if !has_pg_augur() {
            return;
        }
        setup();
        run(r#"SELECT pgsheet.set_model('deal_best', 'deals',
                   '{"predict": "stage", "features": ["margin", "region"], "filter": "closed"}')"#);
        let shown = json("SELECT pgsheet.train_model('deal_best')");
        let board = shown["leaderboard"].as_array().unwrap();
        assert!(board.len() > 1, "{shown}");
        assert_eq!(board[0]["best"], true, "{shown}");
        assert_eq!(
            board[0]["algorithm"], shown["result"]["algorithm"],
            "{shown}"
        );
        assert_eq!(shown["probabilities"], true, "{shown}");
        // And the chance of a class
        run(
            r#"SELECT pgsheet.add_formula('deals', 'chance', '=PREDICT.PROBA("deal_best", "Won")')"#,
        );
        assert_eq!(
            get(
                r#"SELECT (min(chance) > 0.5)::text FROM pgsheet."_view_deals"
                   WHERE stage = 'Open' AND margin > 0.5"#
            ),
            "true"
        );
        assert_eq!(
            get(
                r#"SELECT (max(chance) < 0.5)::text FROM pgsheet."_view_deals"
                   WHERE stage = 'Open' AND margin < 0.1"#
            ),
            "true"
        );
    }

    #[pg_test]
    fn test_what_a_model_may_not_do() {
        if !has_pg_augur() {
            return;
        }
        setup();
        let error =
            fails(r#"SELECT pgsheet.set_model('Deal Win', 'deals', '{"predict": "stage"}')"#);
        assert!(error.contains("lowercase"), "{error}");
        let error = fails(r#"SELECT pgsheet.set_model('m', 'deals', '{"predict": "nope"}')"#);
        assert!(error.contains("nope"), "{error}");
        let error = fails(
            r#"SELECT pgsheet.set_model('m', 'deals', '{"predict": "stage", "features": ["stage"]}')"#,
        );
        assert!(error.contains("predicts"), "{error}");
        run(r#"SELECT pgsheet.set_model('m', 'deals',
                   '{"predict": "stage", "features": ["size"], "filter": "closed"}')"#);
        // Its columns and filter are guarded, and follow a rename
        let error = fails("SELECT pgsheet.drop_column('deals', 'size')");
        assert!(error.contains("model 'm'"), "{error}");
        let error = fails("SELECT pgsheet.drop_filter('closed')");
        assert!(error.contains("model 'm'"), "{error}");
        run("SELECT pgsheet.rename_column('deals', 'size', 'thousands')");
        assert_eq!(
            get("SELECT definition->'features'->>0 FROM pgsheet.list_models()"),
            "thousands"
        );
        // Too few rows to learn from
        run(r#"SELECT pgsheet.set_model('few', 'deals',
                   '{"predict": "stage", "filter": {"column": "name", "is": "in", "values": ["d1", "d2"]}}')"#);
        let error = fails("SELECT pgsheet.train_model('few')");
        assert!(error.contains("at least 10"), "{error}");
        run("SELECT pgsheet.drop_model('few')");
        run("SELECT pgsheet.drop_model('m')");
        assert_eq!(get("SELECT count(*)::text FROM pgsheet.list_models()"), "0");
        assert_eq!(
            get("SELECT count(*)::text FROM pg_views WHERE viewname LIKE '_train_%'"),
            "0"
        );
    }
}
