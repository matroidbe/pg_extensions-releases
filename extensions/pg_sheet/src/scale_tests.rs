//! Models on big sheets: stored predictions and training in the background.
//! See design/pg_sheet/models.md, Big sheets.

#[pgrx::pg_schema]
mod tests {
    use pgrx::prelude::*;

    fn run(sql: &str) {
        Spi::run(sql).unwrap();
    }

    fn get(sql: &str) -> String {
        Spi::get_one::<String>(sql).unwrap().unwrap_or_default()
    }

    fn count(sql: &str) -> i64 {
        Spi::get_one::<i64>(sql).unwrap().unwrap_or(-1)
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

    /// pg_augur 0.5.0 or later runs here; CI does not build it.
    fn has_pg_augur() -> bool {
        let there = crate::model_tests::pg_augur_version().is_some_and(|version| {
            let parts: Vec<u32> = version.split('.').filter_map(|p| p.parse().ok()).collect();
            parts >= vec![0, 5, 0]
        });
        if !there {
            eprintln!("pg_augur 0.5.0 is not installed: big sheet tests skipped");
        }
        there
    }

    /// 100 closed deals, won when the margin is above 0.25, and 20 open ones;
    /// a model of who wins, trained.
    fn setup() {
        run("CREATE EXTENSION IF NOT EXISTS pg_augur");
        run("CREATE SCHEMA shop;
             CREATE TABLE shop.deals (id uuid PRIMARY KEY DEFAULT uuidv7(), name text, region text,
                                      revenue numeric, margin numeric, stage text);
             INSERT INTO shop.deals (name, region, revenue, margin, stage)
             SELECT 'd' || i, (ARRAY['north', 'south', 'east'])[i % 3 + 1], 1000 + (i * 7919) % 50000,
                    ((i * 37) % 100) / 100.0,
                    CASE WHEN i > 100 THEN NULL WHEN ((i * 37) % 100) / 100.0 > 0.25 THEN 'Won' ELSE 'Lost' END
             FROM generate_series(1, 120) i");
        run("SELECT pgsheet.create_sheet('deals', 'shop', 'deals')");
        run("SELECT pgsheet.add_formula('deals', 'size', '={revenue} / 1000')");
        run(r#"SELECT pgsheet.set_model('deal_win', 'deals',
                   '{"predict": "stage", "features": ["region", "margin", "size"],
                     "action": {"create": "lr"}}')"#);
    }

    #[pg_test]
    fn test_training_stores_every_rows_prediction() {
        if !has_pg_augur() {
            return;
        }
        setup();
        run("SELECT pgsheet.train_model('deal_win')");
        // Every row of the sheet, of the deployed version, with probabilities
        assert_eq!(
            count(
                "SELECT count(*) FROM pgsheet._scores s
                 WHERE s.model = 'deal_win' AND s.probabilities IS NOT NULL
                   AND s.model_id = (SELECT m.id FROM pgaugur.models m
                                     JOIN pgaugur.projects p ON p.id = m.project_id
                                     WHERE p.name = 'deal_win' AND m.deployed)"
            ),
            120
        );
        run(r#"SELECT pgsheet.add_formula('deals', 'guess', '=PREDICT("deal_win")')"#);
        run(
            r#"SELECT pgsheet.add_formula('deals', 'chance', '=PREDICT.PROBA("deal_win", "Won")')"#,
        );
        // What is stored is what PREDICT and PREDICT.PROBA say
        assert_eq!(
            count(
                "SELECT count(*) FROM pgsheet._view_deals v JOIN pgsheet._scores s
                   ON s.model = 'deal_win' AND s.row_id = v.id
                 WHERE v.guess = s.prediction #>> '{}' 
                   AND abs(v.chance - s.probabilities[2]) < 1e-9"
            ),
            120
        );
    }

    #[pg_test]
    fn test_predict_reads_what_is_stored_until_a_row_changes() {
        if !has_pg_augur() {
            return;
        }
        setup();
        run("SELECT pgsheet.train_model('deal_win')");
        run(r#"SELECT pgsheet.add_formula('deals', 'guess', '=PREDICT("deal_win")')"#);
        // A class is stored as itself; say it is "Maybe" for every row
        run("UPDATE pgsheet._scores SET prediction = '\"Maybe\"' WHERE model = 'deal_win'");
        assert_eq!(
            count("SELECT count(*) FROM pgsheet._view_deals WHERE guess = 'Maybe'"),
            120
        );
        // A row whose features changed is predicted again: a margin of 0.95 wins
        run("UPDATE shop.deals SET margin = 0.95 WHERE name = 'd7'");
        assert_eq!(
            get("SELECT guess FROM pgsheet._view_deals WHERE name = 'd7'"),
            "Won"
        );
        // watch_models stores the changed row's prediction again
        run("SELECT pgsheet.watch_models()");
        assert_eq!(
            get(
                "SELECT s.prediction #>> '{}' FROM pgsheet._scores s
                 JOIN shop.deals d ON d.id = s.row_id WHERE s.model = 'deal_win' AND d.name = 'd7'"
            ),
            "Won"
        );
        assert_eq!(
            count("SELECT count(*) FROM pgsheet._view_deals WHERE guess = 'Maybe'"),
            119
        );
    }

    #[pg_test]
    fn test_a_query_without_the_prediction_does_not_make_it() {
        if !has_pg_augur() {
            return;
        }
        setup();
        run("SELECT pgsheet.train_model('deal_win')");
        run(r#"SELECT pgsheet.add_formula('deals', 'guess', '=PREDICT("deal_win")')"#);
        let plan = Spi::connect(|client| {
            let rows = client
                .select(
                    "EXPLAIN (VERBOSE, COSTS OFF) SELECT count(*), sum(margin) FROM pgsheet._view_deals",
                    None,
                    &[],
                )
                .unwrap();
            rows.map(|r| r.get::<String>(1).unwrap().unwrap_or_default())
                .collect::<Vec<_>>()
                .join("\n")
        });
        assert!(!plan.contains("_predicted"), "{plan}");
    }

    #[pg_test]
    fn test_training_in_the_background_needs_the_worker() {
        if !has_pg_augur() {
            return;
        }
        setup();
        // Tests run without pg_augur in shared_preload_libraries
        let error = fails("SELECT pgsheet.train_model('deal_win', background => true)");
        assert!(error.contains("training worker"), "{error}");
        // A small training set waits, worker or not
        let shown = Spi::get_one::<pgrx::JsonB>(
            "SELECT pgsheet.train_model('deal_win', background => NULL)",
        )
        .unwrap()
        .unwrap()
        .0;
        assert_eq!(shown["result"]["rows"], 100, "{shown}");
        assert!(shown["training"].is_null(), "{shown}");
    }

    #[pg_test]
    fn test_an_update_of_another_column_keeps_the_stored_prediction() {
        if !has_pg_augur() {
            return;
        }
        setup();
        run("SELECT pgsheet.train_model('deal_win')");
        run(r#"SELECT pgsheet.add_formula('deals', 'guess', '=PREDICT("deal_win")')"#);
        run("SELECT pgsheet.watch_models()");
        run("UPDATE pgsheet._scores SET prediction = '\"Maybe\"' WHERE model = 'deal_win'");
        // The row's version moved, its features did not: still the stored one
        run("UPDATE shop.deals SET name = 'd7 renamed' WHERE name = 'd7'");
        assert_eq!(
            get("SELECT guess FROM pgsheet._view_deals WHERE name = 'd7 renamed'"),
            "Maybe"
        );
        // watch_models notes the new version without predicting again
        run("SELECT pgsheet.watch_models()");
        assert_eq!(
            count(
                "SELECT count(*) FROM pgsheet._scores s JOIN shop.deals d ON d.id = s.row_id
                 WHERE s.model = 'deal_win' AND s.rowver = d.xmin::text || ':' || d.ctid::text AND s.prediction = '\"Maybe\"'"
            ),
            120
        );
    }

    #[pg_test]
    fn test_an_edited_cell_drops_the_stored_prediction() {
        if !has_pg_augur() {
            return;
        }
        setup();
        run("SELECT pgsheet.add_column('deals', 'note', 'text')");
        run("SELECT pgsheet.train_model('deal_win')");
        let row = get("SELECT id::text FROM shop.deals WHERE name = 'd7'");
        // Any cell of the row: the sheet's own cells can be features too
        run(&format!(
            "SELECT pgsheet.set_value('deals', '{row}'::uuid, 'note', 'call back')"
        ));
        assert_eq!(
            count(&format!(
                "SELECT count(*) FROM pgsheet._scores WHERE row_id = '{row}'::uuid"
            )),
            0
        );
        assert_eq!(count("SELECT count(*) FROM pgsheet._scores"), 119);
    }

    #[pg_test]
    fn test_a_changed_formula_leaves_stored_predictions_to_be_checked() {
        if !has_pg_augur() {
            return;
        }
        setup();
        run("SELECT pgsheet.train_model('deal_win')");
        let verified = "SELECT count(*) FROM pgsheet._models WHERE name = 'deal_win' AND scores_state IS NOT NULL";
        assert_eq!(count(verified), 1);
        // Adding a prediction changes no feature
        run(r#"SELECT pgsheet.add_formula('deals', 'guess', '=PREDICT("deal_win")')"#);
        assert_eq!(count(verified), 1);
        // A feature's formula does: every row is checked again
        run("SELECT pgsheet.add_formula('deals', 'size', '={revenue} / 100')");
        assert_eq!(count(verified), 0);
        run("SELECT pgsheet.watch_models()");
        assert_eq!(count(verified), 1);
    }
}
