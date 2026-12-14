//! A model's test on its newest rows, and its predictions on new data. See
//! design/pg_sheet/models.md.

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

    fn has_pg_augur() -> bool {
        let there = crate::model_tests::pg_augur_version().is_some();
        if !there {
            eprintln!("pg_augur is not installed: model tests skipped");
        }
        there
    }

    /// 100 closed deals a day apart from 2026-01-01, won when the margin is above
    /// 0.25, and 20 open ones after them.
    fn setup() {
        run("CREATE EXTENSION IF NOT EXISTS pg_augur");
        run("CREATE SCHEMA shop;
             CREATE TABLE shop.deals (id uuid PRIMARY KEY DEFAULT uuidv7(), name text, region text,
                                      margin numeric, due date, stage text);
             INSERT INTO shop.deals (name, region, margin, due, stage)
             SELECT 'd' || i, (ARRAY['north', 'south', 'east'])[i % 3 + 1], ((i * 37) % 100) / 100.0,
                    DATE '2026-01-01' + i,
                    CASE WHEN i > 100 THEN 'Open' WHEN ((i * 37) % 100) / 100.0 > 0.25 THEN 'Won' ELSE 'Lost' END
             FROM generate_series(1, 120) i");
        run("UPDATE shop.deals SET stage = NULL WHERE stage = 'Open'");
        run("SELECT pgsheet.create_sheet('deals', 'shop', 'deals')");
        run(
            r#"SELECT pgsheet.set_filter('closed', 'deals', '{"column": "stage", "is": "not blank"}')"#,
        );
    }

    #[pg_test]
    fn test_the_newest_rows_are_the_test() {
        if !has_pg_augur() {
            return;
        }
        setup();
        run(r#"SELECT pgsheet.set_model('dw', 'deals',
                   '{"predict": "stage", "features": ["margin", "region"], "filter": "closed",
                     "split_by": "due", "test": 0.2, "folds": 3, "action": {"create": "dt"}}')"#);
        let shown = json("SELECT pgsheet.train_model('dw')");
        let result = &shown["result"];
        let split = &result["split"];
        assert_eq!(split["by"], "due", "{shown}");
        assert_eq!(split["test_rows"], 20, "{shown}");
        assert_eq!(split["folds"], 3, "{shown}");
        // The newest 20 of the 100: from day 81
        assert_eq!(
            split["from"].as_str(),
            Some(get("SELECT (DATE '2026-01-01' + 81)::text").as_str()),
            "{shown}"
        );
        // Trained on the 80 older rows, measured on the 20 newest
        assert_eq!(result["rows"], 80, "{shown}");
        assert!(
            result["metrics"]["accuracy"].as_f64().unwrap() > 0.8,
            "{shown}"
        );
        assert!(result["validation"].is_object(), "{shown}");
        // A random split says so
        run(r#"SELECT pgsheet.set_model('dw', 'deals',
                   '{"predict": "stage", "features": ["margin", "region"], "filter": "closed", "action": {"create": "dt"}}')"#);
        let shown = json("SELECT pgsheet.train_model('dw')");
        assert_eq!(shown["result"]["split"]["by"], "random", "{shown}");
        assert_eq!(shown["result"]["split"]["test_rows"], 20, "{shown}");
        assert_eq!(shown["result"]["rows"], 100, "{shown}");
    }

    #[pg_test]
    fn test_predictions_on_new_data_are_checked() {
        if !has_pg_augur() {
            return;
        }
        setup();
        run(r#"SELECT pgsheet.set_model('dw', 'deals',
                   '{"predict": "stage", "features": ["margin", "region"], "filter": "closed", "action": {"create": "dt"}}')"#);
        run("SELECT pgsheet.train_model('dw')");
        // The 20 open deals were predicted when it was trained
        let live = |_: ()| json("SELECT pgsheet.read_model('dw')")["live"].clone();
        let now = live(());
        assert_eq!(now["predicted"], 20, "{now}");
        assert_eq!(now["known"], 0, "{now}");
        // Their outcomes arrive: the model was right
        run("UPDATE shop.deals SET stage = CASE WHEN margin > 0.25 THEN 'Won' ELSE 'Lost' END WHERE stage IS NULL");
        let now = live(());
        assert_eq!(now["known"], 20, "{now}");
        assert!(now["metrics"]["accuracy"].as_f64().unwrap() > 0.8, "{now}");
        assert_eq!(now["by_month"].as_array().map(Vec::len), Some(1), "{now}");
        assert!(
            now["drift"]
                .as_array()
                .unwrap()
                .iter()
                .all(|d| d["drifted"] == false),
            "{now}"
        );
        // New deals, all with a high margin: the data moved
        run("INSERT INTO shop.deals (name, region, margin, due)
             SELECT 'n' || i, 'north', 0.95, DATE '2026-06-01' + i FROM generate_series(1, 30) i");
        let watched = json("SELECT pgsheet.watch_models()");
        assert_eq!(watched["predicted"], 30, "{watched}");
        let now = live(());
        assert_eq!(now["predicted"], 50, "{now}");
        let margin = now["drift"]
            .as_array()
            .unwrap()
            .iter()
            .find(|d| d["feature"] == "margin")
            .unwrap()
            .clone();
        assert_eq!(margin["drifted"], true, "{now}");
        let notices = |kind: &str| {
            get(&format!(
                "SELECT count(*)::text FROM pgsheet._notices WHERE kind = '{kind}'"
            ))
        };
        assert_eq!(notices("model_drift"), "1");
        // Told once
        let watched = json("SELECT pgsheet.watch_models()");
        assert_eq!(watched["predicted"], 0, "{watched}");
        assert_eq!(notices("model_drift"), "1");
        // The new deals are all lost: the model, which said won, does worse
        run("UPDATE shop.deals SET stage = 'Lost' WHERE name LIKE 'n%'");
        run("SELECT pgsheet.watch_models()");
        assert_eq!(notices("model_degraded"), "1");
        let now = live(());
        assert!(now["metrics"]["accuracy"].as_f64().unwrap() < 0.6, "{now}");
        // Retrained, a new version starts afresh
        run("SELECT pgsheet.train_model('dw')");
        assert_eq!(live(())["known"], 0);
    }
}
