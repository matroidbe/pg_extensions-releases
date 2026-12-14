//! Filters on sheets. See design/pg_sheet/filters.md.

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

    /// Deals in several countries, with revenue and a date around today.
    fn setup() {
        run("CREATE SCHEMA shop;
             CREATE TABLE shop.deals (id uuid PRIMARY KEY DEFAULT uuidv7(), name text,
                                      country text, revenue numeric, due date);
             INSERT INTO shop.deals (name, country, revenue, due) VALUES
                 ('Acme', 'Belgium', 100, current_date),
                 ('Beta', 'France', 50, current_date - 40),
                 ('Gamma', 'Belgium', 300, current_date - 400),
                 ('Delta', NULL, 20, NULL),
                 ('Epsilon', 'Germany', NULL, current_date + 3)");
        run("SELECT pgsheet.create_sheet('deals', 'shop', 'deals')");
        run(r#"SELECT pgsheet.add_formula('deals', 'big', '=IF({revenue} > 75, "yes", "no")')"#);
        // The names of the rows a filter keeps
        run(
            r#"CREATE FUNCTION pg_temp.kept(f jsonb) RETURNS text LANGUAGE plpgsql AS $$
               DECLARE r text; BEGIN
                 EXECUTE format('SELECT string_agg(name, '','' ORDER BY name) FROM pgsheet."_view_deals" WHERE %s',
                                pgsheet.filter_sql('deals', f)) INTO r;
                 RETURN COALESCE(r, '');
               END $$"#,
        );
    }

    fn kept(filter: &str) -> String {
        get(&format!(
            "SELECT pg_temp.kept('{}')",
            filter.replace('\'', "''")
        ))
    }

    #[pg_test]
    fn test_filters_keep_rows() {
        setup();
        assert_eq!(
            kept(r#"{"column": "country", "is": "in", "values": ["Belgium", null]}"#),
            "Acme,Delta,Gamma"
        );
        assert_eq!(
            kept(r#"{"column": "country", "is": "not in", "values": ["Belgium"]}"#),
            "Beta,Delta,Epsilon"
        );
        assert_eq!(
            kept(r#"{"column": "revenue", "is": "top", "n": 2}"#),
            "Acme,Gamma"
        );
        assert_eq!(
            kept(r#"{"column": "revenue", "is": "above average"}"#),
            "Gamma"
        );
        assert_eq!(
            kept(r#"{"column": "revenue", "is": "between", "from": 20, "to": 100}"#),
            "Acme,Beta,Delta"
        );
        assert_eq!(
            kept(r#"{"column": "name", "is": "contains", "value": "TA"}"#),
            "Beta,Delta"
        );
        assert_eq!(
            kept(r#"{"column": "due", "is": "in period", "period": "today"}"#),
            "Acme"
        );
        assert_eq!(
            kept(r#"{"column": "due", "is": "in period", "period": "last days", "n": 41}"#),
            "Acme,Beta"
        );
        assert_eq!(
            kept(r#"{"column": "due", "is": "in period", "period": "next days", "n": 7}"#),
            "Acme,Epsilon"
        );
        assert_eq!(kept(r#"{"column": "due", "is": "blank"}"#), "Delta");
        // A calculated column is a column like any other
        assert_eq!(
            kept(r#"{"column": "big", "is": "=", "value": "YES"}"#),
            "Acme,Gamma"
        );
        assert_eq!(
            kept(
                r#"{"all": [{"column": "country", "is": "=", "value": "belgium"},
                             {"any": [{"column": "revenue", "is": "<", "value": 150},
                                      {"column": "due", "is": "in period", "period": "this year"}]}]}"#
            ),
            "Acme"
        );
        let error = fails(
            r#"SELECT pgsheet.filter_sql('deals', '{"column": "revenue", "is": ">", "value": "x"}'::jsonb)"#,
        );
        assert!(error.contains("'x' is not a number"), "{error}");
        let error = fails(r#"SELECT pgsheet.filter_sql('nope', '{"all": []}'::jsonb)"#);
        assert!(error.contains("nope"), "{error}");
    }

    #[pg_test]
    fn test_saved_filters() {
        setup();
        run(r#"SELECT pgsheet.set_filter('Belgian', 'deals',
                   '{"column": "country", "is": "in", "values": ["Belgium"]}', reason => 'For the board')"#);
        assert_eq!(
            get("SELECT string_agg(name || ' ' || sheet_name || ' ' || (definition->>'is'), ', ') FROM pgsheet.list_filters()"),
            "Belgian deals in"
        );
        assert_eq!(
            get(r#"SELECT pgsheet.filter_sql('deals', 'Belgian')"#),
            get(
                r#"SELECT pgsheet.filter_sql('deals', '{"column": "country", "is": "in", "values": ["Belgium"]}'::jsonb)"#
            )
        );
        assert_eq!(
            get("SELECT string_agg(action || ' ' || COALESCE(reason, ''), ', ') FROM pgsheet._definition_changes WHERE object = 'filter'"),
            "insert For the board"
        );
        let error = fails(
            r#"SELECT pgsheet.set_filter('Bad', 'deals', '{"column": "nope", "is": "blank"}')"#,
        );
        assert!(error.contains("nope"), "{error}");
        let error = fails("SELECT pgsheet.filter_sql('deals', 'Missing')");
        assert!(error.contains("no filter named 'Missing'"), "{error}");
        // Its columns are guarded and follow a rename
        run(
            r#"SELECT pgsheet.set_filter('Big', 'deals', '{"column": "big", "is": "=", "value": "yes"}')"#,
        );
        let error = fails("SELECT pgsheet.drop_column('deals', 'big')");
        assert!(error.contains("filter 'Big'"), "{error}");
        run("SELECT pgsheet.rename_column('deals', 'big', 'large')");
        assert_eq!(
            get("SELECT definition->>'column' FROM pgsheet.list_filters() WHERE name = 'Big'"),
            "large"
        );
        run("SELECT pgsheet.drop_filter('Big')");
        run("SELECT pgsheet.drop_filter('Belgian')");
        assert_eq!(
            get("SELECT count(*)::text FROM pgsheet.list_filters()"),
            "0"
        );
        let error = fails("SELECT pgsheet.drop_filter('Belgian')");
        assert!(error.contains("no filter named 'Belgian'"), "{error}");
    }

    #[pg_test]
    fn test_only_owners_save_filters() {
        setup();
        run("CREATE ROLE finance NOLOGIN;
             CREATE ROLE bob LOGIN;
             GRANT CREATE ON SCHEMA pgsheet TO finance;
             SELECT pgsheet.set_sheet_owner('deals', 'finance');
             GRANT USAGE ON SCHEMA shop TO bob;
             GRANT SELECT ON shop.deals, pgsheet.\"_view_deals\" TO bob;
             SET LOCAL ROLE bob");
        let error = fails(r#"SELECT pgsheet.set_filter('Mine', 'deals', '{"all": []}')"#);
        assert!(error.contains("owner"), "{error}");
        // Reading a filter is fine
        assert_eq!(
            kept(r#"{"column": "revenue", "is": ">", "value": 200}"#),
            "Gamma"
        );
        run("RESET ROLE");
    }

    fn suggestions(column: &str) -> Vec<(String, i64)> {
        let found: Json = Spi::get_one::<pgrx::JsonB>(&format!(
            "SELECT pgsheet.suggest_filters('deals', '{column}')"
        ))
        .unwrap()
        .unwrap()
        .0;
        found
            .as_array()
            .unwrap()
            .iter()
            .map(|s| {
                // Each suggestion keeps what it says
                let filter = s["filter"].to_string();
                let names = kept(&filter);
                let rows = s["rows"].as_i64().unwrap();
                let count = if names.is_empty() {
                    0
                } else {
                    names.split(',').count() as i64
                };
                assert_eq!(count, rows, "{s}");
                (s["label"].as_str().unwrap().to_string(), rows)
            })
            .collect()
    }

    #[pg_test]
    fn test_suggested_filters() {
        setup();
        run("INSERT INTO shop.deals (name, country, revenue)
             SELECT 'n' || i, 'France', i * 10 FROM generate_series(1, 30) i");
        let numbers = suggestions("revenue");
        let labels: Vec<&str> = numbers.iter().map(|(l, _)| l.as_str()).collect();
        assert!(
            labels.contains(&"Top 10") && labels.contains(&"Above average"),
            "{labels:?}"
        );
        assert!(numbers.len() <= 12);
        assert!(
            numbers.iter().all(|(_, rows)| *rows > 0 && *rows < 35),
            "{numbers:?}"
        );
        let text = suggestions("country");
        assert_eq!(text[0], ("France".to_string(), 31));
        assert!(text.contains(&("Blank".to_string(), 1)), "{text:?}");
        // Names that are all different are not worth a button each
        assert!(
            suggestions("name").iter().all(|(l, _)| l == "Blank"),
            "{:?}",
            suggestions("name")
        );
        let dates = suggestions("due");
        assert!(
            dates
                .iter()
                .any(|(l, _)| l.starts_with("This ") || l.starts_with("Last ")),
            "{dates:?}"
        );
        assert!(dates.iter().any(|(l, _)| l == "Blank"), "{dates:?}");
        // Ranges on a whole-number column: 100, never '100.0'::integer
        run(
            "CREATE TABLE shop.rooms (id uuid PRIMARY KEY DEFAULT uuidv7(), seats integer);
             INSERT INTO shop.rooms (seats) SELECT i * 7 FROM generate_series(1, 40) i;
             SELECT pgsheet.create_sheet('rooms', 'shop', 'rooms')",
        );
        let rooms =
            Spi::get_one::<pgrx::JsonB>("SELECT pgsheet.suggest_filters('rooms', 'seats')::jsonb")
                .unwrap()
                .unwrap()
                .0;
        let ranges: Vec<&Json> = rooms
            .as_array()
            .unwrap()
            .iter()
            .filter(|s| s["label"].as_str().unwrap().starts_with("Under"))
            .collect();
        assert_eq!(ranges.len(), 1, "{rooms}");
        assert!(ranges[0]["filter"]["value"].is_i64(), "{rooms}");
    }

    #[pg_test]
    fn test_a_simulation_of_the_rows_of_a_filter() {
        run("CREATE EXTENSION IF NOT EXISTS pg_prob");
        setup();
        run("SELECT pgsheet.add_formula('deals', 'amount', '=SIM.NORMAL({revenue}, 1)')");
        run(
            r#"SELECT pgsheet.set_filter('Belgian', 'deals', '{"column": "country", "is": "in", "values": ["Belgium"]}')"#,
        );
        let mean = |name: &str| -> f64 {
            Spi::get_one::<f64>(&format!(
                "SELECT (pgsheet.read_simulation('{name}')->'total'->>'mean')::float8"
            ))
            .unwrap()
            .unwrap()
        };
        run(r#"SELECT pgsheet.set_simulation('all', 'deals', '{"value": "amount"}')"#);
        run(
            r#"SELECT pgsheet.set_simulation('be', 'deals', '{"value": "amount", "filter": "Belgian"}')"#,
        );
        run(r#"SELECT pgsheet.set_simulation('big', 'deals',
                   '{"value": "amount", "filter": {"column": "big", "is": "=", "value": "yes"}}')"#);
        assert!((mean("all") - 470.0).abs() < 1.0);
        assert!((mean("be") - 400.0).abs() < 1.0);
        assert!((mean("big") - 400.0).abs() < 1.0);
        let error = fails(
            r#"SELECT pgsheet.set_simulation('x', 'deals', '{"value": "amount", "filter": "Nope"}')"#,
        );
        assert!(error.contains("no filter named 'Nope'"), "{error}");
        // A saved filter that a simulation uses stays
        let error = fails("SELECT pgsheet.drop_filter('Belgian')");
        assert!(error.contains("simulation 'be'"), "{error}");
        // The columns of a filter in a simulation are guarded and follow a rename
        let error = fails("SELECT pgsheet.drop_column('deals', 'big')");
        assert!(error.contains("simulation 'big'"), "{error}");
        run("SELECT pgsheet.rename_column('deals', 'big', 'large')");
        assert_eq!(
            get("SELECT definition->'filter'->>'column' FROM pgsheet.list_simulations() WHERE name = 'big'"),
            "large"
        );
        assert!((mean("big") - 400.0).abs() < 1.0);
    }
}
