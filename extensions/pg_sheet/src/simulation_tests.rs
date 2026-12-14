//! Distributions in sheets, with pg_prob. See design/pg_sheet/simulation.md.

#[pgrx::pg_schema]
mod tests {
    use pgrx::prelude::*;

    fn run(sql: &str) {
        Spi::run(sql).unwrap();
    }

    fn get(sql: &str) -> String {
        Spi::get_one::<String>(sql).unwrap().unwrap_or_default()
    }

    fn number(sql: &str) -> f64 {
        Spi::get_one::<f64>(sql).unwrap().expect("a number")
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

    fn setup() {
        run("CREATE EXTENSION IF NOT EXISTS pg_prob");
        run("CREATE SCHEMA shop;
             CREATE TABLE shop.deals (id uuid PRIMARY KEY DEFAULT uuidv7(), name text,
                                      low numeric, likely numeric, high numeric, win numeric);
             INSERT INTO shop.deals (name, low, likely, high, win) VALUES
                 ('a', 80, 100, 150, 0.5), ('b', 10, 20, 30, 0.9), ('c', NULL, NULL, NULL, NULL)");
        run("SELECT pgsheet.create_sheet('deals', 'shop', 'deals')");
        run("SELECT pgsheet.add_formula('deals', 'amount', '=SIM.TRIANGULAR({low}, {likely}, {high})')");
    }

    /// Values of a column, by name of the deal.
    fn column(expr: &str) -> String {
        get(&format!(
            "SELECT string_agg(COALESCE(({expr})::text, '-'), '|' ORDER BY name)
             FROM pgsheet.\"_view_deals\""
        ))
    }

    fn mean_of(name: &str, expr: &str) -> f64 {
        number(&format!(
            "SELECT ({expr})::float8 FROM pgsheet.\"_view_deals\" WHERE name = '{name}'"
        ))
    }

    #[pg_test]
    fn test_a_distribution_column() {
        setup();
        let kind = get("SELECT format_type(atttypid, atttypmod) FROM pg_attribute
             WHERE attrelid = 'pgsheet.\"_view_deals\"'::regclass AND attname = 'amount'");
        assert_eq!(kind, "pgprob.dist");
        run("SELECT pgsheet.add_formula('deals', 'expected', '=SIM.MEAN({amount})')");
        let mean = mean_of("a", "expected");
        assert!((mean - 110.0).abs() < 1.0, "{mean}");
        // The same numbers on every read
        assert_eq!(column("expected"), column("expected"));
        // An empty row is not an error: it counts as 0
        assert_eq!(column("expected").rsplit('|').next(), Some("0"));
    }

    #[pg_test]
    fn test_the_same_input_is_the_same_draw() {
        setup();
        run("SELECT pgsheet.add_formula('deals', 'nothing', '={amount} - {amount}')");
        run("SELECT pgsheet.add_formula('deals', 'spread', '=SIM.SD({nothing})')");
        assert_eq!(column("spread"), "0|0|0");
        // A summary of a column equals the one shown for it: same seed per row
        run("SELECT pgsheet.add_formula('deals', 'p90', '=SIM.PERCENTILE({amount}, 0.9)')");
        run("SELECT pgsheet.add_formula('deals', 'p90_twice', '=SIM.PERCENTILE({amount}, 0.9)')");
        assert_eq!(column("p90"), column("p90_twice"));
    }

    #[pg_test]
    fn test_arithmetic_and_chances() {
        setup();
        run("SELECT pgsheet.add_formula('deals', 'revenue', '={amount} * SIM.CHANCE({win})')");
        run("SELECT pgsheet.add_formula('deals', 'expected', '=SIM.MEAN({revenue})')");
        let a = mean_of("a", "expected");
        assert!((a - 55.0).abs() < 2.0, "{a}");
        run("SELECT pgsheet.add_formula('deals', 'over', '=SIM.PROB_ABOVE({amount}, 100)')");
        let over = mean_of("a", "over");
        assert!(over > 0.5 && over < 0.8, "{over}");
        run("SELECT pgsheet.add_formula('deals', 'mixed', '=SIM.MEAN(ABS(-{amount}) / 2 + 1)')");
        let mixed = mean_of("a", "mixed");
        assert!((mixed - 56.0).abs() < 1.0, "{mixed}");
        run("SELECT pgsheet.add_formula('deals', 'with_low', '=SIM.MEAN(SUM({amount}, {low}))')");
        let both = mean_of("a", "with_low");
        assert!((both - 190.0).abs() < 1.5, "{both}");
    }

    #[pg_test]
    fn test_what_is_refused() {
        setup();
        let error = fails("SELECT pgsheet.add_formula('deals', 'x', '={amount} > 100')");
        assert!(error.contains("SIM.PROB_ABOVE"), "{error}");
        let error =
            fails("SELECT pgsheet.add_formula('deals', 'x', '=IF({win} > 0.5, {amount}, 0)')");
        assert!(error.contains("distribution"), "{error}");
        let error = fails("SELECT pgsheet.add_formula('deals', 'x', '=TEXT({amount}, \"0\")')");
        assert!(error.contains("SIM.MEAN"), "{error}");
        let error = fails("SELECT pgsheet.add_formula('deals', 'x', '={amount} & \"!\"')");
        assert!(error.contains("SIM.MEAN"), "{error}");
        // Wrong arguments leave the cell empty instead of failing the query
        run("SELECT pgsheet.add_formula('deals', 'bad', '=SIM.NORMAL({low}, -1)')");
        assert_eq!(column("bad IS NULL"), "true|true|true");
        run("SELECT pgsheet.add_formula('deals', 'odd', '=SIM.TRIANGULAR({high}, {likely}, {low})')");
        assert_eq!(column("odd IS NULL"), "true|true|false");
    }

    #[pg_test]
    fn test_without_pg_prob() {
        run("CREATE SCHEMA shop;
             CREATE TABLE shop.deals (id uuid PRIMARY KEY DEFAULT uuidv7(), low numeric);
             SELECT pgsheet.create_sheet('deals', 'shop', 'deals')");
        if get("SELECT (SELECT extname::text FROM pg_extension WHERE extname = 'pg_prob')")
            .is_empty()
        {
            let error = fails("SELECT pgsheet.add_formula('deals', 'x', '=SIM.NORMAL({low}, 1)')");
            assert!(error.contains("pg_prob"), "{error}");
        }
    }

    #[pg_test]
    fn test_number_of_runs() {
        setup();
        run("SELECT pgsheet.add_formula('deals', 'p50', '=SIM.PERCENTILE({amount}, 0.5)')");
        let before = column("p50");
        run("SELECT pgsheet.set_simulation_runs('deals', 50)");
        assert_ne!(column("p50"), before);
        assert_eq!(
            get("SELECT simulation_runs::text FROM pgsheet._sheets WHERE name = 'deals'"),
            "50"
        );
        let error = fails("SELECT pgsheet.set_simulation_runs('deals', 0)");
        assert!(error.contains("1,000,000"), "{error}");
    }

    #[pg_test]
    fn test_a_distribution_typed_into_a_cell() {
        setup();
        run("SELECT pgsheet.add_column('deals', 'estimate', 'dist')");
        let a = get("SELECT id::text FROM shop.deals WHERE name = 'a'");
        let b = get("SELECT id::text FROM shop.deals WHERE name = 'b'");
        run(&format!(
            "SELECT pgsheet.set_value('deals', '{a}', 'estimate', '120')"
        ));
        run(&format!(
            "SELECT pgsheet.set_formula('deals', '{b}', 'estimate', '=SIM.NORMAL(40, 5)')"
        ));
        run("SELECT pgsheet.add_formula('deals', 'expected', '=SIM.MEAN({estimate})')");
        assert_eq!(mean_of("a", "expected"), 120.0);
        let b_mean = mean_of("b", "expected");
        assert!((b_mean - 40.0).abs() < 0.5, "{b_mean}");
        let error = fails(&format!(
            "SELECT pgsheet.set_value('deals', '{a}', 'estimate', 'about ten')"
        ));
        assert!(error.contains("distribution"), "{error}");
        // pg_prob's own text form is accepted too
        run(&format!(
            "SELECT pgsheet.set_value('deals', '{a}', 'estimate',
                    '{{\"t\":\"uniform\",\"p\":{{\"Uniform\":{{\"min\":0.0,\"max\":2.0}}}}}}')"
        ));
        let a_mean = mean_of("a", "expected");
        assert!((a_mean - 1.0).abs() < 0.05, "{a_mean}");
    }

    #[pg_test]
    fn test_a_cell_described_for_the_app() {
        setup();
        run("SELECT pgsheet.add_formula('deals', 'expected', '=SIM.MEAN({amount})')");
        let a = get("SELECT id::text FROM shop.deals WHERE name = 'a'");
        let described = get(&format!(
            "SELECT pgsheet.describe_cell('deals', '{a}', 'amount')::text"
        ));
        let described: serde_json::Value = serde_json::from_str(&described).unwrap();
        // The same draws as the sheet's own summaries
        let mean = described["mean"].as_f64().unwrap();
        assert!((mean - mean_of("a", "expected")).abs() < 1e-9, "{mean}");
        assert_eq!(described["runs"], 10000);
        assert_eq!(described["histogram"].as_array().map(Vec::len), Some(30));
        let error = fails(&format!(
            "SELECT pgsheet.describe_cell('deals', '{a}', 'low')"
        ));
        assert!(error.contains("not a distribution"), "{error}");
    }

    #[pg_test]
    fn test_totals_in_a_pivot() {
        setup();
        run("INSERT INTO shop.deals (name, low, likely, high)
             SELECT 'many', 1, 2, 3 FROM generate_series(1, 500)");
        crate::pivots::set(
            "p",
            "deals",
            serde_json::json!({
                "rows": [{ "column": "name" }],
                "values": [
                    { "column": "amount", "show": "sum" },
                    { "column": "amount", "show": "average" },
                    { "column": "amount", "show": "max" },
                ],
            }),
        )
        .unwrap();
        let shown = crate::pivots::read("p").unwrap();
        assert_eq!(shown["rows"].as_array().unwrap().len(), 5, "{shown}");
        let total = &shown["cells"][4][0];
        let sum = total[0].as_f64().unwrap();
        // 110 + 20 + 0 + 500 * 2
        assert!((sum - 1130.0).abs() < 5.0, "{total}");
        let average = total[1].as_f64().unwrap();
        assert!((average - 1130.0 / 503.0).abs() < 0.05, "{total}");
        assert!(total[2].as_f64().unwrap() > 100.0, "{total}");
        // The same on every read
        assert_eq!(crate::pivots::read("p").unwrap()["cells"], shown["cells"]);
    }

    #[pg_test]
    fn test_a_snapshot_keeps_the_forecast() {
        setup();
        let a = get("SELECT id::text FROM shop.deals WHERE name = 'a'");
        let before = get(&format!(
            "SELECT pgsheet.describe_cell('deals', '{a}', 'amount')->>'p95'"
        ));
        let snapshot = get("SELECT pgsheet.snapshot('deals', 'March forecast')");
        run("UPDATE shop.deals SET high = 1000");
        let kept = get(&format!(
            "SELECT concat_ws(' ', count(*), max(p95) FILTER (WHERE entity_id = '{a}'),
                    bool_and(recipe LIKE '%triangular%'), bool_and(p5 <= p50 AND p50 <= p95))
             FROM pgsheet._forecasts WHERE snapshot_id = '{snapshot}' AND col_name = 'amount'"
        ));
        // Row c's empty cells count as 0: a distribution that is always 0
        assert_eq!(kept, format!("3 {} t t", before.parse::<f64>().unwrap()));
        run(&format!("SELECT pgsheet.restore('deals', '{snapshot}')"));
        assert_eq!(
            get(&format!(
                "SELECT count(*)::text FROM pgsheet._forecasts WHERE snapshot_id = '{snapshot}'"
            )),
            "3"
        );
        run("SELECT pgsheet.drop_sheet('deals')");
        assert_eq!(get("SELECT count(*)::text FROM pgsheet._forecasts"), "0");
    }

    #[pg_test]
    fn test_an_excel_file_holds_the_means() {
        setup();
        run("SELECT pgsheet.add_formula('deals', 'expected', '=SIM.MEAN({amount})')");
        run("SELECT pgsheet.add_formula('deals', 'double', '={likely} * 2')");
        run("SELECT pgsheet.add_column('deals', 'estimate', 'dist')");
        let b = get("SELECT id::text FROM shop.deals WHERE name = 'b'");
        run(&format!(
            "SELECT pgsheet.set_formula('deals', '{b}', 'estimate', '=SIM.NORMAL(40, 5)')"
        ));
        let file: Vec<u8> = Spi::get_one("SELECT pgsheet.export_sheet('deals')")
            .unwrap()
            .unwrap();
        let book = xlsx_core::read(&file).unwrap();
        let sheet = &book.sheets[0];
        let table = &sheet.tables[0];
        let header = |name: &str| {
            sheet
                .cells
                .iter()
                .find(|c| c.row == 0 && c.value == xlsx_core::Value::Text(name.to_string()))
                .map(|c| c.column)
                .unwrap()
        };
        let (amount, expected, double, name) = (
            header("amount"),
            header("expected"),
            header("double"),
            header("name"),
        );
        // Excel has no distributions: values, not formulas
        assert!(table.formulas[amount].is_none());
        assert!(table.formulas[expected].is_none());
        assert!(table.formulas[double].is_some());
        let row_a = sheet
            .cells
            .iter()
            .find(|c| c.column == name && c.value == xlsx_core::Value::Text("a".to_string()))
            .unwrap()
            .row;
        let at = |column: usize| match &sheet
            .cells
            .iter()
            .find(|c| (c.row, c.column) == (row_a, column))
            .unwrap()
            .value
        {
            xlsx_core::Value::Number(n) => *n,
            other => panic!("{other:?}"),
        };
        // The mean the app shows, to Excel's 15 digits
        assert!((at(amount) - mean_of("a", "expected")).abs() < 1e-9);
        assert!((at(expected) - at(amount)).abs() < 1e-9);
        // The file comes back without changes
        let back = get_json(&file);
        assert_eq!(back["cells_changed"], serde_json::json!(0), "{back}");
        assert_eq!(back["formulas_changed"], serde_json::json!([]), "{back}");
        // A typed distribution stays one
        let kept = get(&format!(
            "SELECT estimate::text FROM pgsheet.\"_view_deals\" WHERE id = '{b}'"
        ));
        assert!(kept.contains("normal"), "{kept}");
    }

    fn get_json(file: &[u8]) -> serde_json::Value {
        Spi::get_one_with_args::<pgrx::JsonB>(
            "SELECT pgsheet.reimport_sheet('deals', $1, false)",
            &[file.into()],
        )
        .unwrap()
        .unwrap()
        .0
    }

    fn read_simulation(name: &str) -> serde_json::Value {
        Spi::get_one_with_args::<pgrx::JsonB>("SELECT pgsheet.read_simulation($1)", &[name.into()])
            .unwrap()
            .unwrap()
            .0
    }

    #[pg_test]
    fn test_a_simulation_view() {
        setup();
        run("INSERT INTO shop.deals (name, low, likely, high) VALUES ('a', 80, 100, 150)");
        run(r#"SELECT pgsheet.set_simulation('outlook', 'deals',
                   '{"value": "amount", "by": "name", "target": 200}')"#);
        let shown = read_simulation("outlook");
        let total = &shown["total"];
        let mean = total["mean"].as_f64().unwrap();
        // Two rows a of 110, b of 20, c of 0
        assert!((mean - 240.0).abs() < 2.0, "{shown}");
        assert!(total["p5"].as_f64() < total["p50"].as_f64());
        assert!(total["p50"].as_f64() < total["p95"].as_f64());
        assert_eq!(total["histogram"].as_array().map(Vec::len), Some(40));
        let chance = shown["chance"].as_f64().unwrap();
        assert!(chance > 0.8 && chance < 1.0, "{chance}");
        let groups = shown["groups"].as_array().unwrap();
        let labels: Vec<&str> = groups
            .iter()
            .map(|g| g["label"].as_str().unwrap())
            .collect();
        assert_eq!(labels, ["a", "b", "c"]);
        assert!(
            (groups[0]["mean"].as_f64().unwrap() - 220.0).abs() < 2.0,
            "{shown}"
        );
        // What drives the uncertainty: the rows a, named by the first text column
        let drivers = shown["drivers"].as_array().unwrap();
        assert_eq!(drivers.len(), 4);
        assert_eq!(drivers[0]["label"], "a");
        let shares: f64 = drivers.iter().map(|d| d["share"].as_f64().unwrap()).sum();
        assert!((shares - 1.0).abs() < 1e-6, "{shares}");
        assert_eq!(read_simulation("outlook"), shown);
        assert_eq!(
            get("SELECT string_agg(name || ' ' || sheet_name, ', ') FROM pgsheet.list_simulations()"),
            "outlook deals"
        );
        assert_eq!(
            get(
                "SELECT string_agg(action, ', ') FROM pgsheet._definition_changes
                 WHERE object = 'simulation'"
            ),
            "insert"
        );
    }

    #[pg_test]
    fn test_a_simulation_and_its_columns() {
        setup();
        let error = fails(r#"SELECT pgsheet.set_simulation('s', 'deals', '{"value": "low"}')"#);
        assert!(error.contains("distribution"), "{error}");
        let error = fails(r#"SELECT pgsheet.set_simulation('s', 'deals', '{"value": "nope"}')"#);
        assert!(error.contains("nope"), "{error}");
        run("INSERT INTO shop.deals (name, low, likely, high)
             SELECT 'n' || i, 1, 2, 3 FROM generate_series(1, 60) i");
        let error = fails(
            r#"SELECT pgsheet.set_simulation('s', 'deals', '{"value": "amount", "by": "name"}')"#,
        );
        assert!(error.contains("50"), "{error}");
        run(
            r#"SELECT pgsheet.set_simulation('s', 'deals', '{"value": "amount", "label": "name"}')"#,
        );
        assert!(read_simulation("s")["groups"]
            .as_array()
            .unwrap()
            .is_empty());
        let error = fails("SELECT pgsheet.drop_column('deals', 'amount')");
        assert!(error.contains("simulation 's'"), "{error}");
        run("SELECT pgsheet.rename_column('deals', 'amount', 'value')");
        assert_eq!(read_simulation("s")["value"], "value");
        run("SELECT pgsheet.drop_simulation('s')");
        assert_eq!(
            get("SELECT count(*)::text FROM pgsheet.list_simulations()"),
            "0"
        );
    }
}
