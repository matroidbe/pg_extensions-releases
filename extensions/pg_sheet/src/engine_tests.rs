//! Excel's functions over rows, columns and other sheets, in Postgres.

#[pgrx::pg_schema]
mod tests {
    use pgrx::prelude::*;

    /// Sheet 'deals' with an input conf, and sheet 'prices'.
    fn setup() {
        run("CREATE SCHEMA shop;
             CREATE TABLE shop.deals (id uuid PRIMARY KEY DEFAULT uuidv7(), name text,
                 stage text, sku text, revenue numeric, due date, won boolean);
             INSERT INTO shop.deals (name, stage, sku, revenue, due, won) VALUES
                 ('acme corp', 'Won', 'A', 100, '2026-01-31', true),
                 ('beta', 'Lost', 'B', 50, '2026-02-15', false),
                 ('gamma', 'Won', 'A', 25.5, '2026-03-01', NULL),
                 ('delta', 'Open', 'Z', NULL, NULL, NULL);
             CREATE TABLE shop.prices (id uuid PRIMARY KEY DEFAULT uuidv7(), sku text,
                 label text, price numeric, since date);
             INSERT INTO shop.prices (sku, label, price, since) VALUES
                 ('A', 'Anvil', 10, '2025-01-01'), ('B', 'Bolt', 2.5, '2025-06-01')");
        run("SELECT pgsheet.create_sheet('deals', 'shop', 'deals')");
        run("SELECT pgsheet.add_column('deals', 'conf', 'numeric')");
        run("SELECT pgsheet.create_sheet('prices', 'shop', 'prices')");
    }

    fn run(sql: &str) {
        Spi::run(sql).unwrap();
    }

    fn add(sheet: &str, column: &str, formula: &str) {
        let formula = formula.replace('\'', "''");
        run(&format!(
            "SELECT pgsheet.add_formula('{sheet}', '{column}', '{formula}')"
        ));
    }

    /// A column of a sheet, top to bottom; `-` is an empty cell.
    fn column(sheet: &str, column: &str) -> String {
        Spi::get_one(&format!(
            "SELECT string_agg(COALESCE(\"{column}\"::text, '-'), '|' ORDER BY id)
             FROM pgsheet.\"_view_{sheet}\""
        ))
        .unwrap()
        .unwrap()
    }

    fn type_of(sheet: &str, column: &str) -> String {
        Spi::get_one(&format!(
            "SELECT format_type(atttypid, atttypmod) FROM pg_attribute
             WHERE attrelid = 'pgsheet._view_{sheet}'::regclass AND attname = '{column}'"
        ))
        .unwrap()
        .unwrap()
    }

    /// The results of a formula in 'deals', and their type.
    fn results(formula: &str) -> (String, String) {
        add("deals", "f", formula);
        (column("deals", "f"), type_of("deals", "f"))
    }

    #[pg_test]
    fn test_excel_functions() {
        setup();
        let number = "double precision";
        for (formula, expected, sql_type) in [
            // Whole columns
            ("=SUM({{revenue}})", "175.5|175.5|175.5|175.5", number),
            (
                "=ROUND({revenue}/SUM({{revenue}})*1755,6)",
                "1000|500|255|0",
                number,
            ),
            (
                "=SUMIFS({{revenue}}, {{stage}}, {stage})",
                "125.5|50|125.5|0",
                number,
            ),
            ("=COUNTIF({{stage}}, \"Won\")", "2|2|2|2", number),
            ("=RANK({revenue}, {{revenue}})", "1|2|3|-", number),
            (
                "=AVERAGEIF({{stage}},\"<>Open\",{{revenue}})",
                "58.5|58.5|58.5|58.5",
                number,
            ),
            (
                "=MAX({{due}})",
                "2026-03-01|2026-03-01|2026-03-01|2026-03-01",
                "date",
            ),
            ("=STDEV.S({{revenue}})>30", "true|true|true|true", "boolean"),
            (
                "=SUMPRODUCT(({{stage}}=\"Won\")*{{revenue}})",
                "125.5|125.5|125.5|125.5",
                number,
            ),
            (
                "=({revenue}-MIN({{revenue}}))/(MAX({{revenue}})-MIN({{revenue}}))>0.5",
                "true|false|false|false",
                "boolean",
            ),
            (
                "=IF({stage}=\"Won\",SUMIFS({{revenue}},{{stage}},\"Won\"),SUM({{revenue}},1))",
                "125.5|176.5|125.5|176.5",
                number,
            ),
            // Other sheets
            (
                "=XLOOKUP({sku},{{prices}{sku}},{{prices}{price}})",
                "10|2.5|10|-",
                number,
            ),
            (
                "=XLOOKUP({sku},{{prices}{sku}},{{prices}{label}},\"none\")",
                "Anvil|Bolt|Anvil|none",
                "text",
            ),
            (
                "=VLOOKUP({sku},{{prices}{sku}{label}{price}{since}},4,FALSE)",
                "2025-01-01|2025-06-01|2025-01-01|-",
                "date",
            ),
            (
                "=IFERROR(INDEX({{prices}{label}},MATCH({sku},{{prices}{sku}},0)),\"?\")",
                "Anvil|Bolt|Anvil|?",
                "text",
            ),
            // The own row
            ("=PROPER({name})", "Acme Corp|Beta|Gamma|Delta", "text"),
            (
                "=TEXT({revenue},\"#,##0.00\")",
                "100.00|50.00|25.50|0.00",
                "text",
            ),
            (
                "=EOMONTH({due},1)",
                "2026-02-28|2026-03-31|2026-04-30|-",
                "date",
            ),
            ("=NETWORKDAYS({due},{due}+6)", "5|5|5|-", number),
            (
                "=SWITCH({stage},\"Won\",1,\"Lost\",0,-1)",
                "1|0|1|-1",
                number,
            ),
            (
                "=ROUNDUP(PMT(0.05/12,60,-{revenue}),2)",
                "1.89|0.95|0.49|0",
                number,
            ),
            (
                "=ISNUMBER(SEARCH(\"a\",{name}))",
                "true|true|true|true",
                "boolean",
            ),
            (
                "=TEXTJOIN(\"-\",TRUE,{stage},{sku},{won})",
                "Won-A-TRUE|Lost-B-FALSE|Won-A|Open-Z",
                "text",
            ),
            ("={name}*2", "-|-|-|-", number),
        ] {
            let (found, found_type) = results(formula);
            assert_eq!(found, expected, "{formula}");
            assert_eq!(found_type, sql_type, "{formula}");
        }
    }

    /// The same clock as Postgres, also in another time zone.
    #[pg_test]
    fn test_clock() {
        setup();
        add("deals", "f", "=EDATE(TODAY(),0)");
        add("deals", "g", "=TEXT(NOW(),\"yyyy-mm-dd hh\")");
        for zone in ["Pacific/Kiritimati", "Pacific/Pago_Pago"] {
            run(&format!("SET LOCAL timezone = '{zone}'"));
            let same = Spi::get_one::<bool>(
                "SELECT bool_and(f = current_date AND g = to_char(localtimestamp, 'YYYY-MM-DD HH24'))
                 FROM pgsheet._view_deals",
            );
            assert_eq!(same.unwrap(), Some(true), "{zone}");
        }
    }

    /// Results are live, also when another sheet changes.
    #[pg_test]
    fn test_live() {
        setup();
        add("prices", "with vat", "={price}*1.21");
        add("deals", "share", "={revenue}/SUM({{revenue}})");
        add(
            "deals",
            "cost",
            "=XLOOKUP({sku},{{prices}{sku}},{{prices}{with vat}},0)",
        );
        add("deals", "total", "=SUM({{cost}})");
        assert_eq!(column("deals", "total"), "27.225|27.225|27.225|27.225");
        run("UPDATE shop.prices SET price = 100 WHERE sku = 'B'");
        run("UPDATE shop.deals SET revenue = 1000 WHERE name = 'beta'");
        assert_eq!(column("deals", "cost"), "12.1|121|12.1|0");
        assert_eq!(column("deals", "total"), "145.2|145.2|145.2|145.2");
        // One row only
        let one = Spi::get_one::<f64>("SELECT cost FROM pgsheet._view_deals WHERE name = 'beta'");
        assert_eq!(one.unwrap(), Some(121.0));
    }

    /// Enough rows for batches, with few and with many different inputs.
    #[pg_test]
    fn test_many_rows() {
        run("CREATE SCHEMA shop;
             CREATE TABLE shop.many AS SELECT uuidv7() AS id, i, i % 7 AS kind
             FROM generate_series(1, 3000) i");
        run("SELECT pgsheet.create_sheet('many', 'shop', 'many')");
        add("many", "a", "=SUMIFS({{i}},{{kind}},{kind})");
        add("many", "b", "=RANK({i},{{i}})");
        let wrong = Spi::get_one::<i64>(
            "SELECT count(*) FROM (SELECT *, sum(i) OVER (PARTITION BY kind) AS s FROM pgsheet._view_many) v
             WHERE a IS DISTINCT FROM s OR b IS DISTINCT FROM 3001 - i",
        );
        assert_eq!(wrong.unwrap(), Some(0));
    }

    #[pg_test]
    fn test_engine_cell_formulas() {
        setup();
        run("SELECT pgsheet.set_formula('deals', id, 'conf',
                 '=XLOOKUP({sku},{{prices}{sku}},{{prices}{price}})+MAX({{revenue}})')
             FROM shop.deals WHERE name = 'acme corp'");
        assert_eq!(column("deals", "conf"), "110|-|-|-");
        // A snapshot calculates again
        let snapshot = Spi::get_one::<String>("SELECT pgsheet.snapshot('deals')")
            .unwrap()
            .unwrap();
        run("UPDATE shop.prices SET price = 1");
        run(&format!("SELECT pgsheet.restore('deals', '{snapshot}')"));
        assert_eq!(column("deals", "conf"), "101|-|-|-");
    }

    /// Other sheets follow a rename, and block a drop.
    #[pg_test]
    fn test_used_by_another_sheet() {
        setup();
        run("SELECT pgsheet.add_column('prices', 'extra', 'numeric')");
        run("SELECT pgsheet.set_value('prices', id, 'extra', '3') FROM shop.prices");
        add("deals", "f", "=SUM({{prices}{extra}})");
        run("SELECT pgsheet.rename_column('prices', 'extra', 'more')");
        assert_eq!(column("deals", "f"), "6|6|6|6");
        let formula = Spi::get_one::<String>(
            "SELECT formula_expr FROM pgsheet._columns WHERE sheet_name = 'deals' AND col_name = 'f'",
        );
        assert_eq!(formula.unwrap().unwrap(), "=SUM({{prices}{more}})");
    }

    #[pg_test(
        error = "Column 'extra' is used by formula column 'f' of sheet 'deals'; change or drop that first"
    )]
    fn test_drop_a_column_in_use() {
        setup();
        run("SELECT pgsheet.add_column('prices', 'extra', 'numeric')");
        add("deals", "f", "=SUM({{prices}{extra}})");
        run("SELECT pgsheet.drop_column('prices', 'extra')");
    }

    #[pg_test(
        error = "Sheet 'prices' is used by formula column 'f' of sheet 'deals'; change or drop that first"
    )]
    fn test_drop_a_sheet_in_use() {
        setup();
        add("deals", "f", "=SUM({{prices}{price}})");
        run("SELECT pgsheet.drop_sheet('prices')");
    }

    #[pg_test(error = "Circular reference: the formula of column 'back' leads back to itself")]
    fn test_circle_between_sheets() {
        setup();
        add("prices", "back", "={price}");
        add("deals", "f", "=SUM({{prices}{back}})");
        add("prices", "back", "=SUM({{deals}{f}})");
    }

    #[pg_test(error = "Circular reference between formula columns: f")]
    fn test_column_over_itself() {
        setup();
        add("deals", "f", "=SUM({{f}})");
    }

    /// Nothing may reach the engine that can end the server process.
    #[pg_test]
    fn test_refused_functions() {
        setup();
        for (formula, reason) in [
            (
                "=LET(y,LAMBDA(g,g(g)),y(y))",
                "could take down the database server",
            ),
            ("=SUM(EXPAND({revenue},1000000,10000))", "could take down"),
            ("=IF(TRUE,REDUCE(0,{{revenue}},1),2)", "could take down"),
            ("=BASE(1,2,1000000000)", "up to 255"),
            ("=BASE(1,2,{revenue})", "up to 255"),
            ("=SUM(WRAPROWS({{revenue}},1E9))", "could take down"),
            (
                "=FACT(FACT({revenue}))",
                "inside a function of the same kind",
            ),
            ("=FACT({{revenue}})", "takes single values"),
            ("=ROW()", "position"),
            ("=INDIRECT(\"A1\")", "position"),
            ("=RAND()", "every time"),
            ("=WEBSERVICE(\"http://x\")", "WEBSERVICE is not supported"),
            ("=NOSUCH({revenue})", "NOSUCH is not supported"),
            ("=VLOOKUP({sku})", "number and order of the arguments"),
            (
                "=SUM({{prices}{nope}})",
                "Column 'nope' not found in sheet 'prices'",
            ),
            ("=SUM({{nowhere}{x}})", "Sheet 'nowhere' not found"),
            ("=SUM(A1:A3)", "position"),
        ] {
            let error = crate::columns::add_formula_column_impl("deals", "f", formula);
            let error = error.expect_err(formula);
            assert!(error.contains(reason), "{formula}: {error}");
            run("DELETE FROM pgsheet._columns WHERE col_name = 'f'");
        }
    }

    /// Values that would keep the engine busy for ever, or make it panic, give
    /// an empty cell; the other rows are calculated.
    #[pg_test]
    fn test_extreme_values() {
        setup();
        run("UPDATE shop.deals SET revenue = 1e15 WHERE name = 'beta'");
        for (formula, expected) in [
            ("=FACT({revenue}/10)", "3628800|-|2|1"),
            ("=COMBIN({revenue},2)", "4950|-|300|-"),
            (
                "=DOLLAR({revenue}*1000000)",
                "$100,000,000.00|-|$25,500,000.00|$0.00",
            ),
            (
                "=TEXT({revenue},\"0\")&SUM({{conf}})",
                "1000|10000000000000000|260|00",
            ),
            ("=SEARCH(REPT(\"a\",{revenue}),REPT(\"a\",1000))", "1|-|1|1"),
        ] {
            assert_eq!(results(formula).0, expected, "{formula}");
        }
    }

    /// The reader's rights count, also inside the engine.
    #[pg_test]
    fn test_row_level_security_applies_to_whole_columns() {
        setup();
        add("deals", "f", "=SUM({{prices}{price}})");
        run("CREATE ROLE reader;
             GRANT USAGE ON SCHEMA shop TO reader;
             GRANT SELECT ON ALL TABLES IN SCHEMA shop, pgsheet TO reader;
             ALTER TABLE shop.prices ENABLE ROW LEVEL SECURITY;
             CREATE POLICY p ON shop.prices FOR SELECT USING (sku = 'B')");
        assert_eq!(column("deals", "f"), "12.5|12.5|12.5|12.5");
        run("SET LOCAL ROLE reader");
        let seen = column("deals", "f");
        run("RESET ROLE");
        assert_eq!(seen, "2.5|2.5|2.5|2.5");
    }

    /// Text from the data is text, whatever it looks like.
    #[pg_test]
    fn test_data_is_not_a_formula() {
        setup();
        run("UPDATE shop.deals SET name = '=1+1' WHERE name = 'beta'");
        run("UPDATE shop.deals SET name = '''quoted' WHERE name = 'gamma'");
        assert_eq!(
            results("=PROPER({name})&\"\"").0,
            "Acme Corp|=1+1|'Quoted|Delta"
        );
        assert_eq!(results("=COUNTIF({{name}},\"=1+1\")").0, "0|0|0|0");
        assert_eq!(
            results("=TEXTJOIN(\",\",TRUE,{{name}})")
                .0
                .matches("=1+1")
                .count(),
            4
        );
    }
}
