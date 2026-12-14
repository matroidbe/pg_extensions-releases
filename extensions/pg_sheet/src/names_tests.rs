//! Named values, and loose cells of imported files, in Postgres.

#[pgrx::pg_schema]
mod tests {
    use pgrx::prelude::*;
    use serde_json::{json, Value as Json};
    use xlsx_core::{DefinedName, Formula, ReadCell, Sheet, Value, Workbook};

    use crate::import::import_book;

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

    fn setup() {
        run("CREATE SCHEMA shop;
             CREATE TABLE shop.deals (id uuid PRIMARY KEY DEFAULT uuidv7(), name text, net numeric, due date);
             INSERT INTO shop.deals (name, net, due) VALUES
                 ('a', 100, '2026-01-31'), ('b', 50, '2026-02-15'), ('c', NULL, NULL)");
        run("SELECT pgsheet.create_sheet('deals', 'shop', 'deals')");
        run("SELECT pgsheet.set_name('VAT_rate', '0.21')");
    }

    fn column(sheet: &str, column: &str) -> String {
        get(&format!(
            "SELECT string_agg(COALESCE(\"{column}\"::text, '-'), '|' ORDER BY id)
             FROM pgsheet.\"_view_{sheet}\""
        ))
    }

    fn names() -> String {
        get(
            "SELECT string_agg(concat_ws(' ', name, value, value_type), ', ' ORDER BY name)
             FROM pgsheet.list_names()",
        )
    }

    #[pg_test]
    fn test_a_name_is_live() {
        setup();
        run("SELECT pgsheet.add_formula('deals', 'total', '={net}*(1+$vat_rate)')");
        // By the engine, in a total that is the same in every row and by row
        run("SELECT pgsheet.add_formula('deals', 'above', '={net}/SUMIF({{net}}, \">\"&$Vat_Rate*300)')");
        assert_eq!(column("deals", "total"), "121|60.5|0");
        assert_eq!(column("deals", "above"), "1|0.5|0");
        let view = get("SELECT 'pgsheet._view_deals'::regclass::oid::text");
        run("SELECT pgsheet.set_name('vat_rate', '0.5')");
        assert_eq!(column("deals", "total"), "150|75|0");
        assert!(
            column("deals", "above").starts_with("-|-|"),
            "150 is too much"
        );
        // Without making the view again, which would drop what depends on it
        assert_eq!(
            view,
            get("SELECT 'pgsheet._view_deals'::regclass::oid::text")
        );
    }

    #[pg_test]
    fn test_types_of_names() {
        setup();
        for (name, value) in [
            ("a_number", " -1.5e3 "),
            ("a_date", "2026-02-01"),
            ("a_time", "2026-02-01 10:30"),
            ("a_bool", "TRUE"),
            ("a_text", "today"),
            ("not_a_date", "2026-02-31"),
            ("réduit", "6%"),
        ] {
            run(&format!("SELECT pgsheet.set_name('{name}', '{value}')"));
        }
        assert_eq!(
            names(),
            "a_bool TRUE boolean, a_date 2026-02-01 date, a_number -1.5e3 numeric, \
             a_text today text, a_time 2026-02-01 10:30 timestamp, \
             not_a_date 2026-02-31 text, réduit 6% text, vat_rate 0.21 numeric"
        );
        run("SELECT pgsheet.add_formula('deals', 'late', '={due}>$a_date')");
        run("SELECT pgsheet.add_formula('deals', 'days', '=$a_date-{due}')");
        run("SELECT pgsheet.add_formula('deals', 'label', '=PROPER($a_text)&$a_number')");
        run("SELECT pgsheet.add_formula('deals', 'from', '=$a_date')");
        assert_eq!(column("deals", "late"), "false|true|false");
        assert!(column("deals", "days").starts_with("1|-14|"));
        assert_eq!(column("deals", "label"), "Today-1500|Today-1500|Today-1500");
        assert_eq!(column("deals", "from"), "2026-02-01|2026-02-01|2026-02-01");

        // A typing error does not turn a rate into text, but asking for it does
        let error = fails("SELECT pgsheet.set_name('vat_rate', '0,19')");
        assert!(error.contains("not a valid numeric"), "{error}");
        run("SELECT pgsheet.set_name('a_date', 'soon', 'text')");
        assert_eq!(column("deals", "from"), "soon|soon|soon");
    }

    #[pg_test]
    fn test_names_are_checked() {
        setup();
        for name in [
            "q1",
            "vat21",
            "a b",
            "1x",
            "",
            "true",
            "x'); DROP TABLE shop.deals; --",
        ] {
            let name = name.replace('\'', "''");
            let error = fails(&format!("SELECT pgsheet.set_name('{name}', '1')"));
            assert!(error.contains("cannot be a name"), "{error}");
        }
        assert!(fails("SELECT pgsheet.set_name('x', '')").contains("not a valid"));
        assert!(fails("SELECT pgsheet.set_name('x', '1', 'evil')").contains("Invalid type"));
        let error = fails("SELECT pgsheet.add_formula('deals', 'f', '=$gone*2')");
        assert!(error.contains("no named value 'gone'"), "{error}");
        run("SELECT pgsheet.set_name('quote', $$it's \\ \"x\"$$)");
        run("SELECT pgsheet.add_formula('deals', 'q', '=$quote')");
        assert!(column("deals", "q").starts_with("it's \\ \"x\"|"));
    }

    #[pg_test]
    fn test_names_in_use_stay() {
        setup();
        run("SELECT pgsheet.add_column('deals', 'extra', 'numeric')");
        run(
            "SELECT pgsheet.set_formula('deals', id, 'extra', '=$vat_rate*100')
             FROM shop.deals WHERE name = 'a'",
        );
        assert_eq!(column("deals", "extra"), "21|-|-");
        run("SELECT pgsheet.set_name('vat_rate', '0.19')");
        assert_eq!(column("deals", "extra"), "19|-|-");
        let error = fails("SELECT pgsheet.drop_name('vat_rate')");
        assert!(
            error.contains("used by a formula of sheet 'deals'"),
            "{error}"
        );
        run("SELECT pgsheet.clear_cell('deals', id, 'extra') FROM shop.deals");
        run("SELECT pgsheet.drop_name('VAT_rate')");
        assert_eq!(names(), "");
        assert!(fails("SELECT pgsheet.drop_name('vat_rate')").contains("no named value"));
    }

    // --- Files --------------------------------------------------------------

    /// Cells such as `B2: 5`, `C1: =A1*2 -> 4`, `D1: @46000` (a date).
    fn sheet(name: &str, cells: &[&str]) -> Sheet {
        let cells = cells.iter().map(|text| {
            let (at, content) = text.split_once(": ").unwrap();
            let (row, column) = xlsx_core::parse_cell(at).unwrap();
            let (formula, content) = match content.strip_prefix('=') {
                Some(rest) => {
                    let (formula, result) = rest.split_once(" -> ").unwrap();
                    let formula = Formula {
                        text: formula.to_string(),
                        written_for: (row, column),
                    };
                    (Some(formula), result)
                }
                None => (None, content),
            };
            let number = content.trim_start_matches('@').parse::<f64>();
            ReadCell {
                row,
                column,
                value: match number {
                    Ok(n) => Value::Number(n),
                    _ if content.starts_with('#') => Value::Error(content.to_string()),
                    _ => Value::Text(content.to_string()),
                },
                formula,
                is_date: content.starts_with('@'),
            }
        });
        Sheet {
            name: name.to_string(),
            cells: cells.collect(),
            ..Sheet::default()
        }
    }

    fn import(sheets: Vec<Sheet>, defined: &[(&str, &str)]) -> Json {
        run("CREATE SCHEMA IF NOT EXISTS shop");
        let book = Workbook {
            sheets,
            names: defined
                .iter()
                .map(|(name, text)| DefinedName {
                    name: name.to_string(),
                    text: text.to_string(),
                    sheet: None,
                })
                .collect(),
            ..Workbook::default()
        };
        import_book(&book, "shop", None).unwrap()
    }

    fn formulas(sheet: &str) -> String {
        get(&format!(
            "SELECT string_agg(col_name || formula_expr, ' ' ORDER BY col_name)
             FROM pgsheet._columns WHERE sheet_name = '{sheet}' AND is_formula"
        ))
    }

    #[pg_test]
    fn test_import_keeps_loose_cells() {
        let report = import(
            vec![
                sheet(
                    "Orders",
                    &[
                        "A1: Item",
                        "B1: Net",
                        "C1: Total",
                        "D1: Share",
                        "E1: Late",
                        "F1: Head",
                        "A2: x",
                        "B2: 100",
                        "C2: =B2*(1+$J$1) -> 121",
                        "D2: =B2/B$5 -> 0.25",
                        "E2: =Inputs!$B$3>0 -> 1",
                        "F2: =B$1&\"!\" -> Net!",
                        "A3: y",
                        "B3: 300",
                        "C3: =B3*(1+$J$1) -> 363",
                        "D3: =B3/B$5 -> 0.75",
                        "E3: =Inputs!$B$3>0 -> 1",
                        "F3: =B$1&\"!\" -> Net!",
                        "B5: =SUM(B2:B3) -> 400",
                        "I1: VAT %:",
                        "J1: 0.21",
                        "J2: 5",
                    ],
                ),
                sheet("Inputs", &["A3: Start (date)", "B3: @46000"]),
            ],
            &[],
        );
        assert_eq!(
            formulas("orders"),
            "Head=\"Net\"&\"!\" Late=$start_date>0 Share={Net}/(SUM({{Net}})) \
             Total={Net}*(1+$vat)"
        );
        assert_eq!(names(), "start_date 2025-12-09 date, vat 0.21 numeric");
        assert_eq!(column("orders", "Total"), "121|363");
        assert_eq!(column("orders", "Share"), "0.25|0.75");
        assert_eq!(
            report["names"],
            json!([
                { "name": "start_date", "from": "cell B3 on worksheet 'Inputs'", "value": "2025-12-09" },
                { "name": "vat", "from": "cell J1 on worksheet 'Orders'", "value": "0.21" },
            ])
        );
        run("SELECT pgsheet.set_name('vat', '0')");
        run("INSERT INTO shop.orders (\"Item\", \"Net\") VALUES ('z', 100)");
        assert_eq!(column("orders", "Total"), "100|300|100");
        assert_eq!(column("orders", "Share"), "0.2|0.6|0.2");
    }

    #[pg_test]
    fn test_import_uses_names_of_the_file() {
        run("SELECT pgsheet.set_name('rate', '9')");
        let lines = |row: usize| {
            [
                format!("A{row}: {row}"),
                format!("B{row}: =A{row}*Rate+Fee -> 1"),
                format!("C{row}: =A{row}*Inputs!$B$1 -> 1"),
                format!("D{row}: =SUM(Amounts)*Double -> 1"),
            ]
        };
        let mut cells: Vec<String> = ["A1: Amount", "B1: B", "C1: C", "D1: D"]
            .map(String::from)
            .to_vec();
        cells.extend(lines(2));
        cells.extend(lines(3));
        let cells: Vec<&str> = cells.iter().map(String::as_str).collect();
        import(
            vec![
                sheet("Data", &cells),
                sheet("Inputs", &["B1: 2", "A1: Some label"]),
            ],
            &[
                ("Rate", "Inputs!$B$1"),
                ("Fee", "0.5"),
                ("Amounts", "Data!$A$2:$A$3"),
                ("Double", "Rate*2"),
                ("Unused", "77"),
            ],
        );
        // 'rate' existed already, and is not shared by accident
        assert_eq!(
            formulas("data"),
            "B={Amount}*$rate_2+$fee C={Amount}*$rate_2 D=SUM({{Amount}})*($rate_2*2)"
        );
        assert_eq!(names(), "fee 0.5 numeric, rate 9 numeric, rate_2 2 numeric");
        assert_eq!(column("data", "B"), "4.5|6.5");
        assert_eq!(column("data", "D"), "20|20");
    }

    #[pg_test]
    fn test_loose_cells_that_cannot_be_used() {
        let row = |row: usize| {
            vec![
                format!("A{row}: {row}"),
                format!("B{row}: =A{row}*$H$1 -> 1"), // a circle
                format!("C{row}: =A{row}*$H$3 -> 1"), // empty
                format!("D{row}: =A{row}*$H$4 -> 1"), // an error
                format!("E{row}: =A{row}*$A$2 -> 1"), // a row of the table
                format!("F{row}: =A{row}*H{row} -> 1"), // another cell in every row
                format!("G{row}: =A{row}*Away -> 1"), // moves along
            ]
        };
        let mut cells: Vec<String> = [
            "A1: A", "B1: B", "C1: C", "D1: D", "E1: E", "F1: F", "G1: G",
        ]
        .map(String::from)
        .to_vec();
        cells.extend(row(6).iter().map(|c| c.replace('6', "2")));
        cells.extend(row(3));
        cells.extend(["I1: =$H$1 -> 1", "H1: =$I$1*2 -> 1", "H2: 8", "H4: #N/A"].map(String::from));
        let cells: Vec<&str> = cells.iter().map(String::as_str).collect();
        let report = import(vec![sheet("Data", &cells)], &[("Away", "Data!K5")]);
        let notes = report["tables"][0]["notes"].to_string();
        for reason in [
            "in B2, it uses cell $H$1, whose formula cannot be used",
            "back to itself",
            "in C2, it uses cell $H$3, which is empty",
            "in D2, it uses cell $H$4, which has the error #N/A",
            "in E2, it uses the fixed cell $A$2",
            "in F3, it uses cell H3, which is empty",
            "in G2, it uses the name Away, which cannot be used",
        ] {
            assert!(notes.contains(reason), "{reason}: {notes}");
        }
        assert_eq!(formulas("data"), "");
        // What was made while trying is gone
        assert_eq!(names(), "");
        assert_eq!(report["names"], json!([]));
    }
}
