//! Importing outside files, in Postgres.

#[pgrx::pg_schema]
mod tests {
    use pgrx::prelude::*;
    use serde_json::{json, Value as Json};
    use xlsx_core::{parse_cell, Formula, ReadCell, Sheet, Table, Value, Workbook};

    use crate::import::import_book;

    /// A cell from a short notation: `=formula -> result`, `@day number`, a
    /// number, TRUE/FALSE, `#error`, or text.
    fn cell(at: &str, content: &str) -> ReadCell {
        let (row, column) = parse_cell(at).unwrap();
        let (formula, content) = match content.strip_prefix('=') {
            Some(rest) => {
                let (formula, result) = rest.split_once(" -> ").unwrap_or((rest, ""));
                let formula = Formula {
                    text: formula.to_string(),
                    written_for: (row, column),
                };
                (Some(formula), result)
            }
            None => (None, content),
        };
        let (is_date, content) = match content.strip_prefix('@') {
            Some(rest) => (true, rest),
            None => (false, content),
        };
        let value = match content {
            "" => Value::Empty,
            "TRUE" => Value::Bool(true),
            "FALSE" => Value::Bool(false),
            _ if content.starts_with('#') => Value::Error(content.to_string()),
            _ => match content.parse::<f64>() {
                Ok(n) => Value::Number(n),
                Err(_) => Value::Text(content.to_string()),
            },
        };
        ReadCell {
            row,
            column,
            value,
            formula,
            is_date,
        }
    }

    /// Rows of cells separated by `|`, from A1 down. Empty cells are left out.
    fn sheet(name: &str, rows: &[&str]) -> Sheet {
        let mut cells = Vec::new();
        for (r, row) in rows.iter().enumerate() {
            for (c, content) in row.split('|').enumerate() {
                if !content.is_empty() {
                    let at = format!("{}{}", xlsx_core::column_letters(c), r + 1);
                    cells.push(cell(&at, content));
                }
            }
        }
        Sheet {
            name: name.to_string(),
            cells,
            ..Sheet::default()
        }
    }

    fn with_table(mut sheet: Sheet, name: &str, first: &str, last: &str) -> Sheet {
        sheet.tables.push(Table {
            name: name.to_string(),
            first: parse_cell(first).unwrap(),
            last: parse_cell(last).unwrap(),
            formulas: Vec::new(),
        });
        sheet
    }

    fn try_import(sheets: Vec<Sheet>, name: Option<&str>) -> Result<Json, String> {
        Spi::run("CREATE SCHEMA IF NOT EXISTS sales").unwrap();
        let book = Workbook {
            sheets,
            ..Workbook::default()
        };
        import_book(&book, "sales", name)
    }

    fn import(sheets: Vec<Sheet>) -> Json {
        try_import(sheets, None).unwrap()
    }

    /// Rows of a query as text, values separated by `|`.
    fn rows(select: &str) -> Vec<String> {
        Spi::get_one::<Vec<String>>(&format!(
            "SELECT array_agg(concat_ws('|', VARIADIC ARRAY(
                 SELECT COALESCE(value, '-') FROM jsonb_each_text(to_jsonb(t) - 'id') WITH ORDINALITY)))
             FROM ({select}) t"
        ))
        .unwrap()
        .unwrap_or_default()
    }

    fn types(table: &str) -> String {
        Spi::get_one(&format!(
            "SELECT string_agg(attname || ' ' || format_type(atttypid, atttypmod), ', ' ORDER BY attnum)
             FROM pg_attribute WHERE attrelid = '{table}'::regclass AND attnum > 0"
        ))
        .unwrap()
        .unwrap()
    }

    #[pg_test]
    fn test_excel_table() {
        let deals = sheet(
            "Data",
            &[
                "Deal Name|Revenue|Won|Closed|Seen|Share|Commission",
                "Acme|100.5|TRUE|@46053|@46053.5|0.5|=Deals[[#This Row],[Revenue]]*F2 -> 50.25",
                "007|200||@46054||0.1|=Deals[[#This Row],[Revenue]]*F3 -> 20",
                "Total|=SUM(B2:B3) -> 300.5",
            ],
        );
        let report = import(vec![with_table(deals, "Deals", "A1", "G3")]);
        assert_eq!(
            report,
            json!({
                "tables": [{
                    "from": "table 'Deals' on worksheet 'Data'",
                    "sheet": "deals", "table": "sales.deals", "rows": 2,
                    "columns": ["Deal Name", "Revenue", "Won", "Closed", "Seen", "Share"],
                    "calculated": ["Commission"],
                    "notes": [
                        "column 'Deal Name' has different kinds of values, so it is text; see A3"
                    ],
                }],
                "names": [],
                "pivots": [], "charts": [],
                "ignored": ["2 cell(s) outside a table on worksheet 'Data'"],
            })
        );
        assert_eq!(
            types("sales.deals"),
            "id uuid, Deal Name text, Revenue numeric, Won boolean, Closed date, \
             Seen timestamp without time zone, Share numeric"
        );
        assert_eq!(
            rows(
                r#"SELECT id, "Deal Name" a, "Closed" b, "Commission" c, "Seen" d FROM pgsheet._view_deals ORDER BY id"#
            ),
            [
                "Acme|2026-01-31|50.25|2026-01-31T12:00:00",
                "7|2026-02-01|20|-"
            ]
        );

        // From now on Postgres has the raw data
        Spi::run(r#"UPDATE sales.deals SET "Revenue" = 1000 WHERE "Deal Name" = 'Acme'"#).unwrap();
        assert_eq!(
            rows(r#"SELECT "Commission" FROM pgsheet._view_deals ORDER BY id LIMIT 1"#),
            ["500"]
        );
    }

    /// A title, a range with totals, and a smaller list beside it.
    #[pg_test]
    fn test_plain_range() {
        let report = import(vec![sheet(
            "Q1 sales (EU)",
            &[
                "Report 2026",
                "Made by|Jan",
                "",
                "name|qty|price|total",
                "a|2|1.5|=B5*C5 -> 3",
                "b|3|2|=B6*C6 -> 6",
                "Total|=SUM(B5:B6) -> 5||=SUM(D5:D6) -> 9",
                "",
                "notes",
            ],
        )]);
        let table = &report["tables"][0];
        assert_eq!(table["from"], "range A4:D6 on worksheet 'Q1 sales (EU)'");
        assert_eq!(table["table"], "sales.q1_sales_eu");
        assert_eq!(table["calculated"], json!(["total"]));
        assert_eq!(
            report["ignored"],
            json!([
                "7 cell(s) outside a table on worksheet 'Q1 sales (EU)'",
                "totals in row 7 of worksheet 'Q1 sales (EU)'"
            ])
        );
        assert_eq!(
            rows("SELECT name, total FROM pgsheet._view_q1_sales_eu ORDER BY id"),
            ["a|3", "b|6"]
        );
    }

    /// What pg_sheet cannot calculate is imported as the results in the file.
    #[pg_test]
    fn test_formulas_that_stay_data() {
        let report = import(vec![sheet(
            "t",
            &[
                "x|tax|seek|mixed|uses tax|a|b",
                "1|=A2*$H$1 -> 0.2|=CELL(\"row\",A2) -> 1|=A2 -> 1|=B2*10 -> 2|=G2 -> 1|=F2 -> 1",
                "2|=A3*$H$1 -> 0.4|=CELL(\"row\",A3) -> 2|5|=B3*10 -> 4|=G3 -> 1|=F3 -> 1",
            ],
        )]);
        let table = &report["tables"][0];
        assert_eq!(table["calculated"], json!(["uses tax", "b"]));
        assert_eq!(
            table["notes"],
            json!([
                "column 'tax' is imported as data, not as a calculation: in B2, it uses cell $H$1, which is empty",
                "column 'mixed' is imported as data, not as a calculation: D3 has no formula",
                "column 'seek' is imported as data, not as a calculation: CELL is not supported: \
                 it depends on the position of a cell, and rows of a table have none",
                "column 'a' is imported as data, not as a calculation: its formulas refer to each \
                 other in a circle",
            ])
        );
        assert_eq!(
            rows(r#"SELECT tax, "uses tax" u, b FROM pgsheet._view_t ORDER BY id"#),
            ["1|2|0.2", "1|4|0.4"]
        );
    }

    /// Lookups into another worksheet, whole columns by position, sums across.
    #[pg_test]
    fn test_formulas_over_other_tables() {
        let report = import(vec![
            sheet(
                "Orders",
                &[
                    "sku|jan|feb|total|price|label|share|vat",
                    "A|1|2|=SUM(B2:C2) -> 3|=VLOOKUP(A2,Prices!$A:$C,3,FALSE) -> 10|=INDEX(Prices!$B$2:$B$3,MATCH(A2,Prices!$A$2:$A$3,0)) -> Anvil|=D2/SUM($D$2:$D$3) -> 0.3|=E2*Prices!$F$1 -> 2.1",
                    "B|3|4|=SUM(B3:C3) -> 7|=VLOOKUP(A3,Prices!$A:$C,3,FALSE) -> 2|=INDEX(Prices!$B$2:$B$3,MATCH(A3,Prices!$A$2:$A$3,0)) -> Bolt|=D3/SUM($D$2:$D$3) -> 0.7|=E3*Prices!$F$1 -> 0.42",
                ],
            ),
            sheet("Prices", &["sku|label|price||rate|0.21", "A|Anvil|10", "B|Bolt|2"]),
        ]);
        let orders = &report["tables"][0];
        assert_eq!(
            orders["calculated"],
            json!(["total", "price", "label", "share", "vat"])
        );
        assert_eq!(
            report["names"],
            json!([{ "name": "rate", "from": "cell F1 on worksheet 'Prices'", "value": "0.21" }])
        );
        Spi::run("UPDATE sales.prices SET price = 5, label = 'Axe' WHERE sku = 'A'").unwrap();
        Spi::run("UPDATE sales.orders SET feb = 20 WHERE sku = 'A'").unwrap();
        assert_eq!(
            rows("SELECT total a, price b, label c, share d, vat e FROM pgsheet._view_orders ORDER BY id"),
            ["21|5|Axe|0.75|1.05", "7|2|Bolt|0.25|0.42"]
        );
    }

    /// A total below the data would be missing from the result.
    #[pg_test]
    fn test_range_with_other_numbers_is_refused() {
        let report = import(vec![sheet(
            "t",
            &["x|y", "1|=SUM(A:A) -> 12", "2|=SUM(A:A) -> 12", "", "9"],
        )]);
        assert_eq!(
            report["tables"][0]["notes"][0],
            "column 'y' is imported as data, not as a calculation: in B2, it uses the range A:A: \
             it includes A5, which is not in the table"
        );
    }

    #[pg_test]
    fn test_results_are_compared() {
        let report = import(vec![sheet(
            "t",
            &[
                "x|y|z",
                "1|=A2*2 -> 2|=1/A2 -> 1",
                "2|=A3*2 -> 5|=1/A3 -> 0.5",
                "0|=A4*2|=1/A4 -> #DIV/0!",
            ],
        )]);
        assert_eq!(
            report["tables"][0]["notes"],
            json!(["column 'y': 1 result(s) differ from the file; B3 is 5 in the file and 4 here"])
        );
    }

    #[pg_test]
    fn test_names() {
        let long = "é".repeat(40);
        let report = import(vec![sheet(
            "2026",
            &[
                &format!("ID|Name |name.|xmin|a{{b}}|{long}|{long}x|twice"),
                "7|x|y|1|2|3|4|=H$1&A2 -> z",
                "8|x|y|1|2|3|4|=A3&E3 -> 82",
            ],
        )]);
        let table = &report["tables"][0];
        let cut = "é".repeat(31);
        let shorter = format!("{}_2", "é".repeat(30));
        assert_eq!(table["sheet"], "t_2026");
        assert_eq!(
            table["columns"],
            json!(["file_id", "Name", "name.", "xmin_", "a(b)", cut, shorter, "twice"])
        );
    }

    /// Headers that had to change still work in formulas.
    #[pg_test]
    fn test_formulas_follow_renamed_columns() {
        let t = sheet(
            "s",
            &[
                "Id|x}|sum",
                "7|1|=T[[#This Row],[Id]]+T[[#This Row],[x}]]+A2 -> 15",
            ],
        );
        let report = import(vec![with_table(t, "T", "A1", "C2")]);
        assert_eq!(report["tables"][0]["calculated"], json!(["sum"]));
        assert_eq!(rows("SELECT sum FROM pgsheet._view_t"), ["15"]);
    }

    #[pg_test]
    fn test_uuid_column_is_the_key() {
        let a = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a12";
        let b = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";
        let report = import(vec![sheet(
            "t",
            &[
                "id|x|y",
                &format!("{a}|1|=B2+1 -> 2"),
                &format!("{b}|2|=B3+1 -> 3"),
            ],
        )]);
        assert_eq!(report["tables"][0]["notes"], json!([]));
        let x = Spi::get_one::<String>(&format!("SELECT x::text FROM sales.t WHERE id = '{b}'"));
        assert_eq!(x.unwrap().as_deref(), Some("2"));
    }

    #[pg_test]
    fn test_awkward_values() {
        let report = import(vec![sheet(
            "t",
            &[
                "at|old|err|big|dates and text",
                "@0.5|@5|#N/A|1e300|@46053",
                "@0.25|@46053|4|1e-300|soon",
            ],
        )]);
        assert_eq!(
            types("sales.t"),
            "id uuid, at numeric, old numeric, err numeric, big numeric, dates and text text"
        );
        assert_eq!(report["tables"][0]["notes"].as_array().unwrap().len(), 4);
        assert_eq!(
            rows(r#"SELECT at a, "dates and text" b, err c FROM sales.t ORDER BY id"#),
            ["0.5|2026-01-31|-", "0.25|soon|4"]
        );
    }

    #[pg_test]
    fn test_several_tables_and_names() {
        let two = || {
            vec![
                sheet("A", &["x|y", "1|2"]),
                sheet("B", &["x|y", "1|2"]),
                sheet("C", &["just text"]),
            ]
        };
        let report = try_import(two(), Some("May")).unwrap();
        let sheets: Vec<_> = report["tables"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| &t["sheet"])
            .collect();
        assert_eq!(sheets, ["may_a", "may_b"]);
        assert_eq!(
            try_import(two(), Some("May")).unwrap_err(),
            "range A1:B2 on worksheet 'A': A table or sheet 'may_a' already exists. Pass another \
             name to import this next to it"
        );
        assert!(try_import(vec![sheet("C", &["just text", "more"])], None)
            .unwrap_err()
            .starts_with("No table found"));
    }

    #[pg_test]
    fn test_missing_results_are_an_error() {
        let error = try_import(vec![sheet("t", &["x|y", "1|=A2*$Z$9"])], None).unwrap_err();
        assert!(
            error.contains("has no result for B2") && error.contains("in Excel"),
            "{error}"
        );
    }

    /// XlsxWriter stores 0 for every formula, and asks for a calculation.
    #[pg_test]
    fn test_placeholder_results_are_not_imported() {
        Spi::run("CREATE SCHEMA sales").unwrap();
        let mut book = Workbook {
            sheets: vec![sheet("t", &["x|y|z", "1|=A2*2 -> 0|=A2*$Z$9 -> 0"])],
            needs_calculation: true,
            ..Workbook::default()
        };
        let error = import_book(&book, "sales", None).unwrap_err();
        assert!(error.contains("has no result for C2"), "{error}");
        // A usable formula needs no result, and is not compared with it
        book.sheets = vec![sheet("t", &["x|y", "1|=A2*2 -> 0"])];
        let report = import_book(&book, "sales", None).unwrap();
        assert_eq!(report["tables"][0]["notes"], json!([]));
        assert_eq!(rows("SELECT y FROM pgsheet._view_t"), ["2"]);
    }

    /// Names from the file are data, not SQL.
    #[pg_test]
    fn test_file_names_cannot_inject_sql() {
        Spi::run("CREATE TABLE public.victim ()").unwrap();
        let evil = r#"x" int); DROP TABLE public.victim; --"#;
        let report = try_import(vec![sheet(evil, &[&format!("{evil}|y"), "1|2"])], None).unwrap();
        assert_eq!(report["tables"][0]["columns"][0], evil);
        assert!(try_import(vec![sheet("t", &["x|y", "1|2"])], Some("y\"; DROP TABLE x")).is_ok());
        assert_eq!(
            rows("SELECT 1 FROM to_regclass('public.victim') v WHERE v IS NOT NULL"),
            ["1"]
        );
    }

    #[pg_test(error = "Schema 'nowhere' does not exist")]
    fn test_unknown_schema() {
        let book = Workbook {
            sheets: vec![sheet("t", &["x|y", "1|2"])],
            ..Workbook::default()
        };
        if let Err(e) = import_book(&book, "nowhere", None) {
            pgrx::error!("{e}");
        }
    }

    /// An own export goes back with reimport_sheet.
    #[pg_test]
    fn test_own_export_is_refused() {
        import(vec![sheet("t", &["x|y", "1|2"])]);
        let file = Spi::get_one::<Vec<u8>>("SELECT pgsheet.export_sheet('t')")
            .unwrap()
            .unwrap();
        let error = crate::import::import_impl(&file, "sales", Some("again")).unwrap_err();
        assert!(error.contains("export of sheet 't'"), "{error}");
        // Elsewhere, or once forgotten, it is a file like any other
        Spi::run("SELECT pgsheet.expire_exports('t', '0 seconds')").unwrap();
        let report = crate::import::import_impl(&file, "sales", Some("again")).unwrap();
        assert_eq!(report["tables"][0]["columns"], json!(["x", "y"]));
    }
}
