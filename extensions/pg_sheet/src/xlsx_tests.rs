//! Export to Excel and back, in Postgres.

#[pgrx::pg_schema]
mod tests {
    use pgrx::prelude::*;
    use xlsx_core::{Column, Format, NamedValue, OutCell, TableFile, Value};

    const ACME: &str = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";
    const BETA: &str = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a12";

    /// Sheet 'p' over two deals: inputs conf, note and seen, formula weighted.
    fn setup() {
        Spi::run(&format!(
            "CREATE SCHEMA sales;
             CREATE TABLE sales.deals (
                 id uuid PRIMARY KEY, name text, revenue numeric, big bigint,
                 due date, won boolean, at timestamptz);
             INSERT INTO sales.deals VALUES
                 ('{ACME}', 'Acme', 100.5, 9007199254740993, '2026-01-31', true, '2026-03-01 12:00+00'),
                 ('{BETA}', ' Beta & <co>', 200, 5, '1850-01-01', NULL, NULL);"
        ))
        .unwrap();
        run("SELECT pgsheet.create_sheet('p', 'sales', 'deals')");
        run("SELECT pgsheet.add_column('p', 'conf', 'numeric')");
        run("SELECT pgsheet.add_column('p', 'note', 'text')");
        run("SELECT pgsheet.add_column('p', 'seen', 'timestamptz')");
        run("SELECT pgsheet.add_formula('p', 'weighted', '={revenue} * {conf}')");
        run(&format!(
            "SELECT pgsheet.set_value('p', '{ACME}', 'conf', '0.5')"
        ));
        run(&format!(
            "SELECT pgsheet.set_formula('p', '{BETA}', 'conf', '={{big}} / 10')"
        ));
    }

    fn run(sql: &str) {
        Spi::run(sql).unwrap();
    }

    fn text(sql: &str) -> Option<String> {
        Spi::get_one(sql).unwrap()
    }

    fn cell(id: &str, column: &str) -> Option<String> {
        text(&format!(
            "SELECT \"{column}\"::text FROM pgsheet.\"_view_p\" WHERE id = '{id}'"
        ))
    }

    fn some(value: &str) -> Option<String> {
        Some(value.to_string())
    }

    fn export() -> Vec<u8> {
        Spi::get_one("SELECT pgsheet.export_sheet('p')")
            .unwrap()
            .unwrap()
    }

    fn import(file: &[u8]) -> serde_json::Value {
        import_as(file, false)
    }

    fn import_as(file: &[u8], overwrite: bool) -> serde_json::Value {
        Spi::get_one_with_args::<pgrx::JsonB>(
            "SELECT pgsheet.reimport_sheet('p', $1, $2)",
            &[file.into(), overwrite.into()],
        )
        .unwrap()
        .unwrap()
        .0
    }

    /// Open the file, let `change` edit it, and save it.
    fn edit(file: &[u8], change: impl FnOnce(&mut TableFile)) -> Vec<u8> {
        let book = xlsx_core::read(file).unwrap();
        let sheet = &book.sheets[0];
        let table = &sheet.tables[0];
        let at = |row: usize, column: usize| {
            sheet
                .cells
                .iter()
                .find(|c| (c.row, c.column) == (row, column))
        };
        let columns: Vec<Column> = (0..=table.last.1)
            .map(|c| {
                let Some(Value::Text(name)) = at(0, c).map(|c| c.value.clone()) else {
                    panic!("no header in column {c}");
                };
                let date = (1..=table.last.0).any(|r| at(r, c).is_some_and(|c| c.is_date));
                Column {
                    name,
                    format: if date {
                        Format::DateTime
                    } else {
                        Format::General
                    },
                    hidden: false,
                    shaded: false,
                    formula: table.formulas[c].clone(),
                }
            })
            .collect();
        let rows = (1..=table.last.0)
            .map(|r| {
                (0..=table.last.1)
                    .map(|c| match at(r, c) {
                        Some(cell) => OutCell {
                            value: cell.value.clone(),
                            formula: cell.formula.as_ref().map(|f| f.text.clone()),
                        },
                        None => OutCell::default(),
                    })
                    .collect()
            })
            .collect();
        let names = book
            .names
            .iter()
            .map(|n| {
                let (_, row, column) = xlsx_core::refs::single_cell(&n.text).unwrap();
                let mut cells = book.sheets[1].cells.iter();
                let cell = cells.find(|c| (c.row, c.column) == (row, column)).unwrap();
                NamedValue {
                    name: n.name.clone(),
                    value: cell.value.clone(),
                    format: if cell.is_date {
                        Format::Date
                    } else {
                        Format::General
                    },
                }
            })
            .collect();
        let mut file = TableFile {
            name: sheet.name.clone(),
            columns,
            rows,
            names,
            pivots: Vec::new(),
            charts: Vec::new(),
            property: book.properties.into_iter().next().unwrap(),
        };
        change(&mut file);
        xlsx_core::write(&file).unwrap()
    }

    fn position(file: &TableFile, column: &str) -> usize {
        file.columns.iter().position(|c| c.name == column).unwrap()
    }

    fn put(file: &mut TableFile, row: usize, column: &str, value: Value) {
        let column = position(file, column);
        file.rows[row][column] = OutCell {
            value,
            formula: None,
        };
    }

    fn put_formula(file: &mut TableFile, row: usize, column: &str, formula: &str) {
        let column = position(file, column);
        file.rows[row][column] = OutCell {
            value: Value::Number(0.0),
            formula: Some(formula.to_string()),
        };
    }

    fn add_column(file: &mut TableFile, name: &str, cells: Vec<OutCell>) {
        file.columns.push(Column {
            name: name.to_string(),
            format: Format::General,
            hidden: false,
            shaded: false,
            formula: None,
        });
        for (row, cell) in file.rows.iter_mut().zip(cells) {
            row.push(cell);
        }
    }

    fn formula(text: &str) -> OutCell {
        OutCell {
            value: Value::Empty,
            formula: Some(text.to_string()),
        }
    }

    fn value(value: Value) -> OutCell {
        OutCell {
            value,
            formula: None,
        }
    }

    #[pg_test]
    fn test_export_holds_the_sheet() {
        setup();
        let book = xlsx_core::read(&export()).unwrap();
        let sheet = &book.sheets[0];
        assert_eq!(
            (sheet.name.as_str(), sheet.tables[0].name.as_str()),
            ("p", "p")
        );
        let row = |r: usize| -> Vec<Value> {
            (0..=sheet.tables[0].last.1)
                .map(|c| {
                    let cell = sheet.cells.iter().find(|x| (x.row, x.column) == (r, c));
                    cell.map(|x| x.value.clone()).unwrap_or_default()
                })
                .collect()
        };
        let t = |s: &str| Value::Text(s.to_string());
        assert_eq!(
            row(0),
            [
                "id", "name", "revenue", "big", "due", "won", "at", "conf", "note", "seen",
                "weighted"
            ]
            .map(t)
        );
        assert_eq!(
            row(1)[..6],
            [
                t(ACME),
                t("Acme"),
                Value::Number(100.5),
                t("9007199254740993"),
                Value::Number(46053.0),
                Value::Bool(true),
            ]
        );
        assert_eq!(
            row(1)[7..],
            [
                Value::Number(0.5),
                Value::Empty,
                Value::Empty,
                Value::Number(50.25)
            ]
        );
        assert_eq!(
            row(2)[1..6],
            [
                t(" Beta & <co>"),
                Value::Number(200.0),
                Value::Number(5.0),
                t("1850-01-01"),
                Value::Empty,
            ]
        );
        let formulas: Vec<_> = sheet
            .cells
            .iter()
            .filter_map(|c| c.formula.as_ref())
            .map(|f| f.text.as_str())
            .collect();
        let weighted = "p[[#This Row],[revenue]]*p[[#This Row],[conf]]";
        assert_eq!(formulas, [weighted, "p[[#This Row],[big]]/10", weighted]);
    }

    /// Sheet 'p' with a calculated column 'vat' and a cell that use a name.
    fn setup_names() {
        setup();
        Spi::run(
            "SELECT pgsheet.set_name('vat_rate', '0.2');
             SELECT pgsheet.set_name('start', '2026-01-01');
             SELECT pgsheet.add_formula('p', 'vat', '={revenue}*$vat_rate');
             SELECT pgsheet.add_formula('p', 'late', '=$start>1')",
        )
        .unwrap();
    }

    fn import_error(file: &[u8]) -> String {
        crate::xlsx::reimport_impl("p", file, false).unwrap_err()
    }

    #[pg_test]
    fn test_names_in_a_file() {
        setup_names();
        Spi::run("SELECT pgsheet.set_name('unused', '5')").unwrap();
        let file = export();
        let book = xlsx_core::read(&file).unwrap();
        let names: Vec<&str> = book.names.iter().map(|n| n.name.as_str()).collect();
        assert_eq!(names, ["start", "vat_rate"]);
        let report = import(&edit(&file, |_| {}));
        assert_eq!(report["names_changed"], serde_json::json!([]));
        assert_eq!(report["formulas_changed"], serde_json::json!([]));
        assert_eq!(report["ignored"], serde_json::json!([]));

        // A changed value comes back, and so does a formula that uses it by
        // its cell
        let rate = |f: &mut TableFile, value: Value| {
            let found = f.names.iter_mut().find(|n| n.name == "vat_rate");
            found.unwrap().value = value;
        };
        let report = import(&edit(&file, |f| {
            rate(f, Value::Number(0.5));
            for row in 0..f.rows.len() {
                put_formula(
                    f,
                    row,
                    "vat",
                    "[[#This Row],[revenue]]*Values!$B$3+VAT_RATE",
                );
            }
        }));
        assert_eq!(report["names_changed"], serde_json::json!(["vat_rate"]));
        assert_eq!(
            text("SELECT formula_expr FROM pgsheet._columns WHERE col_name = 'vat'"),
            some("={revenue}*$vat_rate+$vat_rate")
        );
        assert_eq!(
            text("SELECT value FROM pgsheet._names WHERE name = 'vat_rate'"),
            some("0.5")
        );

        // Somebody else changed it after the export
        Spi::run("SELECT pgsheet.set_name('vat_rate', '0.6')").unwrap();
        assert!(import_error(&file).contains("was changed after this file"));
        import_as(&file, true);
        assert_eq!(
            text("SELECT value FROM pgsheet._names WHERE name = 'vat_rate'"),
            some("0.2")
        );
    }

    #[pg_test]
    fn test_wrong_names_in_a_file() {
        setup_names();
        let file = export();
        let with = |formula: &'static str| {
            import_error(&edit(&file, |f| {
                for row in 0..f.rows.len() {
                    put_formula(f, row, "vat", formula);
                }
            }))
        };
        assert!(with("discount*2").contains("pgsheet.set_name('discount'"));
        assert!(with("$Z$1*2").contains("make a name"));
        for (value, reason) in [
            (Value::Empty, "it is empty"),
            (Value::Text("lots".to_string()), "not a valid numeric"),
        ] {
            let error = import_error(&edit(&file, |f| f.names[1].value = value));
            assert!(error.contains(reason), "{error}");
        }
    }

    #[pg_test]
    fn test_untouched_file_changes_nothing() {
        setup();
        let state = "SELECT (SELECT jsonb_agg(to_jsonb(c)) FROM pgsheet._columns c)::text
                         || (SELECT jsonb_agg(to_jsonb(o)) FROM pgsheet._overlay_p o)::text
                         || (SELECT count(*) FROM pgsheet._cell_changes)
                         || (SELECT count(*) FROM pgsheet._definition_changes)";
        let before = text(state);
        let file = export();
        assert_eq!(
            import(&file),
            serde_json::json!({
                "formulas_changed": [], "columns_added": [], "cells_changed": 0,
                "rows_skipped": 0, "names_changed": [], "pivots_changed": [], "charts_changed": [], "charts_left_out": [], "ignored": [],
            })
        );
        assert_eq!(text(state), before);
    }

    /// openpyxl rounds times to the millisecond and computes day numbers again;
    /// LibreOffice saves TRUE as a formula; Excel keeps 15 digits.
    #[pg_test]
    fn test_editors_rewrite_values() {
        setup();
        run("UPDATE sales.deals SET at = '2026-03-01 12:34:56.789789+00', revenue = 1/3.0, won = true");
        run("SELECT pgsheet.add_column('p', 'ok', 'boolean')");
        run(&format!(
            "SELECT pgsheet.set_value('p', '{ACME}', 'ok', 'true')"
        ));
        run(&format!(
            "SELECT pgsheet.set_value('p', '{ACME}', 'seen', '2026-03-01 12:34:56.789789+00')"
        ));
        let file = edit(&export(), |f| {
            for (row, column) in [(0, "at"), (1, "at"), (0, "seen")] {
                let i = position(f, column);
                let Value::Number(n) = f.rows[row][i].value else {
                    panic!("no time in {column}");
                };
                f.rows[row][i].value = Value::Number(n + 2e-11);
            }
            for (row, column) in [(0, "won"), (1, "won"), (0, "ok")] {
                let i = position(f, column);
                assert_eq!(f.rows[row][i].value, Value::Bool(true));
                f.rows[row][i].formula = Some("TRUE()".to_string());
            }
            // Nothing left that a program could round in its own way
            assert_eq!(f.rows[0][2].value, Value::Number(0.333333333333333));
        });
        assert_eq!(import(&file)["cells_changed"], 0);
    }

    /// Calculations come back, and use the raw data as it is now.
    #[pg_test]
    fn test_changes_apply_to_the_live_data() {
        setup();
        let file = edit(&export(), |f| {
            f.rows.reverse(); // sorting is fine
            let n = f.columns.len();
            for row in &mut f.rows {
                row[n - 1] = formula("p[[#This Row],[revenue]]*p[[#This Row],[conf]]*2");
            }
            put(f, 1, "conf", Value::Number(0.25));
            put(f, 0, "note", Value::Text("call back".into()));
            put(f, 0, "seen", Value::Number(46000.5));
            put_formula(f, 0, "conf", "C2/1000");
            add_column(
                f,
                "tax",
                vec![formula("[@weighted]*0.21"), formula("p[@weighted]*0.21")],
            );
            add_column(f, "ok", vec![value(Value::Bool(true)), value(Value::Empty)]);
        });
        // Meanwhile in the source: a change, a new row
        run("UPDATE sales.deals SET revenue = 1000 WHERE name = 'Acme'");
        run("INSERT INTO sales.deals (id, name, revenue) VALUES (gen_random_uuid(), 'New', 7)");

        let report = import(&file);
        assert_eq!(report["formulas_changed"], serde_json::json!(["weighted"]));
        assert_eq!(report["columns_added"], serde_json::json!(["tax", "ok"]));
        assert_eq!(report["cells_changed"], 5);
        assert_eq!(cell(ACME, "weighted"), some("500"));
        assert_eq!(cell(ACME, "tax"), some("105"));
        assert_eq!(cell(BETA, "conf"), some("0.2"));
        assert_eq!(cell(BETA, "note"), some("call back"));
        assert_eq!(cell(BETA, "ok"), some("true"));
        assert_eq!(
            text("SELECT (seen = timestamptz '2025-12-09 12:00')::text FROM pgsheet._view_p WHERE note IS NOT NULL"),
            some("true")
        );
        assert_eq!(
            text("SELECT name || ':' || weighted FROM pgsheet._view_p WHERE name = 'New'"),
            some("New:0")
        );
        // The source kept its own values
        assert_eq!(cell(BETA, "revenue"), some("200"));

        // The same file can be edited further
        let again = edit(&file, |f| put(f, 1, "conf", Value::Number(0.75)));
        assert_eq!(import(&again)["cells_changed"], 1);
        assert_eq!(cell(ACME, "weighted"), some("1500"));
    }

    #[pg_test]
    fn test_rows_deleted_from_the_source_are_skipped() {
        setup();
        let file = edit(&export(), |f| {
            put(f, 0, "conf", Value::Number(9.0));
            put(f, 1, "conf", Value::Number(3.0));
        });
        run(&format!("DELETE FROM sales.deals WHERE id = '{ACME}'"));
        let report = import(&file);
        assert_eq!(
            (&report["rows_skipped"], &report["cells_changed"]),
            (&1.into(), &1.into())
        );
        assert_eq!(cell(BETA, "weighted"), some("600"));
    }

    /// Dates with a time zone do not shift when someone elsewhere imports.
    #[pg_test]
    fn test_time_zone_of_the_export_counts() {
        setup();
        run("SET LOCAL timezone = 'Asia/Tokyo'");
        run(&format!(
            "SELECT pgsheet.set_value('p', '{ACME}', 'seen', '2026-03-01 12:00+00')"
        ));
        let file = edit(&export(), |f| put(f, 1, "seen", Value::Number(46000.0)));
        run("SET LOCAL timezone = 'America/New_York'");
        assert_eq!(import(&file)["cells_changed"], 1);
        assert_eq!(text("SHOW timezone"), some("America/New_York"));
        run("SET LOCAL timezone = 'UTC'");
        assert_eq!(cell(ACME, "seen"), some("2026-03-01 12:00:00+00"));
        assert_eq!(cell(BETA, "seen"), some("2025-12-08 15:00:00+00"));
    }

    #[pg_test(
        error = "The raw data was changed in the file, which is not allowed: C2 ('revenue') is now 1; C3 ('revenue') is now a formula"
    )]
    fn test_changed_raw_data_fails() {
        setup();
        import(&edit(&export(), |f| {
            put(f, 0, "revenue", Value::Number(1.0));
            put_formula(f, 1, "revenue", "200");
        }));
    }

    #[pg_test(
        error = "The raw data was changed in the file, which is not allowed: row 3 was added; row 4 is a copy of another row; the row with id a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a12 was removed"
    )]
    fn test_changed_rows_fail() {
        setup();
        import(&edit(&export(), |f| {
            f.rows[1][0] = value(Value::Text("new".into()));
            let copy = f.rows[0].clone();
            f.rows.push(copy);
        }));
    }

    #[pg_test(
        error = "The raw data was changed in the file, which is not allowed: column 'revenue' is missing or renamed"
    )]
    fn test_renamed_source_column_fails() {
        setup();
        import(&edit(&export(), |f| {
            f.columns[2].name = "income".to_string()
        }));
    }

    #[pg_test(
        error = "Cell K3: column 'weighted' is calculated, but this cell has no formula. Use one formula for the whole column"
    )]
    fn test_calculated_column_needs_one_formula() {
        setup();
        import(&edit(&export(), |f| {
            put(f, 1, "weighted", Value::Number(5.0))
        }));
    }

    /// Totals over a column, as Excel writes them and back into a file.
    #[pg_test]
    fn test_column_totals_in_files() {
        setup();
        let report = import(&edit(&export(), |f| {
            let share = || formula("p[[#This Row],[revenue]]/SUM(p[revenue])");
            add_column(f, "share", vec![share(), share()]);
            let best = || formula("_xlfn.MAXIFS($C$2:$C$3,H:H,\">0\")");
            add_column(f, "best", vec![best(), best()]);
        }));
        assert_eq!(
            report["columns_added"],
            serde_json::json!(["share", "best"])
        );
        let shares = Spi::get_one::<f64>("SELECT sum(share) FROM pgsheet._view_p");
        assert_eq!(shares.unwrap(), Some(1.0));
        assert_eq!(cell(ACME, "best"), some("200"));
        let book = xlsx_core::read(&export()).unwrap();
        let formulas = &book.sheets[0].tables[0].formulas;
        assert_eq!(
            formulas[7..],
            [
                None,
                None,
                None,
                Some("_xlfn.MAXIFS(p[revenue],p[conf],\">0\")".to_string()),
                Some("p[[#This Row],[revenue]]/SUM(p[revenue])".to_string()),
                Some("p[[#This Row],[revenue]]*p[[#This Row],[conf]]".to_string()),
            ]
        );
    }

    #[pg_test(
        error = "Cell L2: the formula cannot be used: it uses table Prices, which is not part of this sheet. Formulas over other sheets can be made in pg_sheet itself"
    )]
    fn test_other_tables_in_a_file_are_refused() {
        setup();
        import(&edit(&export(), |f| {
            add_column(
                f,
                "x",
                vec![formula("SUM(Prices[x])"), formula("SUM(Prices[x])")],
            );
        }));
    }

    /// A column over another sheet goes out as values, and stays a formula.
    #[pg_test]
    fn test_formula_over_another_sheet() {
        setup();
        run("SELECT pgsheet.create_sheet('q', 'sales', 'deals')");
        run("SELECT pgsheet.add_formula('p', 'other', '=SUM({{q}{revenue}})')");
        let file = edit(&export(), |f| {
            let other = position(f, "other");
            assert_eq!(f.rows[0][other].value, Value::Number(300.5));
            assert!(f.rows[0][other].formula.is_none());
            put(f, 0, "conf", Value::Number(0.1));
        });
        assert_eq!(import(&file)["cells_changed"], 1);
        run("UPDATE sales.deals SET revenue = 1");
        assert_eq!(cell(ACME, "other"), some("2"));
    }

    #[pg_test(error = "Cell H2: 'lots' is not a valid numeric for column 'conf'")]
    fn test_wrong_type_names_the_cell() {
        setup();
        import(&edit(&export(), |f| {
            put(f, 0, "conf", Value::Text("lots".into()))
        }));
    }

    #[pg_test(
        error = "Column 'note' is missing from the file. To rename or drop it, use pgsheet.rename_column or pgsheet.drop_column and export again"
    )]
    fn test_missing_column_fails() {
        setup();
        import(&edit(&export(), |f| {
            f.columns[8].name = "remark".to_string()
        }));
    }

    #[pg_test(
        error = "Sheet 'p' was changed after this file was exported. Export it again, or pass overwrite => true to replace those changes"
    )]
    fn test_a_changed_sheet_is_not_overwritten() {
        setup();
        let file = export();
        run(&format!(
            "SELECT pgsheet.set_value('p', '{ACME}', 'conf', '0.9')"
        ));
        import(&file);
    }

    #[pg_test]
    fn test_overwrite() {
        setup();
        let file = export();
        run(&format!(
            "SELECT pgsheet.set_value('p', '{ACME}', 'conf', '0.9')"
        ));
        run("SELECT pgsheet.add_column('p', 'later', 'text')");
        assert_eq!(import_as(&file, true)["cells_changed"], 1);
        assert_eq!(cell(ACME, "conf"), some("0.5"));
        assert_eq!(cell(ACME, "later"), None); // still there
    }

    #[pg_test(error = "This export is not known here, or it has expired")]
    fn test_expired_export() {
        setup();
        let file = export();
        let expired = Spi::get_one::<i64>("SELECT pgsheet.expire_exports('p', '0 seconds')");
        assert_eq!(expired.unwrap(), Some(1));
        let rows = Spi::get_one::<i64>("SELECT count(*) FROM pgsheet._export_rows");
        assert_eq!(rows.unwrap(), Some(0));
        import(&file);
    }

    #[pg_test(error = "This file is an export of sheet 'q', not 'p'")]
    fn test_file_of_another_sheet() {
        setup();
        run("SELECT pgsheet.create_sheet('q', 'sales', 'deals')");
        let file = Spi::get_one::<Vec<u8>>("SELECT pgsheet.export_sheet('q')");
        import(&file.unwrap().unwrap());
    }

    /// The hashes in the database do not give source values away.
    #[pg_test]
    fn test_hashes_differ_per_export() {
        setup();
        export();
        export();
        let distinct = Spi::get_one::<i64>(
            "SELECT count(DISTINCT h) FROM pgsheet._export_rows, unnest(cell_hashes) h",
        );
        assert_eq!(distinct.unwrap(), Some(2 * 2 * 7));
    }

    #[pg_test]
    fn test_empty_sheet() {
        setup();
        run("DELETE FROM sales.deals");
        let file = edit(&export(), |f| {
            f.columns[10].formula = Some("p[[#This Row],[revenue]]*3".to_string());
        });
        assert_eq!(
            import(&file)["formulas_changed"],
            serde_json::json!(["weighted"])
        );
    }
}
