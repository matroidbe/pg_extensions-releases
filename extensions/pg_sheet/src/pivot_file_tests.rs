//! Pivots in Excel files, in Postgres.

#[pgrx::pg_schema]
mod tests {
    use pgrx::prelude::*;
    use serde_json::json;
    use xlsx_core::pivot::{AxisField, CacheField, DataField, Group, ReadPivot, Source};
    use xlsx_core::{Value, Workbook};

    use crate::pivots::{self, Definition};

    fn setup() {
        Spi::run(
            "CREATE SCHEMA shop;
             CREATE TABLE shop.deals (id uuid PRIMARY KEY DEFAULT uuidv7(), stage text, owner text,
                 net numeric, due date);
             INSERT INTO shop.deals (stage, owner, net, due) VALUES
                 ('Won', 'Ann', 100, '2026-01-31'), ('Won', 'Bo', 20.5, '2026-05-01'),
                 ('Lost', 'Ann', 400, '2025-12-31'), (NULL, 'Bo', 7, NULL);
             SELECT pgsheet.create_sheet('deals', 'shop', 'deals')",
        )
        .unwrap();
        pivots::set(
            "By stage",
            "deals",
            json!({
                "rows": [{ "column": "stage" }],
                "columns": [{ "column": "due", "by": "quarter" }],
                "values": [{ "column": "net", "show": "sum" }, { "column": "due", "show": "max" }],
                "filters": [{ "column": "owner", "values": ["Ann", "Bo"] },
                            { "column": "stage", "values": ["Won", null] }],
                "sort": "largest",
            }),
        )
        .unwrap();
    }

    fn export() -> Vec<u8> {
        crate::xlsx::export_impl("deals").unwrap()
    }

    fn definition(name: &str) -> Definition {
        let all = pivots::of_sheet("deals").unwrap();
        all.into_iter().find(|(n, _)| n == name).unwrap().1
    }

    fn change(file: &[u8], part: &str, edit: impl Fn(String) -> String) -> Vec<u8> {
        xlsx_core::change_part(file, part, edit).unwrap()
    }

    #[pg_test]
    fn test_a_pivot_goes_into_the_file() {
        setup();
        let file = export();
        let book = xlsx_core::read(&file).unwrap();
        assert_eq!(book.sheets[1].name, "By stage");
        let pivot = &book.sheets[1].pivots[0];
        // The quarter is a hidden column of the table
        let table = &book.sheets[0];
        let header = |c: usize| {
            table
                .cells
                .iter()
                .find(|x| (x.row, x.column) == (0, c))
                .map(|x| x.value.clone())
        };
        let last = table.tables[0].last.1;
        assert_eq!(header(last), Some(Value::Text("due (quarter)".into())));
        let quarters: Vec<Value> = (1..=4)
            .map(|r| {
                table
                    .cells
                    .iter()
                    .find(|x| (x.row, x.column) == (r, last))
                    .unwrap()
                    .value
                    .clone()
            })
            .collect();
        assert!(quarters.contains(&Value::Text("2026 Q2".into())));
        assert!(table.tables[0].formulas[last - table.tables[0].first.1]
            .as_ref()
            .unwrap()
            .contains("ROUNDUP(MONTH("));
        // What Excel shows before it rebuilds the pivot
        let at = |row: usize, column: usize| {
            book.sheets[1]
                .cells
                .iter()
                .find(|c| (c.row, c.column) == (row, column))
                .map(|c| c.value.clone())
        };
        assert_eq!(at(0, 0), Some(Value::Text("owner".into())));
        assert_eq!(at(0, 1), Some(Value::Text("(All)".into())));
        assert_eq!(
            at(pivot.first.0, 1),
            Some(Value::Text("Column Labels".into()))
        );
        // And it reads back as the same pivot
        let column_of = |name: &str| match name {
            "due (quarter)" => Some(("due".to_string(), Some(pivots::By::Quarter))),
            other => Some((other.to_string(), None)),
        };
        let (read, notes) = crate::pivot_files::from_file(pivot, "deals", &column_of).unwrap();
        assert_eq!(notes, Vec::<String>::new());
        let mut ours = definition("By stage");
        crate::pivot_files::without_gone(&mut ours, "deals").unwrap();
        assert!(
            crate::pivot_files::same_definition(&read, &ours),
            "{read:?}"
        );
        // Unchanged, it changes nothing
        let report = crate::xlsx::reimport_impl("deals", &file, false).unwrap();
        assert_eq!(report["pivots_changed"], json!([]));
        assert_eq!(report["ignored"], json!([]));
    }

    #[pg_test]
    fn test_a_pivot_changed_in_excel() {
        setup();
        let file = export();
        let file = change(&file, "xl/pivotTables/pivotTable1.xml", |xml| {
            xml.replace(
                r#"name="Sum of net" fld="3""#,
                r#"name="Average of net" fld="3" subtotal="average""#,
            )
        });
        let report = crate::xlsx::reimport_impl("deals", &file, false).unwrap();
        assert_eq!(report["pivots_changed"], json!(["By stage"]));
        assert_eq!(
            json!(definition("By stage").values[0]),
            json!({ "column": "net", "show": "average" })
        );

        // Changed here after the export
        let file = export();
        pivots::set("By stage", "deals", json!({})).unwrap();
        let error = crate::xlsx::reimport_impl("deals", &file, false).unwrap_err();
        assert!(error.contains("was changed after this file"), "{error}");
    }

    #[pg_test]
    fn test_pivots_from_an_outside_file() {
        Spi::run("CREATE SCHEMA shop").unwrap();
        let text = |t: &str| Value::Text(t.to_string());
        let mut cells = Vec::new();
        for (r, line) in [
            ["Stage", "Due", "Net"],
            ["Won", "@46053", "100"],
            ["Lost", "@46143", "50"],
            ["Won", "@46000", "25"],
        ]
        .iter()
        .enumerate()
        {
            for (c, v) in line.iter().enumerate() {
                let (value, is_date) = match v.strip_prefix('@') {
                    Some(n) => (Value::Number(n.parse().unwrap()), true),
                    None => (v.parse().map_or(text(v), Value::Number), false),
                };
                cells.push(xlsx_core::ReadCell {
                    row: r,
                    column: c,
                    value,
                    formula: None,
                    is_date,
                });
            }
        }
        let field = |name: &str, items: Vec<Value>| CacheField {
            name: name.to_string(),
            items,
            from_data: true,
            ..CacheField::default()
        };
        let pivot = ReadPivot {
            name: "PivotTable1".to_string(),
            first: (2, 5),
            last: (8, 7),
            filter_lines: 1,
            source: Source {
                sheet: Some("Data".into()),
                range: Some(((0, 0), (3, 2))),
                name: None,
            },
            fields: vec![
                field("Stage", vec![text("Won"), text("Lost")]),
                CacheField {
                    group: Some(Group {
                        base: 1,
                        by: "months".into(),
                        items: vec![],
                    }),
                    ..field("Due", vec![])
                },
                field("Net", vec![]),
                CacheField {
                    from_data: false,
                    group: Some(Group {
                        base: 1,
                        by: "years".into(),
                        items: vec!["<x".into(), "2025".into(), "2026".into()],
                    }),
                    ..field("Years", vec![])
                },
                CacheField {
                    formula: true,
                    from_data: false,
                    ..field("Twice", vec![])
                },
            ],
            axes: vec![
                AxisField {
                    axis: Some("axisRow".into()),
                    items: vec![(0, false), (1, true)],
                    descending: true,
                    by_value: true,
                },
                AxisField {
                    axis: Some("axisCol".into()),
                    ..AxisField::default()
                },
                AxisField::default(),
                AxisField {
                    axis: Some("axisPage".into()),
                    items: vec![(1, false), (2, false)],
                    ..AxisField::default()
                },
                AxisField::default(),
            ],
            rows: vec![0],
            columns: vec![1],
            filters: vec![(3, Some(2))],
            values: vec![
                DataField {
                    name: "Count of Net".into(),
                    field: 2,
                    function: "countNums".into(),
                    show_as: None,
                },
                DataField {
                    name: "Share".into(),
                    field: 2,
                    function: "sum".into(),
                    show_as: Some("percentOfTotal".into()),
                },
                DataField {
                    name: "Spread".into(),
                    field: 2,
                    function: "stdDev".into(),
                    show_as: None,
                },
                DataField {
                    name: "Sum of Twice".into(),
                    field: 4,
                    function: "sum".into(),
                    show_as: None,
                },
            ],
            has_other_filters: false,
        };
        // The pivot's own cells, which must not become a table
        for (r, c) in [(0, 5), (0, 6), (2, 5), (2, 6), (3, 5), (3, 6), (3, 7)] {
            cells.push(xlsx_core::ReadCell {
                row: r,
                column: c,
                value: text("Row Labels"),
                formula: None,
                is_date: false,
            });
        }
        let book = Workbook {
            sheets: vec![xlsx_core::Sheet {
                name: "Data".into(),
                cells,
                pivots: vec![pivot],
                ..Default::default()
            }],
            ..Workbook::default()
        };
        let report = crate::import::import_book(&book, "shop", None).unwrap();
        assert_eq!(report["tables"].as_array().unwrap().len(), 1);
        assert_eq!(report["ignored"], json!([]));
        let made = &report["pivots"][0];
        assert_eq!(made["name"], "Data");
        let notes = made["notes"].to_string();
        for note in [
            "calculated field 'Twice' is left out",
            "'Due (month)' is now per year",
            "'Count of Net' counts all filled cells",
            "'Share' is shown as plain values, not as percentOfTotal",
            "'Spread' (stdDev) is left out",
        ] {
            assert!(notes.contains(note), "{note}: {notes}");
        }
        assert_eq!(
            json!(definition_of("Data")),
            json!({
                "rows": [{ "column": "Stage" }],
                "columns": [{ "column": "Due", "by": "month" }],
                "values": [{ "column": "Net", "show": "count" },
                           { "column": "Net", "show": "sum", "name": "Share" }],
                "filters": [{ "column": "Due", "by": "year", "values": ["2026"] },
                            { "column": "Stage", "values": ["Won"] }],
                "sort": "largest",
            })
        );
        let table = pivots::read("Data").unwrap();
        assert_eq!(table["rows"], json!([["Won"], []]));
    }

    fn definition_of(name: &str) -> Definition {
        let all = pivots::all().unwrap();
        let found = all.into_iter().find(|(n, _, _)| n == name).unwrap();
        serde_json::from_value(found.2 .0).unwrap()
    }
}
