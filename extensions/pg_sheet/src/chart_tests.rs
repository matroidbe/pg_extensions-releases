//! Charts, in Postgres and in Excel files.

#[pgrx::pg_schema]
mod tests {
    use pgrx::prelude::*;
    use serde_json::{json, Value as Json};
    use xlsx_core::chart::Kind;

    use crate::charts;

    fn run(sql: &str) {
        Spi::run(sql).unwrap();
    }

    fn setup() {
        run("CREATE SCHEMA shop;
             CREATE TABLE shop.deals (id uuid PRIMARY KEY DEFAULT uuidv7(), stage text, owner text,
                 net numeric, due date);
             INSERT INTO shop.deals (stage, owner, net, due) VALUES
                 ('Won', 'Ann', 100, '2026-01-31'), ('Won', 'Bo', 20.5, '2026-05-01'),
                 ('Lost', 'Ann', 400, '2025-12-31'), (NULL, 'Bo', NULL, NULL);
             SELECT pgsheet.create_sheet('deals', 'shop', 'deals');
             SELECT pgsheet.add_formula('deals', 'double', '={net}*2');");
        crate::pivots::set(
            "By stage",
            "deals",
            json!({
                "rows": [{ "column": "stage" }],
                "columns": [{ "column": "owner" }],
                "values": [{ "column": "net", "show": "sum" }],
            }),
        )
        .unwrap();
    }

    fn set(name: &str, definition: Json) -> Result<(), String> {
        charts::set(name, "deals", definition)
    }

    fn read(name: &str) -> Json {
        charts::read(name).unwrap()
    }

    #[pg_test]
    fn test_a_chart_of_a_sheet() {
        setup();
        set(
            "Net",
            json!({"kind": "column", "categories": "owner", "series": ["net", "double"],
                   "title": "Net per deal"}),
        )
        .unwrap();
        let chart = read("Net");
        assert_eq!(chart["kind"], "column");
        assert_eq!(chart["title"], "Net per deal");
        assert_eq!(
            chart["categories"],
            json!([["Ann"], ["Bo"], ["Ann"], ["Bo"]])
        );
        assert_eq!(
            chart["series"][0],
            json!({"name": "net", "values": [100, 20.5, 400, null]})
        );
        assert_eq!(chart["series"][1]["values"], json!([200, 41, 800, 0]));
        // Without categories the points are numbered
        set("Plain", json!({"kind": "line", "series": ["net"]})).unwrap();
        assert_eq!(read("Plain")["categories"], json!([[1], [2], [3], [4]]));
        // A scatter can have dates on its x axis
        set(
            "Dots",
            json!({"kind": "scatter", "categories": "due", "series": ["net"]}),
        )
        .unwrap();
        assert_eq!(read("Dots")["categories"][0], json!(["2026-01-31"]));
        let listed = Spi::get_one::<i64>("SELECT count(*) FROM pgsheet.list_charts()");
        assert_eq!(listed.unwrap(), Some(3));
    }

    #[pg_test]
    fn test_a_chart_of_a_pivot() {
        setup();
        set(
            "Stages",
            json!({"kind": "bar", "pivot": "By stage", "stacked": true}),
        )
        .unwrap();
        let chart = read("Stages");
        // Rows and columns without their totals
        assert_eq!(chart["categories"], json!([["Lost"], ["Won"], ["(blank)"]]));
        assert_eq!(
            chart["series"],
            json!([{"name": "Ann", "values": [400.0, 100.0, null]},
                   {"name": "Bo", "values": [null, 20.5, null]}])
        );
        // With two values, the value names go with the labels
        crate::pivots::set(
            "By stage",
            "deals",
            json!({"rows": [{ "column": "stage" }],
                   "values": [{ "column": "net", "show": "sum" }, { "column": "net", "show": "count" }]}),
        )
        .unwrap();
        let names: Vec<Json> = read("Stages")["series"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| s["name"].clone())
            .collect();
        assert_eq!(names, [json!("Sum of net"), json!("Count of net")]);
    }

    #[pg_test]
    fn test_charts_are_checked() {
        setup();
        let fails = |definition: Json| set("Bad", definition).unwrap_err();
        assert!(fails(json!({"kind": "bar", "series": ["stage"]})).contains("not numbers"));
        assert!(fails(json!({"kind": "bar", "series": ["nope"]})).contains("nope"));
        assert!(
            fails(json!({"kind": "scatter", "categories": "owner", "series": ["net"]}))
                .contains("x axis")
        );
        assert!(fails(json!({"kind": "pie", "pivot": "Nope"})).contains("no pivot"));
        assert!(
            fails(json!({"kind": "pie", "pivot": "By stage", "series": ["net"]}))
                .contains("from the pivot")
        );
        assert!(
            charts::set(" Bad", "deals", json!({"kind": "bar", "series": ["net"]}))
                .unwrap_err()
                .contains("Invalid chart name")
        );
        assert!(charts::read("Bad").unwrap_err().contains("no chart named"));
    }

    #[pg_test]
    fn test_charts_follow_the_sheet() {
        setup();
        set(
            "Net",
            json!({"kind": "area", "categories": "owner", "series": ["net", "double"]}),
        )
        .unwrap();
        set("Stages", json!({"kind": "pie", "pivot": "By stage"})).unwrap();
        crate::columns::rename_column_impl("deals", "double", "twice").unwrap();
        let (_, definition) = charts::of_sheet("deals")
            .unwrap()
            .into_iter()
            .find(|c| c.0 == "Net")
            .unwrap();
        assert_eq!(definition.series, ["net", "twice"]);
        assert_eq!(read("Net")["series"][1]["name"], "twice");
        let error = crate::columns::drop_column_impl("deals", "twice").unwrap_err();
        assert!(error.contains("chart 'Net'"), "{error}");
        // The pivot is shown, so it stays
        let error = crate::pivots::drop("By stage").unwrap_err();
        assert!(error.contains("chart 'Stages'"), "{error}");
        run(
            "CREATE TABLE shop.other (id uuid PRIMARY KEY DEFAULT uuidv7(), owner text);
             SELECT pgsheet.create_sheet('other', 'shop', 'other')",
        );
        let error = crate::pivots::set(
            "By stage",
            "other",
            json!({"rows": [{ "column": "owner" }]}),
        )
        .unwrap_err();
        assert!(error.contains("stays with"), "{error}");
        charts::drop("Stages").unwrap();
        crate::pivots::drop("By stage").unwrap();
        // Dropping the sheet drops its charts
        run("SELECT pgsheet.drop_sheet('deals')");
        assert!(charts::all().unwrap().is_empty());
    }

    #[pg_test]
    fn test_too_many_points() {
        setup();
        run("INSERT INTO shop.deals (net) SELECT g FROM generate_series(1, 10000) g");
        set("Net", json!({"kind": "line", "series": ["net"]})).unwrap();
        let error = charts::read("Net").unwrap_err();
        assert!(error.contains("chart a pivot"), "{error}");
    }

    fn export() -> Vec<u8> {
        crate::xlsx::export_impl("deals").unwrap()
    }

    fn change(file: &[u8], part: &str, edit: impl Fn(String) -> String) -> Vec<u8> {
        xlsx_core::change_part(file, part, edit).unwrap()
    }

    #[pg_test]
    fn test_charts_go_into_the_file_and_back() {
        setup();
        set(
            "Net",
            json!({"kind": "column", "categories": "stage", "series": ["net", "double"],
                   "stacked": true, "x_title": "Stage"}),
        )
        .unwrap();
        set(
            "Stages",
            json!({"kind": "pie", "pivot": "By stage", "title": "Share"}),
        )
        .unwrap();
        let file = export();
        let book = xlsx_core::read(&file).unwrap();
        let sheet = book.sheets.iter().find(|s| s.name == "Charts").unwrap();
        let kinds: Vec<(&str, Result<Kind, String>)> = sheet
            .charts
            .iter()
            .map(|c| (c.name.as_str(), c.kind.clone()))
            .collect();
        assert_eq!(
            kinds,
            [("Net", Ok(Kind::Column)), ("Stages", Ok(Kind::Pie))]
        );
        assert_eq!(
            sheet.charts[1].pivot,
            Some(("By stage".to_string(), "By stage".to_string()))
        );
        // Unchanged, it changes nothing
        let report = crate::xlsx::reimport_impl("deals", &file, false).unwrap();
        assert_eq!(report["charts_changed"], json!([]));
        assert_eq!(report["charts_left_out"], json!([]));
        assert_eq!(report["ignored"], json!([]));

        // Changed in Excel: a line instead of columns, and another title
        let file = change(&file, "xl/charts/chart1.xml", |xml| {
            xml.replace(r#"<c:barDir val="col"/>"#, r#"<c:barDir val="bar"/>"#)
                .replace(">Stage<", ">Phase<")
        });
        let report = crate::xlsx::reimport_impl("deals", &file, false).unwrap();
        assert_eq!(report["charts_changed"], json!(["Net"]));
        let (_, definition) = charts::of_sheet("deals")
            .unwrap()
            .into_iter()
            .find(|c| c.0 == "Net")
            .unwrap();
        assert_eq!(definition.kind, charts::ChartKind::Bar);
        assert_eq!(definition.x_title.as_deref(), Some("Phase"));
        assert!(definition.stacked);
        assert_eq!(definition.series, ["net", "double"]);
    }

    #[pg_test]
    fn test_a_chart_made_in_excel() {
        setup();
        set("Net", json!({"kind": "line", "series": ["net"]})).unwrap();
        let file = export();
        // Excel's own name, over part of a column: left out, and said so
        let file = change(&file, "xl/drawings/drawing1.xml", |xml| {
            xml.replace(r#"name="Net""#, r#"name="Chart 4""#)
        });
        let short = change(&file, "xl/charts/chart1.xml", |xml| {
            xml.replace("$D$2:$D$5", "$D$2:$D$3")
        });
        let report = crate::xlsx::reimport_impl("deals", &short, false).unwrap();
        assert_eq!(report["charts_changed"], json!([]));
        assert!(report["charts_left_out"][0]["notes"][0]
            .as_str()
            .unwrap()
            .contains("whole column"));
        // Over whole columns it becomes a chart of its own
        let report = crate::xlsx::reimport_impl("deals", &file, false).unwrap();
        assert_eq!(report["charts_changed"], json!(["Charts chart"]));
        assert_eq!(charts::of_sheet("deals").unwrap().len(), 2);
    }

    #[pg_test]
    fn test_charts_of_an_imported_file() {
        setup();
        set(
            "Net",
            json!({"kind": "column", "categories": "stage", "series": ["net"]}),
        )
        .unwrap();
        set("Stages", json!({"kind": "bar", "pivot": "By stage"})).unwrap();
        // As if someone else made it: not an export of ours
        let file = change(&export(), "docProps/custom.xml", |xml| {
            xml.replace("pgsheet_export", "made_elsewhere")
        });
        let report = crate::import::import_impl(&file, "public", Some("copy")).unwrap();
        let made: Vec<Json> = report["charts"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| json!([c["name"], c["sheet"]]))
            .collect();
        assert_eq!(
            made,
            [json!(["Net 2", "copy"]), json!(["Stages 2", "copy"])]
        );
        let copy = charts::of_sheet("copy").unwrap();
        let pivot = copy.iter().find(|c| c.0 == "Stages 2").unwrap();
        assert_eq!(pivot.1.pivot.as_deref(), Some("By stage 2"));
        let net = copy.iter().find(|c| c.0 == "Net 2").unwrap();
        assert_eq!(net.1.series, ["net"]);
        assert_eq!(
            read("Net 2")["series"][0]["values"]
                .as_array()
                .unwrap()
                .len(),
            4
        );
    }
}
