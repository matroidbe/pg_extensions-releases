//! Pivots, in Postgres.

#[pgrx::pg_schema]
mod tests {
    use pgrx::prelude::*;
    use serde_json::{json, Value as Json};

    fn setup() {
        run("CREATE SCHEMA shop;
             CREATE TABLE shop.deals (id uuid PRIMARY KEY DEFAULT uuidv7(), stage text, owner text,
                 net numeric, due date, won boolean);
             INSERT INTO shop.deals (stage, owner, net, due, won) VALUES
                 ('Won', 'Ann', 100, '2026-01-31', true),
                 ('Won', 'Bo', 20.5, '2026-02-15', true),
                 ('Won', 'Bo', 30, '2026-05-01', true),
                 ('Lost', 'Ann', 400, '2025-12-31', false),
                 ('', 'Ann', 7, NULL, NULL),
                 (NULL, 'Bo', NULL, '2026-05-09', NULL)");
        run("SELECT pgsheet.create_sheet('deals', 'shop', 'deals')");
        run("SELECT pgsheet.add_formula('deals', 'double', '={net}*2')");
    }

    fn run(sql: &str) {
        Spi::run(sql).unwrap();
    }

    fn set(definition: Json) -> Result<Json, String> {
        crate::pivots::set("p", "deals", definition)?;
        crate::pivots::read("p")
    }

    fn view(select: &str) -> String {
        Spi::get_one::<String>(&format!(
            "SELECT string_agg(t::text, ' ' ORDER BY t::text) FROM (SELECT {select} FROM pgsheet._pivot_p) t"
        ))
        .unwrap()
        .unwrap_or_default()
    }

    #[pg_test]
    fn test_totals() {
        setup();
        let shown = set(json!({
            "rows": [{ "column": "stage" }, { "column": "owner" }],
            "columns": [{ "column": "due", "by": "year" }],
            "values": [
                { "column": "net", "show": "sum" },
                { "column": "double", "show": "average", "name": "Avg double" },
            ],
        }))
        .unwrap();
        assert_eq!(shown["values"], json!(["Sum of net", "Avg double"]));
        assert_eq!(shown["columns"], json!([["2025"], ["2026"], [null], []]));
        // An empty text and no text are both an empty cell
        assert_eq!(
            shown["rows"],
            json!([
                ["Lost"],
                ["Lost", "Ann"],
                ["Won"],
                ["Won", "Ann"],
                ["Won", "Bo"],
                [null],
                [null, "Ann"],
                [null, "Bo"],
                [],
            ])
        );
        let none = json!([null, null]);
        // An empty net gives a double of 0, which counts. The average is that of the rows: not of 200 and 50.5
        let won = (41.0 + 60.0 + 200.0) / 3.0;
        assert_eq!(
            shown["cells"][2],
            json!([none, [150.5, won], none, [150.5, won]])
        );
        assert_eq!(shown["cells"][8][3], json!([557.5, 1115.0 / 6.0]));
        assert_eq!(
            view("*"),
            "(,Ann,,7,14) (,Bo,2026,,0) (Lost,Ann,2025,400,800) (Won,Ann,2026,100,200) \
             (Won,Bo,2026,50.5,50.5)"
        );
        // Live
        run(
            "INSERT INTO shop.deals (stage, owner, net, due) VALUES ('New', 'Cy', 1, '2027-01-01')",
        );
        let shown = crate::pivots::read("p").unwrap();
        assert_eq!(
            shown["columns"],
            json!([["2025"], ["2026"], ["2027"], [null], []])
        );
    }

    #[pg_test]
    fn test_dates_filters_and_order() {
        setup();
        let labels = |by: &str| {
            let shown = set(json!({ "rows": [{ "column": "due", "by": by }], "values": [] }));
            shown.unwrap()["rows"].to_string()
        };
        assert_eq!(
            labels("quarter"),
            r#"[["2025 Q4"],["2026 Q1"],["2026 Q2"],[null],[]]"#
        );
        assert!(labels("month").starts_with(r#"[["2025-12"],["2026-01"],["2026-02"]"#));
        assert!(labels("day").starts_with(r#"[["2025-12-31"],["2026-01-31"]"#));

        let shown = set(json!({
            "rows": [{ "column": "stage" }],
            "values": [{ "column": "net", "show": "sum" }, { "column": "stage", "show": "count" },
                       { "column": "due", "show": "max" }],
            "filters": [{ "column": "stage", "values": ["Won", null] },
                        { "column": "due", "by": "year", "values": ["2026", null] }],
            "sort": "largest",
        }))
        .unwrap();
        assert_eq!(shown["rows"], json!([["Won"], [null], []]));
        assert_eq!(
            shown["cells"],
            json!([
                [[150.5, 3.0, "2026-05-01"]],
                [[7.0, 0.0, "2026-05-09"]],
                [[157.5, 3.0, "2026-05-09"]]
            ])
        );
        let shown = set(json!({ "rows": [{ "column": "won" }], "values": [],
            "filters": [{ "column": "won", "values": ["TRUE"] }] }));
        assert_eq!(shown.unwrap()["rows"], json!([["TRUE"], []]));
        // Nothing left is an empty table with a total
        let shown = set(json!({ "rows": [{ "column": "stage" }],
            "values": [{ "column": "net", "show": "sum" }],
            "filters": [{ "column": "stage", "values": [] }] }));
        assert_eq!(shown.unwrap()["cells"], json!([[[null]]]));
        assert_eq!(set(json!({})).unwrap()["rows"], json!([[]]));
    }

    #[pg_test]
    fn test_rows_behind_a_number() {
        setup();
        set(json!({
            "rows": [{ "column": "stage" }, { "column": "owner" }],
            "columns": [{ "column": "due", "by": "quarter" }],
            "values": [{ "column": "net", "show": "sum" }],
            "filters": [{ "column": "owner", "values": ["Bo"] }],
        }))
        .unwrap();
        let behind = |rows: Json, columns: Json, max: i32| {
            crate::pivots::rows_behind("p", rows, columns, max).unwrap()
        };
        let found = behind(json!(["Won"]), json!(["2026 Q1"]), 100);
        assert_eq!(found["total"], 1);
        assert_eq!(found["rows"][0]["double"], 41.0);
        assert_eq!(behind(json!([null, "Bo"]), json!([]), 100)["total"], 1);
        let all = behind(json!([]), json!([]), 2);
        assert_eq!(
            (&all["total"], all["rows"].as_array().unwrap().len()),
            (&json!(3), 2)
        );
        assert_eq!(
            behind(json!(["x'); DROP TABLE shop.deals; --"]), json!([]), 5)["total"],
            0
        );
        assert!(crate::pivots::rows_behind("p", json!(["a", "b", "c"]), json!([]), 5).is_err());
    }

    #[pg_test]
    fn test_pivots_follow_the_sheet() {
        setup();
        run("SELECT pgsheet.add_column('deals', 'note', 'text')");
        set(json!({
            "rows": [{ "column": "note" }],
            "values": [{ "column": "double", "show": "sum" }],
            "filters": [{ "column": "note", "values": [null] }],
        }))
        .unwrap();
        run("SELECT pgsheet.rename_column('deals', 'note', 'my \"note\"')");
        run("SELECT pgsheet.rename_column('deals', 'double', 'twice')");
        assert_eq!(view("\"my \"\"note\"\"\", \"Sum of twice\""), "(,1115)");
        run("SELECT pgsheet.add_formula('deals', 'twice', '={net}*20')");
        assert_eq!(view("\"Sum of twice\""), "(11150)");
        let error = crate::columns::drop_column_impl("deals", "twice").unwrap_err();
        assert!(error.contains("used by pivot 'p'"), "{error}");
        // A column that no longer holds numbers does not block the sheet
        run("SELECT pgsheet.add_formula('deals', 'twice', '=\"x\"&{net}')");
        assert!(crate::pivots::read("p")
            .unwrap_err()
            .contains("needs numbers"));
        run("SELECT pgsheet.drop_sheet('deals')");
        assert_eq!(
            Spi::get_one::<i64>("SELECT count(*) FROM pgsheet.list_pivots()"),
            Ok(Some(0))
        );
        assert_eq!(
            Spi::get_one::<bool>("SELECT to_regclass('pgsheet._pivot_p') IS NULL"),
            Ok(Some(true))
        );
    }

    #[pg_test]
    fn test_labels_for_a_filter() {
        setup();
        let labels = |column: &str, by: Option<&str>, limit: i32| {
            crate::pivots::labels("deals", column, by, limit).unwrap()
        };
        assert_eq!(
            labels("stage", None, 9),
            json!([["Lost", 1], ["Won", 3], [null, 2]])
        );
        assert_eq!(labels("won", None, 1), json!([["FALSE", 1]]));
        assert_eq!(
            labels("due", Some("year"), 9),
            json!([["2025", 1], ["2026", 4], [null, 1]])
        );
        assert!(crate::pivots::labels("deals", "due", Some("week"), 9).is_err());
    }

    #[pg_test]
    fn test_wrong_pivots() {
        setup();
        for (definition, reason) in [
            (
                json!({ "rows": [{ "column": "gone" }] }),
                "'gone' not found",
            ),
            (
                json!({ "rows": [{ "column": "net", "by": "year" }] }),
                "part of a date",
            ),
            (
                json!({ "values": [{ "column": "stage", "show": "sum" }] }),
                "use count",
            ),
            (
                json!({ "filters": [{ "column": "gone", "values": [] }], "rows": [{ "column": "net" }] }),
                "'gone' not found",
            ),
            (json!({ "rowz": [] }), "not valid"),
            (
                json!({ "rows": vec![json!({ "column": "net" }); 13] }),
                "at most 12",
            ),
        ] {
            let error = set(definition).unwrap_err();
            assert!(error.contains(reason), "{reason}: {error}");
        }
        for name in ["", " x", &"x".repeat(51)] {
            assert!(crate::pivots::set(name, "deals", json!({})).is_err());
        }
        assert!(crate::pivots::set("p", "other", json!({})).is_err());
        assert!(crate::pivots::drop("p").is_err());
    }

    #[pg_test(error = "permission denied for table deals")]
    fn test_a_pivot_shows_only_what_its_reader_may_see() {
        setup();
        set(json!({ "values": [{ "column": "net", "show": "sum" }] })).unwrap();
        run(
            "CREATE ROLE reader; GRANT USAGE ON SCHEMA pgsheet, shop TO reader;
             GRANT SELECT ON pgsheet._pivot_p, pgsheet._view_deals TO reader;
             SET LOCAL ROLE reader",
        );
        run("SELECT * FROM pgsheet._pivot_p");
    }
}
