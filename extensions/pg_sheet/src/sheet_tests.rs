//! Sheet behaviour end to end, in Postgres.

#[pgrx::pg_schema]
mod tests {
    use pgrx::prelude::*;

    const ACME: &str = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";
    const BETA: &str = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a12";

    /// A sheet 'p' over two deals, with input columns conf and note.
    fn setup() {
        Spi::run(&format!(
            "CREATE SCHEMA sales;
             CREATE TYPE sales.stage AS ENUM ('open', 'closed');
             CREATE TABLE sales.deals (
                 id uuid PRIMARY KEY, name text, revenue numeric(12,2), qty int,
                 stage sales.stage DEFAULT 'open', due date, won boolean);
             INSERT INTO sales.deals VALUES
                 ('{ACME}', 'Acme', 100, 3, 'open', '2026-01-31', true),
                 ('{BETA}', 'Beta', 200, 0, 'closed', NULL, false);"
        ))
        .unwrap();
        run("SELECT pgsheet.create_sheet('p', 'sales', 'deals')");
        run("SELECT pgsheet.add_column('p', 'conf', 'numeric')");
        run("SELECT pgsheet.add_column('p', 'note', 'text')");
    }

    fn run(sql: &str) {
        Spi::run(sql).unwrap();
    }

    fn text(sql: &str) -> Option<String> {
        Spi::get_one(sql).unwrap()
    }

    fn set(id: &str, column: &str, value: &str) {
        run(&format!(
            "SELECT pgsheet.set_value('p', '{id}', '{column}', '{value}')"
        ));
    }

    fn cell(id: &str, column: &str) -> Option<String> {
        text(&format!(
            "SELECT \"{column}\"::text FROM pgsheet.\"_view_p\" WHERE id = '{id}'"
        ))
    }

    /// The Acme result of a formula column.
    fn formula(formula: &str) -> Option<String> {
        let quoted = formula.replace('\'', "''");
        run(&format!("SELECT pgsheet.add_formula('p', 'f', '{quoted}')"));
        cell(ACME, "f")
    }

    fn some(value: &str) -> Option<String> {
        Some(value.to_string())
    }

    #[pg_test]
    fn test_readme_quick_start_formula() {
        setup();
        set(ACME, "conf", "0.85");
        assert_eq!(formula("={revenue} * {conf}"), some("85"));
        // An empty cell counts as 0, as in Excel
        assert_eq!(cell(BETA, "f"), some("0"));
    }

    #[pg_test]
    fn test_formulas_use_other_formulas_whatever_their_names() {
        setup();
        run("SELECT pgsheet.add_formula('p', 'z_double', '={revenue} * 2')");
        run("SELECT pgsheet.add_formula('p', 'a_plus', '={z_double} + 1')");
        assert_eq!(cell(ACME, "a_plus"), some("201"));
        // Live: no recalculation step
        run("UPDATE sales.deals SET revenue = 500 WHERE name = 'Acme'");
        assert_eq!(cell(ACME, "a_plus"), some("1001"));
    }

    #[pg_test(error = "Circular reference between formula columns: a, b")]
    fn test_circular_formula_columns() {
        setup();
        run("SELECT pgsheet.add_formula('p', 'a', '={revenue}')");
        run("SELECT pgsheet.add_formula('p', 'b', '={a}')");
        run("SELECT pgsheet.add_formula('p', 'a', '={b}')");
    }

    #[pg_test]
    fn test_formula_results_match_excel() {
        setup();
        for (f, expected) in [
            ("=-2^2", "4"),
            ("=2^3^2", "64"),
            ("=MOD(-3, 2)", "1"),
            ("=ROUND(2.675, 2)", "2.68"),
            ("=ROUND(-2.5, 0)", "-3"),
            ("=0.1 + 0.2 = 0.3", "true"),
            ("=\"a\" = \"A\"", "true"),
            ("=10%", "0.1"),
            ("=7 / 2", "3.5"),
            ("={qty} / 2", "1.5"),
            ("=IFERROR(1 / 0, \"div\")", "div"),
            ("=IF({won}, \"yes\", \"no\")", "yes"),
            ("=IF({stage} = \"OPEN\", 1, 2)", "1"),
            ("={name} & \"-\" & {revenue}", "Acme-100"),
            ("=UPPER(LEFT({name}, 2))", "AC"),
            ("=TRIM(\"  a   b \")", "a b"),
            ("={due} + 1", "2026-02-01"),
            ("=YEAR({due}) + MONTH({due}) + DAY({due})", "2058"),
            ("=MAX({revenue}, {qty}, {conf})", "100"),
            ("=SUM({revenue}, {qty}, {conf})", "103"),
            ("=AVERAGE({revenue}, {conf})", "100"),
            ("=IF({conf} = \"\", \"empty\", {conf})", "empty"),
            ("=ISBLANK({conf})", "true"),
            ("=COALESCE({conf}, {revenue})", "100"),
            ("=IFS({qty} > 5, \"many\", {qty} > 1, \"some\")", "some"),
            ("=AND({qty} > 1, {won})", "true"),
            ("=OR({qty} > 5, NOT({won}))", "false"),
        ] {
            assert_eq!(formula(f), some(expected), "{f}");
        }
    }

    /// An Excel error is an empty result in that cell; SQL would abort the query.
    #[pg_test]
    fn test_errors_stay_in_their_cell() {
        setup();
        for f in [
            "=1 / 0",
            "={revenue} / {conf}",
            "=SQRT(-1)",
            "=1E200 * 1E200",
            "=IF(1 / 0 > 1, 1, 2)",
            "=OR({won}, 1 / 0 > 1)",
            "=MAX(1 / 0, {revenue})",
            "={due} + 1E9",
            "=IFS({qty} > 5, 1)",
        ] {
            assert_eq!(formula(f), None, "{f}");
        }
        // One bad row does not hurt the other
        assert_eq!(formula("={revenue} / {qty}").unwrap(), "33.333333333333336");
        assert_eq!(cell(BETA, "f"), None);
        // An error in a formula column is not an empty cell to the next one
        run("SELECT pgsheet.add_formula('p', 'g', '={f} + 1')");
        assert_eq!(cell(BETA, "g"), None);
    }

    #[pg_test]
    fn test_infinite_dates_do_not_break_the_view() {
        setup();
        run("UPDATE sales.deals SET due = 'infinity'");
        assert_eq!(formula("={due} + 1"), None);
    }

    #[pg_test]
    fn test_view_columns_are_typed() {
        setup();
        set(ACME, "conf", "0.85");
        run("SELECT pgsheet.add_formula('p', 'f', '={due} + 1')");
        let types = text(
            "SELECT string_agg(attname || ':' || format_type(atttypid, atttypmod), ' ' ORDER BY attname)
             FROM pg_attribute WHERE attrelid = 'pgsheet.\"_view_p\"'::regclass AND attnum > 0",
        );
        assert_eq!(
            types.unwrap(),
            "conf:numeric due:date f:date id:uuid name:text note:text \
             qty:integer revenue:numeric(12,2) stage:sales.stage won:boolean"
        );
        let data = text("SELECT pgsheet.get_data('p')::text").unwrap();
        assert!(data.contains("\"conf\": 0.85"), "{data}");
        assert_eq!(
            text("SELECT col_type FROM pgsheet.list_columns('p') WHERE col_name = 'f'"),
            some("date")
        );
    }

    #[pg_test(error = "'banana' is not a valid numeric for column 'conf'")]
    fn test_values_are_checked() {
        setup();
        set(ACME, "conf", "banana");
    }

    #[pg_test]
    fn test_emptying_a_numeric_cell_clears_it() {
        setup();
        set(ACME, "conf", "1");
        set(ACME, "conf", "");
        assert_eq!(cell(ACME, "conf"), None);
        set(ACME, "note", "");
        assert_eq!(cell(ACME, "note"), some(""));
    }

    /// Older versions stored any text; one such cell must not break the view.
    #[pg_test]
    fn test_invalid_stored_value_reads_as_empty() {
        setup();
        run(&format!(
            "INSERT INTO pgsheet._overlay_p (entity_id, col_name, value)
             VALUES ('{ACME}', 'conf', 'banana')"
        ));
        assert_eq!(cell(ACME, "conf"), None);
    }

    #[pg_test(error = "Column 'revenue' comes from the source table and is read-only in sheet 'p'")]
    fn test_source_values_are_read_only() {
        setup();
        set(ACME, "revenue", "999");
    }

    #[pg_test(error = "Column 'revenue' comes from the source table and is read-only in sheet 'p'")]
    fn test_source_formulas_are_read_only() {
        setup();
        run(&format!(
            "SELECT pgsheet.set_formula('p', '{ACME}', 'revenue', '=1')"
        ));
    }

    #[pg_test(error = "Column 'f' is a formula column; change its formula with add_formula")]
    fn test_formula_cells_are_read_only() {
        setup();
        run("SELECT pgsheet.add_formula('p', 'f', '=1')");
        set(ACME, "f", "2");
    }

    #[pg_test(error = "Column 'nope' not found in sheet 'p'")]
    fn test_unknown_column() {
        setup();
        set(ACME, "nope", "2");
    }

    /// Sheets from before 0.4.0 keep their overrides, and formulas see them.
    #[pg_test]
    fn test_old_sheets_keep_overrides() {
        setup();
        run("UPDATE pgsheet._sheets SET source_readonly = false");
        run("SELECT pgsheet.rebuild_sheet('p')");
        set(ACME, "revenue", "999");
        assert_eq!(cell(ACME, "revenue"), some("999.00"));
        assert_eq!(formula("={revenue} * 2"), some("1998"));
        assert_eq!(cell(BETA, "f"), some("400"));
    }

    /// A rebuild takes the source table's columns as they are now: one dropped
    /// from the table leaves the sheet, one added joins it, and the cells
    /// typed into the sheet stay.
    #[pg_test]
    fn test_rebuild_follows_the_source_columns() {
        setup();
        set(ACME, "conf", "0.5");
        run("SET LOCAL pg_sheet.allow_source_ddl = on");
        run("ALTER TABLE sales.deals DROP COLUMN qty CASCADE");
        run("ALTER TABLE sales.deals ADD COLUMN region text DEFAULT 'eu'");
        run("SELECT pgsheet.rebuild_sheet('p')");
        let sources = text(
            "SELECT string_agg(col_name, ',' ORDER BY col_name) \
               FROM pgsheet.list_columns('p') WHERE is_source",
        );
        assert_eq!(sources, some("due,id,name,region,revenue,stage,won"));
        assert_eq!(cell(ACME, "region"), some("eu"));
        assert_eq!(cell(ACME, "conf"), some("0.5"));
    }

    /// A source column renamed under the same name an input column already
    /// has keeps the input column: its cells are what someone typed.
    #[pg_test]
    fn test_rebuild_keeps_a_colliding_input_column() {
        setup();
        set(ACME, "note", "keep me");
        run("SET LOCAL pg_sheet.allow_source_ddl = on");
        run("ALTER TABLE sales.deals RENAME COLUMN name TO note");
        run("SELECT pgsheet.rebuild_sheet('p')");
        assert_eq!(
            text("SELECT is_source::text FROM pgsheet.list_columns('p') WHERE col_name = 'note'"),
            some("false")
        );
        assert_eq!(cell(ACME, "note"), some("keep me"));
    }

    #[pg_test]
    fn test_cell_formulas() {
        setup();
        set(ACME, "conf", "0.5");
        run("SELECT pgsheet.add_formula('p', 'f', '={revenue} * {conf}')");
        run(&format!(
            "SELECT pgsheet.set_formula('p', '{ACME}', 'note', '=\"w \" & {{f}}')"
        ));
        assert_eq!(cell(ACME, "note"), some("w 50"));
        run(&format!(
            "SELECT pgsheet.set_formula('p', '{ACME}', 'conf', '=1 / 3')"
        ));
        assert_eq!(cell(ACME, "conf"), some("0.333333333333333"));
        // Kept for a client-side engine, with the reason
        let reason = text(&format!(
            "SELECT pgsheet.set_formula('p', '{BETA}', 'conf', '=SUM(A1:A2)')->>'reason'"
        ));
        assert!(reason.unwrap().contains("cells by position"));
        assert_eq!(cell(BETA, "conf"), None);
    }

    #[pg_test(error = "Circular reference: the formula depends on column 'conf' itself")]
    fn test_circular_cell_formula() {
        setup();
        run("SELECT pgsheet.add_formula('p', 'f', '={conf} * 2')");
        run(&format!(
            "SELECT pgsheet.set_formula('p', '{ACME}', 'conf', '={{f}}')"
        ));
    }

    #[pg_test]
    fn test_renaming_a_column_updates_formulas() {
        setup();
        set(ACME, "conf", "0.5");
        run("SELECT pgsheet.add_formula('p', 'f', '={revenue} * conf')");
        run("SELECT pgsheet.rename_column('p', 'conf', 'win chance')");
        assert_eq!(cell(ACME, "f"), some("50"));
        assert_eq!(
            text("SELECT formula_expr FROM pgsheet.list_columns('p') WHERE col_name = 'f'"),
            some("={revenue} * {win chance}")
        );
    }

    #[pg_test(error = "Column 'conf' is used by formula column(s) f; change or drop those first")]
    fn test_dropping_a_used_column() {
        setup();
        run("SELECT pgsheet.add_formula('p', 'f', '={conf} * 2')");
        run("SELECT pgsheet.drop_column('p', 'conf')");
    }

    /// `{revenue}` is the cell of the row, `{{revenue}}` the whole column.
    #[pg_test]
    fn test_column_totals() {
        setup();
        assert_eq!(formula("=SUM({revenue})"), some("100"));
        assert_eq!(formula("=SUM({{revenue}})"), some("300"));
    }

    /// Names are data. Eidos runs these functions as their owner, with names
    /// its users type.
    #[pg_test]
    fn test_names_cannot_inject_sql() {
        setup();
        run("CREATE TABLE sales.secret AS SELECT 's3cret'::text AS v");
        let evil = r#"x", (SELECT v FROM sales.secret) AS "y"#;
        run(&format!(
            "SELECT pgsheet.add_column('p', '{evil}', 'numeric')"
        ));
        run(&format!(
            "SELECT pgsheet.set_value('p', '{ACME}', '{evil}', '7')"
        ));
        assert_eq!(formula(&format!("={{{evil}}} * 2")), some("14"));
        let data = text("SELECT pgsheet.get_data('p')::text").unwrap();
        assert!(!data.contains("s3cret"), "{data}");

        // Sheet names too
        run(&format!(
            "SELECT pgsheet.create_sheet('{evil}', 'sales', 'deals')"
        ));
        run(&format!("SELECT pgsheet.drop_sheet('{evil}')"));
    }

    #[pg_test(error = "Formula column 'f': Column 'x\", (SELECT 1) AS \"y' not found in sheet 'p'")]
    fn test_unknown_names_in_formulas_are_refused() {
        setup();
        run(r#"SELECT pgsheet.add_formula('p', 'f', '={x", (SELECT 1) AS "y}')"#);
    }

    #[pg_test(error = "Invalid column type: numeric(1)) , (select 1")]
    fn test_types_cannot_inject_sql() {
        setup();
        run("SELECT pgsheet.add_column('p', 'x', 'numeric(1)) , (select 1')");
    }

    /// The reader's row-level security applies, not the sheet creator's.
    #[pg_test]
    fn test_source_row_level_security_applies() {
        setup();
        run("CREATE ROLE reader;
             GRANT USAGE ON SCHEMA sales TO reader;
             GRANT SELECT ON sales.deals TO reader;
             GRANT SELECT ON pgsheet.\"_view_p\" TO reader;
             ALTER TABLE sales.deals ENABLE ROW LEVEL SECURITY;
             CREATE POLICY own ON sales.deals FOR SELECT USING (name = 'Beta');");
        run("GRANT SELECT ON pgsheet._overlay_p TO reader");
        run("SET LOCAL ROLE reader");
        let names = text("SELECT string_agg(name, ',') FROM pgsheet.\"_view_p\"");
        run("RESET ROLE");
        assert_eq!(names, some("Beta"));
    }

    #[pg_test]
    fn test_filter_applies_to_the_source() {
        setup();
        run("SELECT pgsheet.create_sheet('open', 'sales', 'deals', 'stage::text = ANY(ARRAY[''open''])')");
        let count = Spi::get_one::<i64>("SELECT count(*) FROM pgsheet._view_open");
        assert_eq!(count.unwrap(), Some(1));
    }

    #[pg_test(error = "Source table sales.nokey needs a uuid column named id")]
    fn test_source_needs_a_uuid_id() {
        setup();
        run("CREATE TABLE sales.nokey (id int)");
        run("SELECT pgsheet.create_sheet('n', 'sales', 'nokey')");
    }

    fn snapshot() -> String {
        text("SELECT pgsheet.snapshot('p')").unwrap()
    }

    fn set_formula(id: &str, column: &str, formula: &str) {
        run(&format!(
            "SELECT pgsheet.set_formula('p', '{id}', '{column}', '{formula}')"
        ));
    }

    /// Wipe the sheet's cells, then restore the snapshot.
    fn restore(snapshot: &str) {
        run("DELETE FROM pgsheet._overlay_p");
        run(&format!("SELECT pgsheet.restore('p', '{snapshot}')"));
    }

    /// Restored formulas are calculated again, from the source data as it is
    /// now.
    #[pg_test]
    fn test_restore_calculates_formula_cells() {
        setup();
        set_formula(ACME, "conf", "={revenue} * 2");
        set(BETA, "conf", "7");
        let snap = snapshot();
        run("UPDATE sales.deals SET revenue = 150 WHERE name = 'Acme'");
        restore(&snap);
        assert_eq!(cell(ACME, "conf"), some("300"));
        assert_eq!(cell(BETA, "conf"), some("7"));
        assert_eq!(
            text("SELECT refs::text FROM pgsheet._overlay_p WHERE formula IS NOT NULL"),
            some("{revenue}")
        );
    }

    /// Cells are calculated after the cells they use, also through a formula
    /// column, and separately per row.
    #[pg_test]
    fn test_restore_calculates_in_dependency_order() {
        setup();
        run("SELECT pgsheet.add_column('p', 'a', 'numeric')");
        run("SELECT pgsheet.add_column('p', 'b', 'numeric')");
        run("SELECT pgsheet.add_formula('p', 'twice', '={b} * 2')");
        set_formula(ACME, "b", "={qty} + 1");
        set_formula(ACME, "a", "={twice} + 1");
        set_formula(BETA, "a", "={revenue} + 1");
        set_formula(BETA, "b", "={a} + 1");
        let snap = snapshot();
        restore(&snap);
        assert_eq!(cell(ACME, "a"), some("9"));
        assert_eq!(cell(BETA, "b"), some("202"));
    }

    /// Formulas that cannot be calculated stay, without a result.
    #[pg_test]
    fn test_restore_survives_formulas_without_a_result() {
        setup();
        run("SELECT pgsheet.add_column('p', 'a', 'integer')");
        run("SELECT pgsheet.add_column('p', 'gone', 'numeric')");
        set_formula(ACME, "a", "={qty} * 1000000000000");
        set_formula(BETA, "a", "={qty} * 1000000000000");
        run("SELECT pgsheet.add_column('p', 'doc', 'jsonb')");
        set_formula(ACME, "doc", "={name}"); // not JSON
        set_formula(BETA, "doc", "={qty}");
        set_formula(ACME, "conf", "={gone} + 1");
        set_formula(ACME, "note", "=SUM(A1:A3)");
        set(BETA, "conf", "1");
        set_formula(BETA, "note", "={conf} + 1");
        set_formula(BETA, "conf", "={note} + 1"); // a cycle between two cells
        let snap = snapshot();
        run("SELECT pgsheet.drop_column('p', 'gone')");
        restore(&snap);
        assert_eq!(cell(ACME, "a"), None);
        assert_eq!(cell(BETA, "a"), some("0"));
        assert_eq!(cell(ACME, "doc"), None);
        assert_eq!(cell(BETA, "doc"), some("0"));
        for (id, column) in [(ACME, "conf"), (ACME, "note"), (BETA, "conf")] {
            assert_eq!(cell(id, column), None);
        }
        let formulas = Spi::get_one::<i64>("SELECT count(formula) FROM pgsheet._overlay_p");
        assert_eq!(formulas.unwrap(), Some(8));
    }
}
