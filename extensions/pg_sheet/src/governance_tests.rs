//! Owners, the audit record, the source guard and notices.

#[pgrx::pg_schema]
mod tests {
    use pgrx::prelude::*;

    fn run(sql: &str) {
        Spi::run(sql).unwrap();
    }

    fn get(sql: &str) -> String {
        Spi::get_one::<String>(sql).unwrap().unwrap_or_default()
    }

    fn count(sql: &str) -> i64 {
        Spi::get_one::<i64>(sql).unwrap().unwrap_or(0)
    }

    /// Makes a helper function once: a later role may not replace it.
    fn once(name: &str, sql: &str) {
        let missing = Spi::get_one::<bool>(&format!(
            "SELECT to_regprocedure('pg_temp.{name}(text)') IS NULL"
        ))
        .unwrap();
        if missing == Some(true) {
            run(sql);
        }
    }

    /// Runs a statement that must fail, and returns why.
    fn fails(sql: &str) -> String {
        once(
            "error_of",
            "CREATE FUNCTION pg_temp.error_of(q text) RETURNS text LANGUAGE plpgsql
             AS $$ BEGIN EXECUTE q; RETURN NULL; EXCEPTION WHEN OTHERS THEN RETURN SQLERRM; END $$",
        );
        let sql = sql.replace('\'', "''");
        let error = get(&format!("SELECT pg_temp.error_of('{sql}')"));
        assert!(!error.is_empty(), "no error from {sql}");
        error
    }

    /// The error and the hint of a statement that must fail.
    fn fails_with_hint(sql: &str) -> String {
        once(
            "error_and_hint",
            "CREATE FUNCTION pg_temp.error_and_hint(q text) RETURNS text
             LANGUAGE plpgsql AS $$
             DECLARE message text; hint text;
             BEGIN EXECUTE q; RETURN NULL;
             EXCEPTION WHEN OTHERS THEN
                 GET STACKED DIAGNOSTICS message = MESSAGE_TEXT, hint = PG_EXCEPTION_HINT;
                 RETURN message || ' / ' || hint;
             END $$",
        );
        let sql = sql.replace('\'', "''");
        let error = get(&format!("SELECT pg_temp.error_and_hint('{sql}')"));
        assert!(!error.is_empty(), "no error from {sql}");
        error
    }

    fn id_of(name: &str) -> String {
        get(&format!(
            "SELECT id::text FROM sales.deals WHERE name = '{name}'"
        ))
    }

    /// A sheet over sales.deals owned by the group role finance, of which alice
    /// is a member. bob may read and write cells, but is not in finance.
    fn setup() {
        run("CREATE SCHEMA sales;
             CREATE TABLE sales.deals (id uuid PRIMARY KEY DEFAULT uuidv7(), name text,
                 revenue numeric);
             INSERT INTO sales.deals (name, revenue) VALUES ('Acme', 100), ('Beta', 50);
             CREATE ROLE finance NOLOGIN;
             CREATE ROLE alice LOGIN IN ROLE finance;
             CREATE ROLE bob LOGIN;
             GRANT USAGE ON SCHEMA sales TO finance, bob;
             GRANT SELECT ON sales.deals TO finance, bob;
             GRANT CREATE ON SCHEMA pgsheet TO finance;
             SELECT pgsheet.create_sheet('pipeline', 'sales', 'deals');
             SELECT pgsheet.add_column('pipeline', 'note', 'text');
             SELECT pgsheet.add_column('pipeline', 'forecast', 'numeric');
             SELECT pgsheet.set_sheet_owner('pipeline', 'finance');
             GRANT SELECT, INSERT, UPDATE, DELETE ON pgsheet._overlay_pipeline TO bob;
             GRANT SELECT, INSERT, UPDATE, DELETE ON pgsheet._lock_pipeline TO bob;
             GRANT SELECT ON pgsheet._view_pipeline TO bob;");
    }

    fn as_role(role: &str) {
        run(&format!("SET LOCAL ROLE {role}"));
    }

    fn reset() {
        run("RESET ROLE");
    }

    #[pg_test]
    fn test_a_sheet_has_an_owner() {
        run(
            "CREATE SCHEMA s; CREATE TABLE s.t (id uuid PRIMARY KEY, x int);
             SELECT pgsheet.create_sheet('t', 's', 't')",
        );
        assert_eq!(
            get("SELECT owner::text FROM pgsheet._sheets WHERE name = 't'"),
            get("SELECT current_user::text")
        );
        setup();
        assert_eq!(
            get("SELECT string_agg(sheet || ' ' || owner || ' ' || array_to_string(columns, ','), ';')
                 FROM pgsheet.sheets_using('sales', 'deals')"),
            "pipeline finance id,name,revenue"
        );
        // Giving it away moves its tables too
        assert_eq!(
            get("SELECT pg_get_userbyid(relowner)::text FROM pg_class
                 WHERE oid = 'pgsheet._overlay_pipeline'::regclass"),
            "finance"
        );
    }

    #[pg_test]
    fn test_only_owners_change_what_a_sheet_is() {
        setup();
        as_role("bob");
        // bob may change cells…
        run(&format!(
            "SELECT pgsheet.set_value('pipeline', '{}', 'note', 'call back')",
            id_of("Acme")
        ));
        // …but not the sheet
        let error = fails("SELECT pgsheet.add_formula('pipeline', 'double', '={revenue}*2')");
        assert!(
            error.contains("owner") && error.contains("finance"),
            "{error}"
        );
        assert!(fails("SELECT pgsheet.drop_column('pipeline', 'note')").contains("finance"));
        assert!(fails("SELECT pgsheet.drop_sheet('pipeline')").contains("finance"));
        assert!(fails("SELECT pgsheet.require_reason('pipeline', true)").contains("finance"));
        assert!(fails(
            "SELECT pgsheet.set_pivot('p', 'pipeline', '{\"rows\": [{\"column\": \"name\"}]}')"
        )
        .contains("finance"));
        assert!(fails("SELECT pgsheet.set_sheet_owner('pipeline', 'bob')").contains("finance"));
        // Nor behind the functions' back
        run("UPDATE pgsheet._sheets SET source_filter = 'false'");
        run("UPDATE pgsheet._columns SET formula_expr = '=1'");
        run("DELETE FROM pgsheet._columns");
        assert!(fails(
            "INSERT INTO pgsheet._columns (sheet_name, col_name, is_formula, formula_expr)
             VALUES ('pipeline', 'x', true, '=1')"
        )
        .contains("row-level security"));
        reset();
        assert_eq!(
            count("SELECT count(*) FROM pgsheet._sheets WHERE source_filter IS NULL"),
            1
        );
        assert_eq!(
            count("SELECT count(*) FROM pgsheet._columns WHERE sheet_name = 'pipeline'"),
            5
        );
        // alice is in finance
        as_role("alice");
        run("SELECT pgsheet.add_formula('pipeline', 'double', '={revenue}*2')");
        run("SELECT pgsheet.set_pivot('p', 'pipeline', '{\"rows\": [{\"column\": \"name\"}]}')");
        assert!(fails("SELECT pgsheet.set_sheet_owner('pipeline', 'bob')").contains("bob"));
        reset();
    }

    #[pg_test]
    fn test_named_values_belong_to_their_maker() {
        setup();
        as_role("bob");
        run("SELECT pgsheet.set_name('Discount', '0.1')");
        reset();
        as_role("alice");
        assert!(fails("SELECT pgsheet.set_name('Discount', '0.5')").contains("bob"));
        assert!(fails("SELECT pgsheet.drop_name('Discount')").contains("bob"));
        run("UPDATE pgsheet._names SET value = '0.9'");
        reset();
        assert_eq!(
            get("SELECT value FROM pgsheet._names WHERE name = 'discount'"),
            "0.1"
        );
    }

    #[pg_test]
    fn test_cell_changes_are_recorded() {
        setup();
        let acme = id_of("Acme");
        let beta = id_of("Beta");
        as_role("bob");
        run(&format!(
            "SELECT pgsheet.set_value('pipeline', '{acme}', 'forecast', '80',
                                      reason => 'Customer confirmed a cut')"
        ));
        run(&format!(
            "SELECT pgsheet.set_formula('pipeline', '{beta}', 'forecast', '=revenue*0.5')"
        ));
        run("SET LOCAL pg_sheet.reason = 'Quarter close'");
        run(&format!(
            "SELECT pgsheet.clear_cell('pipeline', '{beta}', 'forecast')"
        ));
        run("RESET pg_sheet.reason");
        run(&format!(
            "SELECT pgsheet.set_values('pipeline', '[
                 {{\"entity_id\": \"{acme}\", \"col_name\": \"note\", \"value\": \"late\",
                   \"reason\": \"Phone call\"}}]')"
        ));
        // Straight into the overlay table: recorded too
        run(&format!(
            "INSERT INTO pgsheet._overlay_pipeline (entity_id, col_name, value)
             VALUES ('{beta}', 'note', 'direct')"
        ));
        reset();
        let history = get(
            "SELECT string_agg(concat_ws(' ', col_name, old_value, new_value, old_formula,
                                         new_formula, reason, db_user), '; ' ORDER BY id)
             FROM pgsheet._cell_changes WHERE sheet_name = 'pipeline'",
        );
        assert_eq!(
            history,
            "forecast 80 Customer confirmed a cut bob; \
             forecast =revenue*0.5 bob; \
             forecast =revenue*0.5 Quarter close bob; \
             note late Phone call bob; \
             note direct bob"
        );
        // The functions read it
        assert_eq!(
            get(&format!(
                "SELECT reason FROM pgsheet.cell_history('pipeline', '{acme}', 'forecast')"
            )),
            "Customer confirmed a cut"
        );
        assert_eq!(
            count("SELECT count(*) FROM pgsheet.sheet_changes('pipeline') WHERE db_user = 'bob'"),
            5
        );
        // Recalculating a formula is not a change
        run("UPDATE pgsheet._overlay_pipeline SET evaluated = 'x'");
        assert_eq!(count("SELECT count(*) FROM pgsheet._cell_changes"), 5);
        // A new sheet has no audit table of its own
        assert_eq!(
            count("SELECT count(*) FROM pg_class WHERE relname = '_audit_pipeline'"),
            0
        );
    }

    #[pg_test]
    fn test_nobody_rewrites_the_record() {
        setup();
        as_role("alice");
        run(&format!(
            "SELECT pgsheet.set_value('pipeline', '{}', 'note', 'x')",
            id_of("Acme")
        ));
        for sql in [
            "UPDATE pgsheet._cell_changes SET new_value = 'y'",
            "DELETE FROM pgsheet._cell_changes",
            "INSERT INTO pgsheet._cell_changes (sheet_name, entity_id, col_name)
             VALUES ('pipeline', gen_random_uuid(), 'note')",
            "TRUNCATE pgsheet._cell_changes",
            "DELETE FROM pgsheet._definition_changes",
            "UPDATE pgsheet._notices SET message = 'x'",
        ] {
            assert!(fails(sql).contains("permission denied"), "{sql}");
        }
        reset();
    }

    #[pg_test]
    fn test_definition_changes_are_recorded() {
        setup();
        as_role("alice");
        run("SELECT pgsheet.add_formula('pipeline', 'double', '={revenue}*2', reason => 'Plan')");
        run(
            "SELECT pgsheet.add_formula('pipeline', 'double', '={revenue}*3',
                                        reason => 'Freight included')",
        );
        run("SELECT pgsheet.set_name('VAT', '0.21', reason => 'Law')");
        run("SELECT pgsheet.set_chart('c', 'pipeline', '{\"kind\": \"bar\", \"series\": [\"revenue\"]}')");
        run("SELECT pgsheet.drop_chart('c')");
        reset();
        let changes = get(
            "SELECT string_agg(concat_ws(' ', object, object_name, action, reason), '; ' ORDER BY id)
             FROM pgsheet._definition_changes
             WHERE db_user = 'alice'",
        );
        assert_eq!(
            changes,
            "column double insert Plan; column double update Freight included; \
             name vat insert Law; chart c insert; chart c delete"
        );
        assert_eq!(
            get(
                "SELECT concat_ws(' -> ', old->>'formula_expr', new->>'formula_expr')
                 FROM pgsheet._definition_changes WHERE action = 'update' AND object = 'column'"
            ),
            "={revenue}*2 -> ={revenue}*3"
        );
        assert_eq!(
            count(
                "SELECT count(*) FROM pgsheet.definition_changes('pipeline')
                   WHERE object = 'column' AND reason = 'Freight included'"
            ),
            1
        );
        // Kept after the sheet is gone
        run("SELECT pgsheet.drop_sheet('pipeline')");
        assert!(
            count("SELECT count(*) FROM pgsheet._definition_changes WHERE sheet_name = 'pipeline'")
                > 5
        );
    }

    #[pg_test]
    fn test_reasons_can_be_required() {
        setup();
        run("SELECT pgsheet.require_reason('pipeline', true)");
        let acme = id_of("Acme");
        as_role("bob");
        let error = fails(&format!(
            "SELECT pgsheet.set_value('pipeline', '{acme}', 'note', 'x')"
        ));
        assert!(error.contains("needs a reason"), "{error}");
        assert!(fails(&format!(
            "INSERT INTO pgsheet._overlay_pipeline (entity_id, col_name, value)
             VALUES ('{acme}', 'forecast', '1')"
        ))
        .contains("needs a reason"));
        run(&format!(
            "SELECT pgsheet.set_value('pipeline', '{acme}', 'note', 'x', reason => 'Asked by Ann')"
        ));
        reset();
        as_role("alice");
        assert!(
            fails("SELECT pgsheet.add_formula('pipeline', 'double', '={revenue}*2')")
                .contains("needs a reason")
        );
        run("SELECT pgsheet.add_formula('pipeline', 'double', '={revenue}*2', reason => 'Plan')");
        reset();
    }

    #[pg_test]
    fn test_the_guard_refuses_ddl_that_breaks_a_sheet() {
        setup();
        for sql in [
            "ALTER TABLE sales.deals RENAME COLUMN revenue TO amount",
            "ALTER TABLE sales.deals RENAME TO orders",
            "ALTER SCHEMA sales RENAME TO trade",
            "CREATE SCHEMA other; ALTER TABLE sales.deals SET SCHEMA other",
            "ALTER TABLE sales.deals DROP COLUMN revenue CASCADE",
            "DROP TABLE sales.deals CASCADE",
            "DROP SCHEMA sales CASCADE",
            // The record of changes cannot be switched off either
            "ALTER TABLE pgsheet._overlay_pipeline DISABLE TRIGGER record_change",
            "ALTER TABLE pgsheet._overlay_pipeline DISABLE TRIGGER ALL",
            "DROP TRIGGER record_change ON pgsheet._overlay_pipeline",
        ] {
            let error = fails_with_hint(sql);
            assert!(
                error.contains("sheet \"pipeline\"") && error.contains("owner finance"),
                "{sql}: {error}"
            );
            assert!(
                error.contains("pg_sheet.allow_source_ddl"),
                "{sql}: {error}"
            );
        }
        assert!(
            fails_with_hint("ALTER TABLE sales.deals RENAME COLUMN revenue TO amount")
                .contains("Column \"revenue\" of sales.deals")
        );
        // What does not break it goes
        run("ALTER TABLE sales.deals ADD COLUMN region text");
        run("ALTER TABLE sales.deals RENAME COLUMN region TO area");
        run("ALTER TABLE sales.deals DROP COLUMN area");
        run("CREATE INDEX ON sales.deals (name)");
        // pg_sheet's own changes go
        as_role("alice");
        run("SELECT pgsheet.rebuild_sheet('pipeline')");
        run("SELECT pgsheet.drop_sheet('pipeline')");
        reset();
        run("DROP TABLE sales.deals");
        assert_eq!(count("SELECT count(*) FROM pgsheet._notices"), 0);
    }

    #[pg_test]
    fn test_ddl_that_goes_through_tells_the_owners() {
        setup();
        run("SET LOCAL pg_sheet.allow_source_ddl = on");
        run("ALTER TABLE sales.deals RENAME COLUMN revenue TO amount");
        run("RESET pg_sheet.allow_source_ddl");
        // A sheet that is broken already does not stop what breaks nothing more
        run("ALTER TABLE sales.deals ADD COLUMN region text");
        as_role("bob");
        assert_eq!(count("SELECT count(*) FROM pgsheet.notices()"), 0);
        reset();
        as_role("alice");
        assert_eq!(
            get("SELECT kind || ': ' || message FROM pgsheet.notices()"),
            "source_changed: Column \"revenue\" of sales.deals, used by sheet \"pipeline\", \
             cannot be found any more"
        );
        run("SELECT pgsheet.mark_seen()");
        assert_eq!(count("SELECT count(*) FROM pgsheet.notices()"), 0);
        assert_eq!(
            count("SELECT count(*) FROM pgsheet.notices(include_seen => true)"),
            1
        );
        reset();
        run("SET LOCAL pg_sheet.allow_source_ddl = on");
        run("DROP TABLE sales.deals CASCADE");
        assert_eq!(
            get(
                "SELECT string_agg(kind, ',' ORDER BY id) FROM pgsheet._notices
                 WHERE owner = 'finance'::regrole"
            ),
            "source_changed,source_dropped"
        );
        assert_eq!(get("SELECT pgsheet.guard_installed()::text"), "true");
    }

    #[pg_test]
    fn test_others_changing_a_name_tell_the_owners() {
        setup();
        as_role("bob");
        run("SELECT pgsheet.set_name('Rate', '0.5')");
        reset();
        as_role("alice");
        run("SELECT pgsheet.add_formula('pipeline', 'net', '={revenue}*$rate')");
        reset();
        as_role("bob");
        run("SELECT pgsheet.set_name('Rate', '0.6', reason => 'New contract')");
        reset();
        // A superuser changing the sheet tells the owners too
        run("SELECT pgsheet.add_column('pipeline', 'extra', 'text')");
        as_role("alice");
        assert_eq!(
            get("SELECT string_agg(kind || ': ' || message, '; ' ORDER BY id) FROM pgsheet.notices()"),
            format!(
                "name_changed: Named value \"rate\", used by sheet \"pipeline\", was changed by bob \
                 (New contract); \
                 changed_by_other: Column \"extra\" of sheet \"pipeline\" was added by {}",
                get("SELECT session_user::text")
            )
        );
        reset();
    }

    #[pg_test]
    fn test_readers_may_export() {
        setup();
        as_role("bob");
        let file = Spi::get_one::<Vec<u8>>("SELECT pgsheet.export_sheet('pipeline')")
            .unwrap()
            .unwrap();
        assert!(file.len() > 100);
        assert!(
            fails("SELECT pgsheet.expire_exports('pipeline', '0 seconds')").contains("finance")
        );
        reset();
        assert_eq!(get("SELECT exported_by::text FROM pgsheet._exports"), "bob");
    }
}
