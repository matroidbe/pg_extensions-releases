//! Predictions of pg_augur models in sheets. pg_augur lives in another
//! repository: these tests stand in for it with its schema and functions.

#[pgrx::pg_schema]
mod tests {
    use pgrx::prelude::*;

    fn run(sql: &str) {
        Spi::run(sql).unwrap();
    }

    fn get(sql: &str) -> String {
        Spi::get_one::<String>(sql).unwrap().unwrap_or_default()
    }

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

    /// pg_augur's tables and functions, as far as pg_sheet uses them.
    fn stand_in_for_pg_augur() {
        run("CREATE SCHEMA pgaugur;
             CREATE TABLE pgaugur.projects (id bigserial PRIMARY KEY, name text UNIQUE NOT NULL,
                 task text NOT NULL, target_column text NOT NULL, feature_columns text[]);
             CREATE TABLE pgaugur.models (id bigserial PRIMARY KEY, project_id bigint,
                 label_classes text[], deployed boolean DEFAULT false);
             INSERT INTO pgaugur.projects (name, task, target_column, feature_columns) VALUES
                 ('value', 'regression', 'value', ARRAY['likely']),
                 ('deal_win', 'classification', 'won', ARRAY['win', 'likely']),
                 ('churn', 'classification', 'churned', ARRAY['tenure']);
             INSERT INTO pgaugur.models (project_id, label_classes, deployed)
                 SELECT id, CASE task WHEN 'classification' THEN ARRAY['lost', 'won'] END, true
                 FROM pgaugur.projects;
             -- As pg_augur answers: JSON text, a class as its place in label_classes
             CREATE FUNCTION pgaugur.predict_row(p text, r jsonb) RETURNS text LANGUAGE sql AS $$
                 SELECT json_build_object('prediction',
                     CASE p WHEN 'value' THEN (r->>'likely')::float8 * 2
                            ELSE CASE WHEN (r->>'win')::float8 > 0.5 THEN 1.0 ELSE 0.0 END END,
                     'project', p)::text $$;
             CREATE FUNCTION pgaugur.predict_proba_row(p text, r jsonb) RETURNS float8[] LANGUAGE sql AS $$
                 SELECT ARRAY[1 - (r->>'win')::float8, (r->>'win')::float8] $$;");
    }

    fn setup() {
        run("CREATE SCHEMA shop;
             CREATE TABLE shop.deals (id uuid PRIMARY KEY DEFAULT uuidv7(), name text,
                                      likely numeric, high numeric, win numeric);
             INSERT INTO shop.deals (name, likely, high, win) VALUES
                 ('a', 100, 150, 0.25), ('b', 20, 30, 0.9)");
        run("SELECT pgsheet.create_sheet('deals', 'shop', 'deals')");
    }

    fn column(expr: &str) -> String {
        get(&format!(
            "SELECT string_agg(COALESCE(({expr})::text, '-'), '|' ORDER BY name)
             FROM pgsheet.\"_view_deals\""
        ))
    }

    #[pg_test]
    fn test_predictions() {
        stand_in_for_pg_augur();
        setup();
        run("SELECT pgsheet.add_formula('deals', 'value', '=PREDICT(\"value\")')");
        assert_eq!(column("value"), "200|40");
        run("SELECT pgsheet.add_formula('deals', 'value_high', '=PREDICT(\"value\", \"likely\", {high})')");
        assert_eq!(column("value_high"), "300|60");
        run("SELECT pgsheet.add_formula('deals', 'outcome', '=PREDICT(\"deal_win\")')");
        assert_eq!(column("outcome"), "lost|won");
        run(
            "SELECT pgsheet.add_formula('deals', 'p_won', '=PREDICT.PROBA(\"deal_win\", \"won\")')",
        );
        assert_eq!(column("p_won"), "0.25|0.9");
        // Without a class: the last one, the \"yes\" of a model with two
        run("SELECT pgsheet.add_formula('deals', 'p_last', '=PREDICT.PROBA(\"deal_win\")')");
        assert_eq!(column("p_last"), "0.25|0.9");
        run("SELECT pgsheet.add_formula('deals', 'p_lost', '=PREDICT.PROBA(\"deal_win\", \"lost\")')");
        assert_eq!(column("p_lost"), "0.75|0.09999999999999998");
        let kind = get(
            "SELECT string_agg(format_type(atttypid, atttypmod), ' ' ORDER BY attname)
             FROM pg_attribute WHERE attrelid = 'pgsheet.\"_view_deals\"'::regclass
             AND attname IN ('value', 'outcome', 'p_won')",
        );
        assert_eq!(kind, "text double precision double precision");
    }

    #[pg_test]
    fn test_predictions_refused() {
        stand_in_for_pg_augur();
        setup();
        let error = fails("SELECT pgsheet.add_formula('deals', 'x', '=PREDICT(\"churn\")')");
        assert!(error.contains("tenure"), "{error}");
        let error = fails("SELECT pgsheet.add_formula('deals', 'x', '=PREDICT(\"nope\")')");
        assert!(error.contains("nope"), "{error}");
        let error = fails("SELECT pgsheet.add_formula('deals', 'x', '=PREDICT.PROBA(\"value\")')");
        assert!(error.contains("classification"), "{error}");
        let error = fails(
            "SELECT pgsheet.add_formula('deals', 'x', '=PREDICT.PROBA(\"deal_win\", \"maybe\")')",
        );
        assert!(error.contains("maybe"), "{error}");
        let error = fails("SELECT pgsheet.add_formula('deals', 'x', '=PREDICT({name})')");
        assert!(error.contains("text"), "{error}");
    }

    #[pg_test]
    fn test_predictions_with_a_simulation() {
        stand_in_for_pg_augur();
        if get("SELECT (SELECT name::text FROM pg_available_extensions WHERE name = 'pg_prob')")
            .is_empty()
        {
            return;
        }
        run("CREATE EXTENSION IF NOT EXISTS pg_prob");
        setup();
        run("SELECT pgsheet.add_formula('deals', 'revenue',
                    '={likely} * SIM.CHANCE(PREDICT.PROBA(\"deal_win\", \"won\"))')");
        run("SELECT pgsheet.add_formula('deals', 'expected', '=SIM.MEAN({revenue})')");
        let a: f64 = get("SELECT expected::text FROM pgsheet.\"_view_deals\" WHERE name = 'a'")
            .parse()
            .unwrap();
        assert!((a - 25.0).abs() < 1.5, "{a}");
    }

    #[pg_test]
    fn test_predictions_without_pg_augur() {
        setup();
        let error = fails("SELECT pgsheet.add_formula('deals', 'x', '=PREDICT(\"value\")')");
        assert!(error.contains("pg_augur"), "{error}");
    }

    #[pg_test]
    fn test_owners_hear_of_a_new_model() {
        stand_in_for_pg_augur();
        setup();
        run("SELECT pgsheet.add_formula('deals', 'value', '=PREDICT(\"value\")')");
        let seen = || {
            get(
                "SELECT string_agg(project || ' ' || model_id, ', ') FROM pgsheet._models_seen
                 WHERE sheet_name = 'deals'",
            )
        };
        assert_eq!(seen(), "value 1");
        assert_eq!(get("SELECT pgsheet.check_models()::text"), "0");
        // Someone deploys another model: the predictions change
        run(
            "UPDATE pgaugur.models SET deployed = false WHERE project_id = 1;
             INSERT INTO pgaugur.models (project_id, deployed) VALUES (1, true)",
        );
        assert_eq!(get("SELECT pgsheet.check_models()::text"), "1");
        let notice =
            get("SELECT kind || ': ' || message FROM pgsheet._notices WHERE sheet_name = 'deals'");
        assert!(notice.starts_with("model_changed: "), "{notice}");
        assert!(notice.contains("\"value\""), "{notice}");
        assert_eq!(seen(), "value 4");
        assert_eq!(get("SELECT pgsheet.check_models()::text"), "0");
        // A model no longer used is forgotten
        run("SELECT pgsheet.drop_column('deals', 'value')");
        assert_eq!(seen(), "");
    }
}
