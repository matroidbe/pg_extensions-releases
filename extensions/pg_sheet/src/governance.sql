-- Owners, the record of changes, the source guard and notices.
-- See design/pg_sheet/governance.md. The upgrade script carries a copy.

-- The record of changes. Only the triggers below write it.
CREATE TABLE pgsheet._cell_changes (
    id bigserial PRIMARY KEY,
    sheet_name text NOT NULL,
    entity_id uuid NOT NULL,
    col_name text NOT NULL,
    old_value text,
    new_value text,
    old_formula text,
    new_formula text,
    reason text,
    app_user text,
    db_user text,
    changed_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX idx_cell_changes_sheet ON pgsheet._cell_changes (sheet_name, id);
CREATE INDEX idx_cell_changes_cell ON pgsheet._cell_changes (sheet_name, entity_id, col_name, id);

CREATE TABLE pgsheet._definition_changes (
    id bigserial PRIMARY KEY,
    sheet_name text,
    object text NOT NULL,
    object_name text NOT NULL,
    action text NOT NULL,
    old jsonb,
    new jsonb,
    reason text,
    app_user text,
    db_user text,
    changed_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX idx_definition_changes_sheet ON pgsheet._definition_changes (sheet_name, id);

-- What the owners of a sheet should know
CREATE TABLE pgsheet._notices (
    id bigserial PRIMARY KEY,
    sheet_name text NOT NULL,
    owner regrole NOT NULL,
    kind text NOT NULL,
    message text NOT NULL,
    caused_by text,
    app_user text,
    created_at timestamptz NOT NULL DEFAULT now(),
    seen_at timestamptz
);
CREATE INDEX idx_notices_owner ON pgsheet._notices (owner, id);

SELECT pg_catalog.pg_extension_config_dump('pgsheet._cell_changes', '');
SELECT pg_catalog.pg_extension_config_dump('pgsheet._cell_changes_id_seq', '');
SELECT pg_catalog.pg_extension_config_dump('pgsheet._definition_changes', '');
SELECT pg_catalog.pg_extension_config_dump('pgsheet._definition_changes_id_seq', '');
SELECT pg_catalog.pg_extension_config_dump('pgsheet._notices', '');
SELECT pg_catalog.pg_extension_config_dump('pgsheet._notices_id_seq', '');

-- Whether the current role is a member of a role that may have been dropped
CREATE FUNCTION pgsheet._member(owner_role regrole) RETURNS boolean
LANGUAGE sql STABLE
AS $$
    SELECT CASE WHEN EXISTS (SELECT 1 FROM pg_catalog.pg_roles r WHERE r.oid = owner_role)
                THEN pg_catalog.pg_has_role(owner_role, 'MEMBER')
                ELSE false END
$$;

-- Whether a role is a member of another, not counting a superuser's rights
CREATE FUNCTION pgsheet._really_member(who text, owner_role regrole) RETURNS boolean
LANGUAGE sql STABLE
AS $$
    WITH RECURSIVE m(id) AS (
        SELECT r.oid FROM pg_catalog.pg_roles r WHERE r.rolname = who
        UNION
        SELECT a.roleid FROM pg_catalog.pg_auth_members a JOIN m ON a.member = m.id
    )
    SELECT EXISTS (SELECT 1 FROM m WHERE m.id = owner_role)
$$;

-- May the current role change what the sheet is?
CREATE FUNCTION pgsheet.may_change(sheet text) RETURNS boolean
LANGUAGE sql STABLE
AS $$
    SELECT COALESCE((SELECT pgsheet._member(s.owner) FROM pgsheet._sheets s WHERE s.name = sheet),
                    false)
$$;

CREATE FUNCTION pgsheet.may_read(sheet text) RETURNS boolean
LANGUAGE sql STABLE
AS $$
    SELECT pgsheet.may_change(sheet)
        OR COALESCE(pg_catalog.has_table_privilege(
               pg_catalog.to_regclass(pg_catalog.format('pgsheet.%I', '_view_' || sheet)),
               'SELECT'), false)
$$;

CREATE FUNCTION pgsheet.may_write_cells(sheet text) RETURNS boolean
LANGUAGE sql STABLE
AS $$
    SELECT pgsheet.may_change(sheet)
        OR COALESCE(pg_catalog.has_table_privilege(
               pg_catalog.to_regclass(pg_catalog.format('pgsheet.%I', '_overlay_' || sheet)),
               'INSERT'), false)
$$;

-- Row-level security: who may change pg_sheet's own tables. Everyone reads the
-- definitions; the record and the notices only as far as they concern them.
ALTER TABLE pgsheet._sheets ENABLE ROW LEVEL SECURITY;
CREATE POLICY read ON pgsheet._sheets FOR SELECT USING (true);
CREATE POLICY make ON pgsheet._sheets FOR INSERT WITH CHECK (pgsheet._member(owner));
CREATE POLICY change ON pgsheet._sheets FOR UPDATE
    USING (pgsheet.may_change(name)) WITH CHECK (pgsheet._member(owner));
CREATE POLICY remove ON pgsheet._sheets FOR DELETE USING (pgsheet.may_change(name));

ALTER TABLE pgsheet._columns ENABLE ROW LEVEL SECURITY;
CREATE POLICY read ON pgsheet._columns FOR SELECT USING (true);
CREATE POLICY change ON pgsheet._columns FOR ALL
    USING (pgsheet.may_change(sheet_name)) WITH CHECK (pgsheet.may_change(sheet_name));

ALTER TABLE pgsheet._pivots ENABLE ROW LEVEL SECURITY;
CREATE POLICY read ON pgsheet._pivots FOR SELECT USING (true);
CREATE POLICY change ON pgsheet._pivots FOR ALL
    USING (pgsheet.may_change(sheet_name)) WITH CHECK (pgsheet.may_change(sheet_name));

ALTER TABLE pgsheet._charts ENABLE ROW LEVEL SECURITY;
CREATE POLICY read ON pgsheet._charts FOR SELECT USING (true);
CREATE POLICY change ON pgsheet._charts FOR ALL
    USING (pgsheet.may_change(sheet_name)) WITH CHECK (pgsheet.may_change(sheet_name));

ALTER TABLE pgsheet._snapshots ENABLE ROW LEVEL SECURITY;
CREATE POLICY read ON pgsheet._snapshots FOR SELECT USING (true);
CREATE POLICY change ON pgsheet._snapshots FOR ALL
    USING (pgsheet.may_write_cells(sheet_name)) WITH CHECK (pgsheet.may_write_cells(sheet_name));

ALTER TABLE pgsheet._forecasts ENABLE ROW LEVEL SECURITY;
CREATE POLICY read ON pgsheet._forecasts FOR SELECT USING (true);
CREATE POLICY change ON pgsheet._forecasts FOR ALL
    USING (pgsheet.may_write_cells(sheet_name)) WITH CHECK (pgsheet.may_write_cells(sheet_name));

ALTER TABLE pgsheet._models_seen ENABLE ROW LEVEL SECURITY;
CREATE POLICY read ON pgsheet._models_seen FOR SELECT USING (true);
CREATE POLICY change ON pgsheet._models_seen FOR ALL
    USING (pgsheet.may_change(sheet_name)) WITH CHECK (pgsheet.may_change(sheet_name));

ALTER TABLE pgsheet._simulations ENABLE ROW LEVEL SECURITY;
CREATE POLICY read ON pgsheet._simulations FOR SELECT USING (true);
CREATE POLICY change ON pgsheet._simulations FOR ALL
    USING (pgsheet.may_change(sheet_name)) WITH CHECK (pgsheet.may_change(sheet_name));

ALTER TABLE pgsheet._filters ENABLE ROW LEVEL SECURITY;
CREATE POLICY read ON pgsheet._filters FOR SELECT USING (true);
CREATE POLICY change ON pgsheet._filters FOR ALL
    USING (pgsheet.may_change(sheet_name)) WITH CHECK (pgsheet.may_change(sheet_name));

ALTER TABLE pgsheet._models ENABLE ROW LEVEL SECURITY;
CREATE POLICY read ON pgsheet._models FOR SELECT USING (true);
CREATE POLICY change ON pgsheet._models FOR ALL
    USING (pgsheet.may_change(sheet_name)) WITH CHECK (pgsheet.may_change(sheet_name));

ALTER TABLE pgsheet._predictions ENABLE ROW LEVEL SECURITY;
CREATE POLICY read ON pgsheet._predictions FOR SELECT USING (true);
CREATE POLICY change ON pgsheet._predictions FOR ALL
    USING (EXISTS (SELECT 1 FROM pgsheet._models m WHERE m.name = model AND pgsheet.may_change(m.sheet_name)))
    WITH CHECK (EXISTS (SELECT 1 FROM pgsheet._models m WHERE m.name = model AND pgsheet.may_change(m.sheet_name)));

ALTER TABLE pgsheet._scores ENABLE ROW LEVEL SECURITY;
CREATE POLICY read ON pgsheet._scores FOR SELECT USING (true);
CREATE POLICY change ON pgsheet._scores FOR ALL
    USING (EXISTS (SELECT 1 FROM pgsheet._models m WHERE m.name = model AND pgsheet.may_change(m.sheet_name)))
    WITH CHECK (EXISTS (SELECT 1 FROM pgsheet._models m WHERE m.name = model AND pgsheet.may_change(m.sheet_name)));

-- Written only by watch_models(), as the extension's owner
ALTER TABLE pgsheet._model_watch ENABLE ROW LEVEL SECURITY;
CREATE POLICY read ON pgsheet._model_watch FOR SELECT USING (true);

ALTER TABLE pgsheet._names ENABLE ROW LEVEL SECURITY;
CREATE POLICY read ON pgsheet._names FOR SELECT USING (true);
CREATE POLICY make ON pgsheet._names FOR INSERT WITH CHECK (pgsheet._member(owner));
CREATE POLICY change ON pgsheet._names FOR UPDATE
    USING (pgsheet._member(owner)) WITH CHECK (pgsheet._member(owner));
CREATE POLICY remove ON pgsheet._names FOR DELETE USING (pgsheet._member(owner));

ALTER TABLE pgsheet._exports ENABLE ROW LEVEL SECURITY;
CREATE POLICY read ON pgsheet._exports FOR SELECT USING (true);
CREATE POLICY make ON pgsheet._exports FOR INSERT
    WITH CHECK (pgsheet._member(exported_by) AND pgsheet.may_read(sheet_name));
CREATE POLICY change ON pgsheet._exports FOR UPDATE
    USING (pgsheet.may_write_cells(sheet_name)) WITH CHECK (pgsheet.may_write_cells(sheet_name));
CREATE POLICY remove ON pgsheet._exports FOR DELETE USING (pgsheet.may_change(sheet_name));

ALTER TABLE pgsheet._export_rows ENABLE ROW LEVEL SECURITY;
CREATE POLICY read ON pgsheet._export_rows FOR SELECT USING (true);
CREATE POLICY make ON pgsheet._export_rows FOR INSERT WITH CHECK (EXISTS (
    SELECT 1 FROM pgsheet._exports e WHERE e.id = export_id AND pgsheet._member(e.exported_by)));
CREATE POLICY remove ON pgsheet._export_rows FOR DELETE USING (EXISTS (
    SELECT 1 FROM pgsheet._exports e WHERE e.id = export_id AND pgsheet.may_change(e.sheet_name)));

ALTER TABLE pgsheet._cell_changes ENABLE ROW LEVEL SECURITY;
CREATE POLICY read ON pgsheet._cell_changes FOR SELECT USING (pgsheet.may_read(sheet_name));

ALTER TABLE pgsheet._definition_changes ENABLE ROW LEVEL SECURITY;
CREATE POLICY read ON pgsheet._definition_changes FOR SELECT
    USING (sheet_name IS NULL OR pgsheet.may_read(sheet_name));

ALTER TABLE pgsheet._notices ENABLE ROW LEVEL SECURITY;
CREATE POLICY read ON pgsheet._notices FOR SELECT USING (pgsheet._member(owner));
CREATE POLICY seen ON pgsheet._notices FOR UPDATE
    USING (pgsheet._member(owner)) WITH CHECK (pgsheet._member(owner));

-- Tell the owners of a sheet. Only the functions below call it.
CREATE FUNCTION pgsheet._tell(sheet text, owner_role regrole, notice_kind text, message text)
RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    new_id bigint;
BEGIN
    INSERT INTO pgsheet._notices (sheet_name, owner, kind, message, caused_by, app_user)
    VALUES (sheet, owner_role, notice_kind, message, pgsheet._outer_role(),
            NULLIF(current_setting('app.user_id', true), ''))
    RETURNING id INTO new_id;
    PERFORM pg_notify('pg_sheet', json_build_object(
        'id', new_id, 'sheet', sheet, 'owner', owner_role::text, 'kind', notice_kind,
        'message', message)::text);
END
$$;

-- Records a change of a cell. On every overlay table, with the sheet's name.
CREATE FUNCTION pgsheet._record_cell() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    sheet text := TG_ARGV[0];
    why text := NULLIF(current_setting('pg_sheet.reason', true), '');
    app text := NULLIF(current_setting('app.user_id', true), '');
BEGIN
    IF TG_OP = 'UPDATE' THEN
        IF OLD.value IS NOT DISTINCT FROM NEW.value
           AND OLD.formula IS NOT DISTINCT FROM NEW.formula THEN
            RETURN NULL; -- a recalculated result is not a change
        END IF;
    END IF;
    IF why IS NULL
       AND EXISTS (SELECT 1 FROM pgsheet._sheets WHERE name = sheet AND require_reason) THEN
        RAISE EXCEPTION 'A change in sheet "%" needs a reason', sheet
            USING HINT = 'Give one with reason => ''…'', or SET LOCAL pg_sheet.reason';
    END IF;
    IF TG_OP = 'INSERT' THEN
        INSERT INTO pgsheet._cell_changes
            (sheet_name, entity_id, col_name, new_value, new_formula, reason, app_user, db_user)
        VALUES (sheet, NEW.entity_id, NEW.col_name, NEW.value, NEW.formula, why, app,
                pgsheet._outer_role());
    ELSIF TG_OP = 'UPDATE' THEN
        INSERT INTO pgsheet._cell_changes
            (sheet_name, entity_id, col_name, old_value, new_value, old_formula, new_formula,
             reason, app_user, db_user)
        VALUES (sheet, NEW.entity_id, NEW.col_name, OLD.value, NEW.value, OLD.formula,
                NEW.formula, why, app, pgsheet._outer_role());
    ELSE
        INSERT INTO pgsheet._cell_changes
            (sheet_name, entity_id, col_name, old_value, old_formula, reason, app_user, db_user)
        VALUES (sheet, OLD.entity_id, OLD.col_name, OLD.value, OLD.formula, why, app,
                pgsheet._outer_role());
    END IF;
    RETURN NULL;
END
$$;

-- Records a change of a definition: of a sheet, column, pivot, chart or name.
CREATE FUNCTION pgsheet._record_definition() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    what text := TG_ARGV[0];
    old_row jsonb;
    new_row jsonb;
    r jsonb;
    sheet text;
    object_name text;
    why text := NULLIF(current_setting('pg_sheet.reason', true), '');
    who text := pgsheet._outer_role();
    owner_role regrole;
    required boolean := false;
    done text;
    s record;
    pattern text;
    used boolean;
BEGIN
    -- A restore by pg_dump copies these tables as a superuser, with their
    -- record; it is not a change
    IF current_query() ~* '^\s*COPY\s'
       AND (SELECT rolsuper FROM pg_roles WHERE rolname = who) THEN
        RETURN NULL;
    END IF;
    -- A model's bookkeeping (a training under way, whether its stored
    -- predictions are checked) is no change of what it is
    IF TG_OP <> 'INSERT' THEN old_row := to_jsonb(OLD) - 'training' - 'scores_state'; END IF;
    IF TG_OP <> 'DELETE' THEN new_row := to_jsonb(NEW) - 'training' - 'scores_state'; END IF;
    IF old_row = new_row THEN
        RETURN NULL;
    END IF;
    r := COALESCE(new_row, old_row);
    CASE what
        WHEN 'sheet' THEN sheet := r->>'name'; object_name := sheet;
        WHEN 'column' THEN sheet := r->>'sheet_name'; object_name := r->>'col_name';
        WHEN 'name' THEN object_name := r->>'name';
        ELSE sheet := r->>'sheet_name'; object_name := r->>'name';
    END CASE;
    done := CASE TG_OP WHEN 'INSERT' THEN 'added' WHEN 'UPDATE' THEN 'changed' ELSE 'dropped' END;

    IF what = 'sheet' THEN
        owner_role := (r->>'owner')::regrole;
        required := COALESCE((old_row->>'require_reason')::boolean, false);
    ELSIF sheet IS NOT NULL THEN
        -- Nothing when the sheet itself is being dropped
        SELECT owner, require_reason INTO owner_role, required FROM pgsheet._sheets WHERE name = sheet;
    END IF;
    IF COALESCE(required, false) AND why IS NULL THEN
        RAISE EXCEPTION 'A change in sheet "%" needs a reason', sheet
            USING HINT = 'Give one with reason => ''…'', or SET LOCAL pg_sheet.reason';
    END IF;

    INSERT INTO pgsheet._definition_changes
        (sheet_name, object, object_name, action, old, new, reason, app_user, db_user)
    VALUES (sheet, what, object_name, lower(TG_OP), old_row, new_row, why,
            NULLIF(current_setting('app.user_id', true), ''), who);

    -- Someone outside the owner role changed the sheet: a superuser. Giving a
    -- sheet away is not such a change.
    IF owner_role IS NOT NULL AND NOT pgsheet._really_member(who, owner_role)
       AND NOT (what = 'sheet' AND old_row->>'owner' IS DISTINCT FROM new_row->>'owner') THEN
        PERFORM pgsheet._tell(sheet, owner_role, 'changed_by_other',
            CASE what WHEN 'sheet' THEN format('Sheet "%s" was %s by %s', sheet, done, who)
                 ELSE format('%s "%s" of sheet "%s" was %s by %s', initcap(what), object_name,
                             sheet, done, who) END);
    END IF;

    -- A named value that other people's formulas use
    IF what = 'name' AND TG_OP <> 'INSERT' THEN
        pattern := '\$' || regexp_replace(object_name, '([^[:alnum:]_])', '\\\1', 'g') || '\M';
        FOR s IN SELECT name, owner FROM pgsheet._sheets ORDER BY name LOOP
            used := EXISTS (SELECT 1 FROM pgsheet._columns c
                            WHERE c.sheet_name = s.name AND c.is_formula
                              AND c.formula_expr ~* pattern);
            IF NOT used AND to_regclass(format('pgsheet.%I', '_overlay_' || s.name)) IS NOT NULL THEN
                EXECUTE format('SELECT EXISTS (SELECT 1 FROM pgsheet.%I WHERE formula ~* $1)',
                               '_overlay_' || s.name)
                INTO used USING pattern;
            END IF;
            IF used AND NOT pgsheet._really_member(who, s.owner) THEN
                PERFORM pgsheet._tell(s.name, s.owner, 'name_changed',
                    format('Named value "%s", used by sheet "%s", was %s by %s%s', object_name,
                           s.name, done, who, COALESCE(' (' || why || ')', '')));
            END IF;
        END LOOP;
    END IF;
    RETURN NULL;
END
$$;

CREATE TRIGGER record_change AFTER INSERT OR UPDATE OR DELETE ON pgsheet._sheets
    FOR EACH ROW EXECUTE FUNCTION pgsheet._record_definition('sheet');
CREATE TRIGGER record_change AFTER INSERT OR UPDATE OR DELETE ON pgsheet._columns
    FOR EACH ROW EXECUTE FUNCTION pgsheet._record_definition('column');
CREATE TRIGGER record_change AFTER INSERT OR UPDATE OR DELETE ON pgsheet._pivots
    FOR EACH ROW EXECUTE FUNCTION pgsheet._record_definition('pivot');
CREATE TRIGGER record_change AFTER INSERT OR UPDATE OR DELETE ON pgsheet._charts
    FOR EACH ROW EXECUTE FUNCTION pgsheet._record_definition('chart');
CREATE TRIGGER record_change AFTER INSERT OR UPDATE OR DELETE ON pgsheet._simulations
    FOR EACH ROW EXECUTE FUNCTION pgsheet._record_definition('simulation');
CREATE TRIGGER record_change AFTER INSERT OR UPDATE OR DELETE ON pgsheet._filters
    FOR EACH ROW EXECUTE FUNCTION pgsheet._record_definition('filter');
CREATE TRIGGER record_change AFTER INSERT OR UPDATE OR DELETE ON pgsheet._models
    FOR EACH ROW EXECUTE FUNCTION pgsheet._record_definition('model');
CREATE TRIGGER record_change AFTER INSERT OR UPDATE OR DELETE ON pgsheet._names
    FOR EACH ROW EXECUTE FUNCTION pgsheet._record_definition('name');

CREATE FUNCTION pgsheet._ddl_allowed() RETURNS boolean
LANGUAGE sql STABLE
AS $$
    SELECT lower(COALESCE(current_setting('pg_sheet.allow_source_ddl', true), ''))
           IN ('on', 'true', 'yes', '1')
$$;

-- The guard, for dropped tables, columns and the triggers that record changes
CREATE FUNCTION pgsheet._guard_drop() RETURNS event_trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    o record;
    s record;
    allowed boolean := pgsheet._ddl_allowed();
    problems text[] := '{}';
BEGIN
    FOR o IN SELECT * FROM pg_event_trigger_dropped_objects() LOOP
        IF o.object_type IN ('table', 'view', 'materialized view', 'foreign table') THEN
            FOR s IN SELECT name, owner FROM pgsheet._sheets
                     WHERE source_schema = o.schema_name AND source_table = o.object_name LOOP
                problems := problems || format('Table %I.%I is the source of sheet "%s" (owner %s)',
                                               o.schema_name, o.object_name, s.name, s.owner);
                IF allowed THEN
                    PERFORM pgsheet._tell(s.name, s.owner, 'source_dropped',
                        format('Table %I.%I, the source of sheet "%s", was dropped',
                               o.schema_name, o.object_name, s.name));
                END IF;
            END LOOP;
        ELSIF o.object_type = 'table column' THEN
            FOR s IN SELECT sh.name, sh.owner FROM pgsheet._sheets sh
                     JOIN pgsheet._columns c ON c.sheet_name = sh.name AND c.is_source
                     WHERE sh.source_schema = o.address_names[1]
                       AND sh.source_table = o.address_names[2]
                       AND c.col_name = o.address_names[3] LOOP
                problems := problems || format('Column "%s" of %I.%I is used by sheet "%s" (owner %s)',
                                               o.address_names[3], o.address_names[1],
                                               o.address_names[2], s.name, s.owner);
                IF allowed THEN
                    PERFORM pgsheet._tell(s.name, s.owner, 'source_changed',
                        format('Column "%s" of %I.%I, used by sheet "%s", was dropped',
                               o.address_names[3], o.address_names[1], o.address_names[2], s.name));
                END IF;
            END LOOP;
        ELSIF o.object_type = 'trigger' AND o.address_names[1] = 'pgsheet'
              AND o.address_names[3] = 'record_change'
              AND to_regclass(format('pgsheet.%I', o.address_names[2])) IS NOT NULL THEN
            -- The table stays, but its changes would no longer be recorded
            FOR s IN SELECT name, owner FROM pgsheet._sheets
                     WHERE '_overlay_' || name = o.address_names[2] LOOP
                problems := problems || format(
                    'The record of changes of sheet "%s" (owner %s) cannot be switched off',
                    s.name, s.owner);
                IF allowed THEN
                    PERFORM pgsheet._tell(s.name, s.owner, 'record_stopped',
                        format('The record of changes of sheet "%s" was switched off', s.name));
                END IF;
            END LOOP;
        END IF;
    END LOOP;
    IF cardinality(problems) > 0 AND NOT allowed THEN
        RAISE EXCEPTION '%', array_to_string(problems, E'\n')
            USING HINT = 'Ask the owners first. To go ahead anyway: SET pg_sheet.allow_source_ddl = on';
    END IF;
END
$$;

-- What is wrong with sheets now: a source table or column that cannot be
-- found by name, or a record of changes that is switched off
CREATE FUNCTION pgsheet._sheet_problems() RETURNS TABLE (
    sheet text, owner_role regrole, problem text, notice text, notice_kind text)
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp
AS $$
    SELECT s.name, s.owner,
           format('Table %I.%I, the source of sheet "%s" (owner %s), cannot be found any more',
                  s.source_schema, s.source_table, s.name, s.owner),
           format('Table %I.%I, the source of sheet "%s", cannot be found any more',
                  s.source_schema, s.source_table, s.name),
           'source_changed'
    FROM pgsheet._sheets s
    WHERE to_regclass(format('%I.%I', s.source_schema, s.source_table)) IS NULL
    UNION ALL
    SELECT s.name, s.owner,
           format('Column "%s" of %I.%I, used by sheet "%s" (owner %s), cannot be found any more',
                  c.col_name, s.source_schema, s.source_table, s.name, s.owner),
           format('Column "%s" of %I.%I, used by sheet "%s", cannot be found any more',
                  c.col_name, s.source_schema, s.source_table, s.name),
           'source_changed'
    FROM pgsheet._sheets s
    JOIN pgsheet._columns c ON c.sheet_name = s.name AND c.is_source
    WHERE to_regclass(format('%I.%I', s.source_schema, s.source_table)) IS NOT NULL
      AND NOT EXISTS (SELECT 1 FROM pg_attribute a
                      WHERE a.attrelid = to_regclass(format('%I.%I', s.source_schema, s.source_table))
                        AND a.attname = c.col_name AND a.attnum > 0 AND NOT a.attisdropped)
    UNION ALL
    SELECT s.name, s.owner,
           format('The record of changes of sheet "%s" (owner %s) cannot be switched off',
                  s.name, s.owner),
           format('The record of changes of sheet "%s" was switched off', s.name),
           'record_stopped'
    FROM pgsheet._sheets s
    WHERE to_regclass(format('pgsheet.%I', '_overlay_' || s.name)) IS NOT NULL
      AND NOT EXISTS (SELECT 1 FROM pg_trigger t
                      WHERE t.tgrelid = to_regclass(format('pgsheet.%I', '_overlay_' || s.name))
                        AND t.tgname = 'record_change' AND t.tgenabled <> 'D')
$$;

-- The guard notes what is wrong before an ALTER, so that it only refuses what
-- that ALTER breaks. A restore, for one, builds sheets in steps.
CREATE FUNCTION pgsheet._guard_alter_start() RETURNS event_trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
    PERFORM set_config('pg_sheet.problems_before',
                       COALESCE((SELECT string_agg(problem, E'\n') FROM pgsheet._sheet_problems()), ''),
                       true);
END
$$;

-- The guard, for renamed tables, schemas and columns, and disabled triggers
CREATE FUNCTION pgsheet._guard_alter() RETURNS event_trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    p record;
    before text[] := string_to_array(current_setting('pg_sheet.problems_before', true), E'\n');
    allowed boolean := pgsheet._ddl_allowed();
    problems text[] := '{}';
BEGIN
    FOR p IN SELECT * FROM pgsheet._sheet_problems() ORDER BY 1, 3 LOOP
        CONTINUE WHEN p.problem = ANY (COALESCE(before, '{}'));
        problems := problems || p.problem;
        IF allowed THEN
            PERFORM pgsheet._tell(p.sheet, p.owner_role, p.notice_kind, p.notice);
        END IF;
    END LOOP;
    IF cardinality(problems) > 0 AND NOT allowed THEN
        RAISE EXCEPTION '%', array_to_string(problems, E'\n')
            USING HINT = 'Ask the owners first. To go ahead anyway: SET pg_sheet.allow_source_ddl = on';
    END IF;
END
$$;

-- Event triggers need a superuser
DO $guard$
BEGIN
    IF (SELECT rolsuper FROM pg_catalog.pg_roles WHERE rolname = current_user) THEN
        CREATE EVENT TRIGGER pgsheet_guard_drop ON sql_drop
            EXECUTE FUNCTION pgsheet._guard_drop();
        CREATE EVENT TRIGGER pgsheet_guard_alter_start ON ddl_command_start
            WHEN TAG IN ('ALTER TABLE', 'ALTER SCHEMA', 'ALTER VIEW', 'ALTER MATERIALIZED VIEW',
                         'ALTER FOREIGN TABLE')
            EXECUTE FUNCTION pgsheet._guard_alter_start();
        CREATE EVENT TRIGGER pgsheet_guard_alter ON ddl_command_end
            WHEN TAG IN ('ALTER TABLE', 'ALTER SCHEMA', 'ALTER VIEW', 'ALTER MATERIALIZED VIEW',
                         'ALTER FOREIGN TABLE')
            EXECUTE FUNCTION pgsheet._guard_alter();
    ELSE
        RAISE WARNING 'pg_sheet: DDL that breaks a sheet is not refused, because only a superuser can install that guard';
    END IF;
END
$guard$;

REVOKE EXECUTE ON FUNCTION pgsheet._tell(text, regrole, text, text) FROM PUBLIC;
