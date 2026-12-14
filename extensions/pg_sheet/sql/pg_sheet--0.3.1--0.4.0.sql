-- pg_sheet 0.3.1 -> 0.4.0

-- Source columns become read-only, except in sheets that already override
-- source values: there the overrides stay, so that nobody's numbers change.
ALTER TABLE _sheets ADD COLUMN source_readonly boolean NOT NULL DEFAULT true;
-- Owners: see design/pg_sheet/governance.md. Existing sheets belong to the
-- owner of their overlay table, below.
ALTER TABLE _sheets ADD COLUMN owner regrole NOT NULL DEFAULT (CURRENT_USER)::text::regrole;
ALTER TABLE _sheets ADD COLUMN require_reason boolean NOT NULL DEFAULT false;
-- Runs of a simulation: see design/pg_sheet/simulation.md
ALTER TABLE _sheets ADD COLUMN simulation_runs integer NOT NULL DEFAULT 10000
    CHECK (simulation_runs BETWEEN 1 AND 1000000);

DO $upgrade$
DECLARE
    sheet text;
    overlay regclass;
    merged_view regclass;
    has_overrides boolean;
BEGIN
    FOR sheet IN SELECT name FROM pgsheet._sheets LOOP
        overlay := to_regclass(format('pgsheet.%I', '_overlay_' || sheet));
        IF overlay IS NOT NULL THEN
            EXECUTE format(
                'SELECT EXISTS (SELECT 1 FROM %s o JOIN pgsheet._columns c
                                ON c.sheet_name = $1 AND c.col_name = o.col_name AND c.is_source)',
                overlay)
            INTO has_overrides USING sheet;
            IF has_overrides THEN
                UPDATE pgsheet._sheets SET source_readonly = false WHERE name = sheet;
            END IF;
        END IF;

        -- The reader's row-level security applies to the source table, not the
        -- view owner's. The rest of the view is left as it is: replacing it
        -- would drop views that depend on it. rebuild_sheet() does that.
        merged_view := to_regclass(format('pgsheet.%I', '_view_' || sheet));
        IF merged_view IS NOT NULL THEN
            EXECUTE format('ALTER VIEW %s SET (security_invoker = true)', merged_view);
        END IF;
    END LOOP;
END
$upgrade$;

-- Files made by export_sheet. cell_hashes has a keyed hash per source column;
-- the key is only in the file.
CREATE TABLE pgsheet._exports (
    id uuid PRIMARY KEY,
    sheet_name text NOT NULL REFERENCES pgsheet._sheets(name) ON DELETE CASCADE,
    source_columns text[] NOT NULL,
    other_columns text[] NOT NULL,
    state_hash text NOT NULL,
    time_zone text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    created_by text DEFAULT current_setting('app.user_id', true),
    -- Hidden columns that pivots in the file need: name -> [column, part of a date]
    helper_columns jsonb NOT NULL DEFAULT '{}',
    exported_by regrole NOT NULL DEFAULT (CURRENT_USER)::text::regrole
);

CREATE INDEX idx_exports_sheet ON pgsheet._exports(sheet_name, created_at);

CREATE TABLE pgsheet._export_rows (
    export_id uuid NOT NULL REFERENCES pgsheet._exports(id) ON DELETE CASCADE,
    row_key uuid NOT NULL,
    cell_hashes bigint[] NOT NULL,
    PRIMARY KEY (export_id, row_key)
);

-- Single values that formulas use, such as a VAT rate
CREATE TABLE pgsheet._names (
    name text PRIMARY KEY,
    value text NOT NULL,
    value_type text NOT NULL,
    modified_by text DEFAULT current_setting('app.user_id', true),
    modified_at timestamptz NOT NULL DEFAULT now(),
    owner regrole NOT NULL DEFAULT (CURRENT_USER)::text::regrole
);

-- Pivots: which columns of a sheet go to rows, columns and values
CREATE TABLE pgsheet._pivots (
    name text PRIMARY KEY,
    sheet_name text NOT NULL REFERENCES pgsheet._sheets(name) ON DELETE CASCADE,
    definition jsonb NOT NULL,
    created_by text DEFAULT current_setting('app.user_id', true),
    created_at timestamptz NOT NULL DEFAULT now()
);

-- Charts: a kind, and the columns of a sheet or a pivot it shows
CREATE TABLE pgsheet._charts (
    name text PRIMARY KEY,
    sheet_name text NOT NULL REFERENCES pgsheet._sheets(name) ON DELETE CASCADE,
    definition jsonb NOT NULL,
    created_by text DEFAULT current_setting('app.user_id', true),
    created_at timestamptz NOT NULL DEFAULT now()
);

GRANT SELECT, INSERT, UPDATE, DELETE ON _exports, _export_rows, _names, _pivots, _charts TO PUBLIC;

-- The role that triggers record as the one making a change
CREATE FUNCTION "_outer_role"() RETURNS TEXT
STRICT STABLE PARALLEL SAFE
LANGUAGE c
AS 'MODULE_PATHNAME', '_outer_role_wrapper';

-- Owners, the record of changes, the source guard and notices.
-- See design/pg_sheet/governance.md. A copy of src/governance.sql.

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

-- Until 0.3.1 PUBLIC could write every table of pgsheet; now row-level security
-- decides. The record of changes is only written by triggers.
GRANT SELECT ON _cell_changes, _definition_changes, _notices TO PUBLIC;
GRANT UPDATE (seen_at) ON _notices TO PUBLIC;

-- Existing sheets: their owner, the trigger that records their changes, and
-- the history so far, from their own audit table, which is no longer written.
DO $governance$
DECLARE
    sheet text;
    overlay regclass;
    old_audit regclass;
BEGIN
    FOR sheet IN SELECT name FROM pgsheet._sheets ORDER BY name LOOP
        overlay := to_regclass(format('pgsheet.%I', '_overlay_' || sheet));
        IF overlay IS NOT NULL THEN
            UPDATE pgsheet._sheets
            SET owner = (SELECT relowner FROM pg_catalog.pg_class WHERE oid = overlay)::regrole
            WHERE name = sheet;
            EXECUTE format(
                'CREATE TRIGGER record_change AFTER INSERT OR UPDATE OR DELETE ON %s
                 FOR EACH ROW EXECUTE FUNCTION pgsheet._record_cell(%L)', overlay, sheet);
        END IF;
        old_audit := to_regclass(format('pgsheet.%I', '_audit_' || sheet));
        IF old_audit IS NOT NULL THEN
            EXECUTE format(
                'INSERT INTO pgsheet._cell_changes
                     (sheet_name, entity_id, col_name, old_value, new_value, old_formula,
                      new_formula, app_user, changed_at)
                 SELECT $1, entity_id, col_name, old_value, new_value, old_formula, new_formula,
                        modified_by, COALESCE(modified_at, now())
                 FROM %s ORDER BY id', old_audit)
            USING sheet;
        END IF;
    END LOOP;
END
$governance$;

-- pg_dump leaves out the rows of extension tables, unless told otherwise
SELECT pg_catalog.pg_extension_config_dump('pgsheet._sheets', '');
SELECT pg_catalog.pg_extension_config_dump('pgsheet._columns', '');
SELECT pg_catalog.pg_extension_config_dump('pgsheet._snapshots', '');
SELECT pg_catalog.pg_extension_config_dump('pgsheet._exports', '');
SELECT pg_catalog.pg_extension_config_dump('pgsheet._export_rows', '');
SELECT pg_catalog.pg_extension_config_dump('pgsheet._names', '');
SELECT pg_catalog.pg_extension_config_dump('pgsheet._pivots', '');
SELECT pg_catalog.pg_extension_config_dump('pgsheet._charts', '');

CREATE FUNCTION "rebuild_sheet"(
	"name" TEXT
) RETURNS bool
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'rebuild_sheet_wrapper';

-- Excel's arithmetic, used by generated views
CREATE FUNCTION "_fx1"(
	"op" TEXT,
	"x" double precision
) RETURNS double precision
IMMUTABLE STRICT PARALLEL SAFE
LANGUAGE c
AS 'MODULE_PATHNAME', '_fx1_wrapper';

CREATE FUNCTION "_fx2"(
	"op" TEXT,
	"a" double precision,
	"b" double precision
) RETURNS double precision
IMMUTABLE STRICT PARALLEL SAFE
LANGUAGE c
AS 'MODULE_PATHNAME', '_fx2_wrapper';

CREATE FUNCTION "_fxn"(
	"op" TEXT,
	"cells" double precision[],
	"vals" double precision[]
) RETURNS double precision
IMMUTABLE PARALLEL SAFE
LANGUAGE c
AS 'MODULE_PATHNAME', '_fxn_wrapper';

CREATE FUNCTION "_fx_text"(
	"x" double precision
) RETURNS TEXT
IMMUTABLE STRICT PARALLEL SAFE
LANGUAGE c
AS 'MODULE_PATHNAME', '_fx_text_wrapper';

CREATE FUNCTION "_fx_substring"(
	"op" TEXT,
	"t" TEXT,
	"n" double precision
) RETURNS TEXT
IMMUTABLE STRICT PARALLEL SAFE
LANGUAGE c
AS 'MODULE_PATHNAME', '_fx_substring_wrapper';

CREATE FUNCTION "export_sheet"(
	"sheet_name" TEXT
) RETURNS bytea
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'export_sheet_wrapper';

CREATE FUNCTION "reimport_sheet"(
	"sheet_name" TEXT,
	"file" bytea,
	"overwrite" bool DEFAULT false
) RETURNS jsonb
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'reimport_sheet_wrapper';

CREATE FUNCTION "expire_exports"(
	"sheet_name" TEXT,
	"older_than" TEXT
) RETURNS bigint
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'expire_exports_wrapper';

CREATE FUNCTION "import_xlsx"(
	"file" bytea,
	"target_schema" TEXT,
	"name" TEXT DEFAULT NULL
) RETURNS jsonb
LANGUAGE c
AS 'MODULE_PATHNAME', 'import_xlsx_wrapper';

CREATE FUNCTION "set_name"(
	"name" TEXT,
	"value" TEXT,
	"value_type" TEXT DEFAULT NULL,
	"reason" TEXT DEFAULT NULL
) RETURNS bool
LANGUAGE c
AS 'MODULE_PATHNAME', 'set_name_wrapper';

CREATE FUNCTION "drop_name"(
	"name" TEXT
) RETURNS bool
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'drop_name_wrapper';

CREATE FUNCTION "list_names"() RETURNS TABLE (
	"name" TEXT,
	"value" TEXT,
	"value_type" TEXT
)
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'list_names_wrapper';

CREATE FUNCTION "set_pivot"(
	"name" TEXT,
	"sheet_name" TEXT,
	"definition" jsonb
) RETURNS bool
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'set_pivot_wrapper';

CREATE FUNCTION "drop_pivot"(
	"name" TEXT
) RETURNS bool
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'drop_pivot_wrapper';

CREATE FUNCTION "list_pivots"() RETURNS TABLE (
	"name" TEXT,
	"sheet_name" TEXT,
	"definition" jsonb
)
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'list_pivots_wrapper';

CREATE FUNCTION "read_pivot"(
	"name" TEXT
) RETURNS jsonb
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'read_pivot_wrapper';

CREATE FUNCTION "pivot_rows"(
	"name" TEXT,
	"row_labels" jsonb,
	"column_labels" jsonb,
	"max_rows" INT DEFAULT 100
) RETURNS jsonb
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'pivot_rows_wrapper';

CREATE FUNCTION "pivot_labels"(
	"sheet_name" TEXT,
	"column" TEXT,
	"by" TEXT DEFAULT NULL,
	"max_labels" INT DEFAULT 1000
) RETURNS jsonb
LANGUAGE c
AS 'MODULE_PATHNAME', 'pivot_labels_wrapper';

CREATE FUNCTION "set_chart"(
	"name" TEXT,
	"sheet_name" TEXT,
	"definition" jsonb
) RETURNS bool
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'set_chart_wrapper';

CREATE FUNCTION "drop_chart"(
	"name" TEXT
) RETURNS bool
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'drop_chart_wrapper';

CREATE FUNCTION "list_charts"() RETURNS TABLE (
	"name" TEXT,
	"sheet_name" TEXT,
	"definition" jsonb
)
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'list_charts_wrapper';

CREATE FUNCTION "read_chart"(
	"name" TEXT
) RETURNS jsonb
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'read_chart_wrapper';

-- Excel's functions, used by generated views
CREATE FUNCTION "_calc"(
	"sheet" TEXT,
	"formula" TEXT,
	"kind" TEXT,
	"inputs" TEXT[]
) RETURNS TEXT
STABLE STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', '_calc_wrapper';

-- A reason with a change: see design/pg_sheet/governance.md
DROP FUNCTION "set_value"(TEXT, uuid, TEXT, TEXT);
DROP FUNCTION "set_formula"(TEXT, uuid, TEXT, TEXT);
DROP FUNCTION "clear_cell"(TEXT, uuid, TEXT);
DROP FUNCTION "add_formula"(TEXT, TEXT, TEXT);
DROP FUNCTION "cell_history"(TEXT, uuid, TEXT, INT);
DROP FUNCTION "sheet_changes"(TEXT, INT);

CREATE FUNCTION "set_value"(
	"sheet_name" TEXT,
	"entity_id" uuid,
	"col_name" TEXT,
	"value" TEXT,
	"reason" TEXT DEFAULT NULL
) RETURNS bool
LANGUAGE c
AS 'MODULE_PATHNAME', 'set_value_wrapper';

CREATE FUNCTION "set_formula"(
	"sheet_name" TEXT,
	"entity_id" uuid,
	"col_name" TEXT,
	"formula" TEXT,
	"reason" TEXT DEFAULT NULL
) RETURNS jsonb
LANGUAGE c
AS 'MODULE_PATHNAME', 'set_formula_wrapper';

CREATE FUNCTION "clear_cell"(
	"sheet_name" TEXT,
	"entity_id" uuid,
	"col_name" TEXT,
	"reason" TEXT DEFAULT NULL
) RETURNS bool
LANGUAGE c
AS 'MODULE_PATHNAME', 'clear_cell_wrapper';

CREATE FUNCTION "add_formula"(
	"sheet_name" TEXT,
	"col_name" TEXT,
	"formula" TEXT,
	"reason" TEXT DEFAULT NULL
) RETURNS bool
LANGUAGE c
AS 'MODULE_PATHNAME', 'add_formula_wrapper';

CREATE FUNCTION "cell_history"(
	"sheet_name" TEXT,
	"entity_id" uuid,
	"col_name" TEXT,
	"limit" INT DEFAULT 20
) RETURNS TABLE (
	"old_value" TEXT,
	"new_value" TEXT,
	"old_formula" TEXT,
	"new_formula" TEXT,
	"modified_by" TEXT,
	"modified_at" timestamp with time zone,
	"reason" TEXT,
	"db_user" TEXT
)
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'cell_history_wrapper';

CREATE FUNCTION "sheet_changes"(
	"sheet_name" TEXT,
	"limit" INT DEFAULT 50
) RETURNS TABLE (
	"entity_id" uuid,
	"col_name" TEXT,
	"old_value" TEXT,
	"new_value" TEXT,
	"modified_by" TEXT,
	"modified_at" timestamp with time zone,
	"old_formula" TEXT,
	"new_formula" TEXT,
	"reason" TEXT,
	"db_user" TEXT
)
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'sheet_changes_wrapper';

CREATE FUNCTION "definition_changes"(
	"sheet_name" TEXT,
	"limit" INT DEFAULT 50
) RETURNS TABLE (
	"object" TEXT,
	"object_name" TEXT,
	"action" TEXT,
	"old" jsonb,
	"new" jsonb,
	"reason" TEXT,
	"app_user" TEXT,
	"db_user" TEXT,
	"changed_at" timestamp with time zone
)
LANGUAGE c
AS 'MODULE_PATHNAME', 'definition_changes_wrapper';

CREATE FUNCTION "set_sheet_owner"(
	"sheet_name" TEXT,
	"role" TEXT
) RETURNS bool
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'set_sheet_owner_wrapper';

CREATE FUNCTION "require_reason"(
	"sheet_name" TEXT,
	"required" bool
) RETURNS bool
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'require_reason_wrapper';

CREATE FUNCTION "sheets_using"(
	"schema_name" TEXT,
	"table_name" TEXT
) RETURNS TABLE (
	"sheet" TEXT,
	"owner" TEXT,
	"columns" TEXT[]
)
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'sheets_using_wrapper';

CREATE FUNCTION "guard_installed"() RETURNS bool
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'guard_installed_wrapper';

CREATE FUNCTION "notices"(
	"include_seen" bool DEFAULT false
) RETURNS TABLE (
	"id" bigint,
	"sheet_name" TEXT,
	"owner" TEXT,
	"kind" TEXT,
	"message" TEXT,
	"caused_by" TEXT,
	"app_user" TEXT,
	"created_at" timestamp with time zone,
	"seen_at" timestamp with time zone
)
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'notices_wrapper';

CREATE FUNCTION "mark_seen"(
	"id" bigint DEFAULT NULL
) RETURNS bigint
LANGUAGE c
AS 'MODULE_PATHNAME', 'mark_seen_wrapper';

-- Distributions (with pg_prob): see design/pg_sheet/simulation.md
CREATE FUNCTION "_sim"(
	"op" TEXT,
	"d" TEXT,
	"runs" INT,
	"key" TEXT,
	"a" double precision,
	"b" double precision
) RETURNS double precision
IMMUTABLE PARALLEL SAFE
LANGUAGE c
AS 'MODULE_PATHNAME', '_sim_wrapper';

CREATE FUNCTION "set_simulation_runs"(
	"sheet_name" TEXT,
	"runs" INT,
	"reason" TEXT DEFAULT NULL
) RETURNS bool
LANGUAGE c
AS 'MODULE_PATHNAME', 'set_simulation_runs_wrapper';

CREATE FUNCTION "describe_cell"(
	"sheet_name" TEXT,
	"entity_id" uuid,
	"col_name" TEXT
) RETURNS jsonb
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'describe_cell_wrapper';

-- Frozen forecasts

-- Frozen forecasts: what each distribution cell said when a snapshot was
-- taken. See design/pg_sheet/simulation.md.
CREATE TABLE pgsheet._forecasts (
    snapshot_id uuid NOT NULL REFERENCES pgsheet._snapshots(id) ON DELETE CASCADE,
    sheet_name text NOT NULL,
    entity_id uuid NOT NULL,
    col_name text NOT NULL,
    recipe text NOT NULL,
    mean double precision,
    sd double precision,
    p5 double precision,
    p50 double precision,
    p95 double precision,
    PRIMARY KEY (snapshot_id, entity_id, col_name)
);

ALTER TABLE pgsheet._forecasts ENABLE ROW LEVEL SECURITY;
CREATE POLICY read ON pgsheet._forecasts FOR SELECT USING (true);
CREATE POLICY change ON pgsheet._forecasts FOR ALL
    USING (pgsheet.may_write_cells(sheet_name)) WITH CHECK (pgsheet.may_write_cells(sheet_name));
SELECT pg_catalog.pg_extension_config_dump('pgsheet._forecasts', '');
GRANT SELECT, INSERT, UPDATE, DELETE ON pgsheet._forecasts TO PUBLIC;

-- Models a sheet predicts with

-- The deployed pg_augur model each sheet last predicted with, to tell its
-- owners when another is deployed. See design/pg_sheet/simulation.md.
CREATE TABLE pgsheet._models_seen (
    sheet_name text NOT NULL REFERENCES pgsheet._sheets(name) ON DELETE CASCADE,
    project text NOT NULL,
    model_id bigint,
    PRIMARY KEY (sheet_name, project)
);

ALTER TABLE pgsheet._models_seen ENABLE ROW LEVEL SECURITY;
CREATE POLICY read ON pgsheet._models_seen FOR SELECT USING (true);
CREATE POLICY change ON pgsheet._models_seen FOR ALL
    USING (pgsheet.may_change(sheet_name)) WITH CHECK (pgsheet.may_change(sheet_name));
SELECT pg_catalog.pg_extension_config_dump('pgsheet._models_seen', '');
GRANT SELECT, INSERT, UPDATE, DELETE ON pgsheet._models_seen TO PUBLIC;

CREATE FUNCTION "check_models"() RETURNS bigint
STRICT SECURITY DEFINER
SET search_path TO pg_catalog, pg_temp
LANGUAGE c
AS 'MODULE_PATHNAME', 'check_models_wrapper';

-- Simulations

-- Simulations: the total of a distribution column, how sure it is and what
-- drives it. See design/pg_sheet/simulation.md.
CREATE TABLE pgsheet._simulations (
    name text PRIMARY KEY,
    sheet_name text NOT NULL REFERENCES pgsheet._sheets(name) ON DELETE CASCADE,
    definition jsonb NOT NULL,
    created_by text DEFAULT current_setting('app.user_id', true),
    created_at timestamptz NOT NULL DEFAULT now()
);

ALTER TABLE pgsheet._simulations ENABLE ROW LEVEL SECURITY;
CREATE POLICY read ON pgsheet._simulations FOR SELECT USING (true);
CREATE POLICY change ON pgsheet._simulations FOR ALL
    USING (pgsheet.may_change(sheet_name)) WITH CHECK (pgsheet.may_change(sheet_name));
CREATE TRIGGER record_change AFTER INSERT OR UPDATE OR DELETE ON pgsheet._simulations
    FOR EACH ROW EXECUTE FUNCTION pgsheet._record_definition('simulation');
SELECT pg_catalog.pg_extension_config_dump('pgsheet._simulations', '');
GRANT SELECT, INSERT, UPDATE, DELETE ON pgsheet._simulations TO PUBLIC;

CREATE FUNCTION "set_simulation"(
	"name" TEXT,
	"sheet_name" TEXT,
	"definition" jsonb,
	"reason" TEXT DEFAULT NULL
) RETURNS bool
LANGUAGE c
AS 'MODULE_PATHNAME', 'set_simulation_wrapper';

CREATE FUNCTION "drop_simulation"(
	"name" TEXT,
	"reason" TEXT DEFAULT NULL
) RETURNS bool
LANGUAGE c
AS 'MODULE_PATHNAME', 'drop_simulation_wrapper';

CREATE FUNCTION "list_simulations"() RETURNS TABLE (
	"name" TEXT,
	"sheet_name" TEXT,
	"definition" jsonb
)
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'list_simulations_wrapper';

CREATE FUNCTION "read_simulation"(
	"name" TEXT
) RETURNS jsonb
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'read_simulation_wrapper';


-- Filters

-- Saved filters: a named view of a sheet's rows. See design/pg_sheet/filters.md.
CREATE TABLE pgsheet._filters (
    name text PRIMARY KEY,
    sheet_name text NOT NULL REFERENCES pgsheet._sheets(name) ON DELETE CASCADE,
    definition jsonb NOT NULL,
    created_by text DEFAULT current_setting('app.user_id', true),
    created_at timestamptz NOT NULL DEFAULT now()
);

ALTER TABLE pgsheet._filters ENABLE ROW LEVEL SECURITY;
CREATE POLICY read ON pgsheet._filters FOR SELECT USING (true);
CREATE POLICY change ON pgsheet._filters FOR ALL
    USING (pgsheet.may_change(sheet_name)) WITH CHECK (pgsheet.may_change(sheet_name));
CREATE TRIGGER record_change AFTER INSERT OR UPDATE OR DELETE ON pgsheet._filters
    FOR EACH ROW EXECUTE FUNCTION pgsheet._record_definition('filter');
SELECT pg_catalog.pg_extension_config_dump('pgsheet._filters', '');
GRANT SELECT, INSERT, UPDATE, DELETE ON pgsheet._filters TO PUBLIC;

CREATE FUNCTION "filter_sql"(
	"sheet_name" TEXT,
	"filter" jsonb
) RETURNS TEXT
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'filter_sql_wrapper';

CREATE FUNCTION "filter_sql"(
	"sheet_name" TEXT,
	"filter_name" TEXT
) RETURNS TEXT
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'filter_sql_saved_wrapper';

CREATE FUNCTION "set_filter"(
	"name" TEXT,
	"sheet_name" TEXT,
	"definition" jsonb,
	"reason" TEXT DEFAULT NULL
) RETURNS bool
LANGUAGE c
AS 'MODULE_PATHNAME', 'set_filter_wrapper';

CREATE FUNCTION "drop_filter"(
	"name" TEXT,
	"reason" TEXT DEFAULT NULL
) RETURNS bool
LANGUAGE c
AS 'MODULE_PATHNAME', 'drop_filter_wrapper';

CREATE FUNCTION "list_filters"() RETURNS TABLE (
	"name" TEXT,
	"sheet_name" TEXT,
	"definition" jsonb
)
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'list_filters_wrapper';

CREATE FUNCTION "suggest_filters"(
	"sheet_name" TEXT,
	"col_name" TEXT
) RETURNS jsonb
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'suggest_filters_wrapper';

-- Models

-- Models: a column learned from others with pg_augur. See design/pg_sheet/models.md.
CREATE TABLE pgsheet._models (
    name text PRIMARY KEY,
    sheet_name text NOT NULL REFERENCES pgsheet._sheets(name) ON DELETE CASCADE,
    definition jsonb NOT NULL,
    -- What the last training gave: algorithm, metrics, pg_augur's run
    result jsonb,
    created_by text DEFAULT current_setting('app.user_id', true),
    created_at timestamptz NOT NULL DEFAULT now(),
    -- A training in pg_augur's worker: its job, who started it, when
    training jsonb,
    -- The sheet's formulas and named values when every stored prediction was
    -- last checked; NULL once they changed. See design/pg_sheet/models.md.
    scores_state text
);

ALTER TABLE pgsheet._models ENABLE ROW LEVEL SECURITY;
CREATE POLICY read ON pgsheet._models FOR SELECT USING (true);
CREATE POLICY change ON pgsheet._models FOR ALL
    USING (pgsheet.may_change(sheet_name)) WITH CHECK (pgsheet.may_change(sheet_name));
CREATE TRIGGER record_change AFTER INSERT OR UPDATE OR DELETE ON pgsheet._models
    FOR EACH ROW EXECUTE FUNCTION pgsheet._record_definition('model');
SELECT pg_catalog.pg_extension_config_dump('pgsheet._models', '');
GRANT SELECT, INSERT, UPDATE, DELETE ON pgsheet._models TO PUBLIC;

-- Whether a model gives class probabilities, tried on one row it learned from
CREATE FUNCTION pgsheet._gives_probabilities(project text, relation regclass) RETURNS boolean
LANGUAGE plpgsql AS $$
DECLARE
    one jsonb;
BEGIN
    EXECUTE format('SELECT to_jsonb(t) FROM %s t LIMIT 1', relation) INTO one;
    PERFORM pgaugur.predict_proba_row(project, one);
    RETURN one IS NOT NULL;
EXCEPTION WHEN OTHERS THEN
    RETURN false;
END
$$;

-- Which features a model uses, by SHAP; empty when pg_augur can't explain it
CREATE FUNCTION pgsheet._importance(project text, relation text) RETURNS jsonb
LANGUAGE plpgsql AS $$
DECLARE
    found jsonb;
BEGIN
    SELECT COALESCE(jsonb_agg(jsonb_build_object('feature', feature, 'mean_abs_shap', mean_abs_shap)), '[]')
    INTO found FROM pgaugur.shap_importance(project, relation, 200);
    RETURN found;
EXCEPTION WHEN OTHERS THEN
    RETURN '[]';
END
$$;

CREATE FUNCTION "set_model"(
	"name" TEXT,
	"sheet_name" TEXT,
	"definition" jsonb,
	"reason" TEXT DEFAULT NULL
) RETURNS bool
LANGUAGE c
AS 'MODULE_PATHNAME', 'set_model_wrapper';

CREATE FUNCTION "drop_model"(
	"name" TEXT,
	"reason" TEXT DEFAULT NULL
) RETURNS bool
LANGUAGE c
AS 'MODULE_PATHNAME', 'drop_model_wrapper';

CREATE FUNCTION "list_models"() RETURNS TABLE (
	"name" TEXT,
	"sheet_name" TEXT,
	"definition" jsonb
)
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'list_models_wrapper';

CREATE FUNCTION "train_model"(
	"name" TEXT,
	"reason" TEXT DEFAULT NULL,
	"background" bool DEFAULT NULL
) RETURNS jsonb
LANGUAGE c
AS 'MODULE_PATHNAME', 'train_model_wrapper';

CREATE FUNCTION "read_model"(
	"name" TEXT
) RETURNS jsonb
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'read_model_wrapper';

-- Models: predictions remembered and checked

-- What models predicted for rows not yet known, to check against what
-- happens. See design/pg_sheet/models.md.
CREATE TABLE pgsheet._predictions (
    model text NOT NULL REFERENCES pgsheet._models(name) ON DELETE CASCADE ON UPDATE CASCADE,
    row_id uuid NOT NULL,
    -- pg_augur's deployed model, the version
    model_id bigint NOT NULL,
    predicted text,
    number double precision,
    -- The values the model was given
    features jsonb,
    predicted_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (model, row_id, model_id)
);

-- Notices about a model already given, once per version and kind
CREATE TABLE pgsheet._model_watch (
    model text NOT NULL REFERENCES pgsheet._models(name) ON DELETE CASCADE ON UPDATE CASCADE,
    model_id bigint NOT NULL,
    kind text NOT NULL,
    told_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (model, model_id, kind)
);

ALTER TABLE pgsheet._predictions ENABLE ROW LEVEL SECURITY;
CREATE POLICY read ON pgsheet._predictions FOR SELECT USING (true);
CREATE POLICY change ON pgsheet._predictions FOR ALL
    USING (EXISTS (SELECT 1 FROM pgsheet._models m WHERE m.name = model AND pgsheet.may_change(m.sheet_name)))
    WITH CHECK (EXISTS (SELECT 1 FROM pgsheet._models m WHERE m.name = model AND pgsheet.may_change(m.sheet_name)));

-- Written only by watch_models(), as the extension's owner
ALTER TABLE pgsheet._model_watch ENABLE ROW LEVEL SECURITY;
CREATE POLICY read ON pgsheet._model_watch FOR SELECT USING (true);

SELECT pg_catalog.pg_extension_config_dump('pgsheet._predictions', '');
SELECT pg_catalog.pg_extension_config_dump('pgsheet._model_watch', '');
GRANT SELECT, INSERT, UPDATE, DELETE ON pgsheet._predictions TO PUBLIC;
GRANT SELECT ON pgsheet._model_watch TO PUBLIC;

-- Models on big sheets: predictions stored

-- Every row's prediction of a model's deployed version, stored at training and
-- by watch_models(); PREDICT reads it when the row's inputs are unchanged.
-- See design/pg_sheet/models.md, Big sheets.
CREATE TABLE IF NOT EXISTS pgsheet._scores (
    model text NOT NULL REFERENCES pgsheet._models(name) ON DELETE CASCADE ON UPDATE CASCADE,
    row_id uuid NOT NULL,
    -- pg_augur's deployed model, the version
    model_id bigint NOT NULL,
    -- md5 of the features as PREDICT gives them
    inputs text NOT NULL,
    prediction jsonb,
    probabilities double precision[],
    PRIMARY KEY (model, row_id),
    -- The source row's version (xmin:ctid) the prediction was made for
    rowver text
);

ALTER TABLE pgsheet._scores ENABLE ROW LEVEL SECURITY;
CREATE POLICY read ON pgsheet._scores FOR SELECT USING (true);
CREATE POLICY change ON pgsheet._scores FOR ALL
    USING (EXISTS (SELECT 1 FROM pgsheet._models m WHERE m.name = model AND pgsheet.may_change(m.sheet_name)))
    WITH CHECK (EXISTS (SELECT 1 FROM pgsheet._models m WHERE m.name = model AND pgsheet.may_change(m.sheet_name)));
GRANT SELECT, INSERT, UPDATE, DELETE ON pgsheet._scores TO PUBLIC;

-- A model's prediction for a row: the stored one when it is of the deployed
-- version and was made from the same inputs, otherwise pg_augur's. STABLE, so
-- a query that does not use the column does not compute it.
CREATE FUNCTION pgsheet._predicted(p_model text, p_row uuid, p_version bigint, p_features jsonb)
RETURNS jsonb LANGUAGE plpgsql STABLE AS $$
DECLARE
    stored jsonb;
BEGIN
    IF p_row IS NOT NULL AND p_version IS NOT NULL THEN
        SELECT s.prediction INTO stored FROM pgsheet._scores s
        WHERE s.model = p_model AND s.row_id = p_row AND s.model_id = p_version
          AND s.inputs = md5(p_features::text);
        IF FOUND THEN
            RETURN stored;
        END IF;
    END IF;
    RETURN (pgaugur.predict_row(p_model, p_features))::jsonb -> 'prediction';
END
$$;

-- Runs a statement that counts rows and returns the count; -1, with a
-- warning, when it fails, so that a training or watch_models goes on without
-- stored predictions rather than failing.
CREATE FUNCTION pgsheet._count_or_warn(statement text) RETURNS bigint
LANGUAGE plpgsql AS $$
DECLARE
    n bigint;
BEGIN
    EXECUTE statement INTO n;
    RETURN n;
EXCEPTION WHEN OTHERS THEN
    RAISE WARNING 'pg_sheet: predictions not stored: %', SQLERRM;
    RETURN -1;
END
$$;

-- An edited cell changes its row's features: the row's stored predictions go
CREATE FUNCTION pgsheet._cell_unscored() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    DELETE FROM pgsheet._scores
    WHERE row_id = CASE WHEN TG_OP = 'DELETE' THEN OLD.entity_id ELSE NEW.entity_id END;
    RETURN NULL;
END
$$;

-- The same for class probabilities
CREATE FUNCTION pgsheet._predicted_proba(p_model text, p_row uuid, p_version bigint, p_features jsonb)
RETURNS double precision[] LANGUAGE plpgsql STABLE AS $$
DECLARE
    stored double precision[];
BEGIN
    IF p_row IS NOT NULL AND p_version IS NOT NULL THEN
        SELECT s.probabilities INTO stored FROM pgsheet._scores s
        WHERE s.model = p_model AND s.row_id = p_row AND s.model_id = p_version
          AND s.inputs = md5(p_features::text) AND s.probabilities IS NOT NULL;
        IF FOUND THEN
            RETURN stored;
        END IF;
    END IF;
    RETURN pgaugur.predict_proba_row(p_model, p_features);
END
$$;

CREATE FUNCTION "watch_models"() RETURNS jsonb
STRICT
SECURITY DEFINER
SET search_path TO pg_catalog, pg_temp
LANGUAGE c
AS 'MODULE_PATHNAME', 'watch_models_wrapper';

-- Edited cells drop their rows' stored predictions
DO $unscored$
DECLARE
    sheet text;
    overlay regclass;
BEGIN
    FOR sheet IN SELECT name FROM pgsheet._sheets ORDER BY name LOOP
        overlay := to_regclass(format('pgsheet.%I', '_overlay_' || sheet));
        IF overlay IS NOT NULL THEN
            EXECUTE format(
                'CREATE TRIGGER unscored AFTER INSERT OR UPDATE OR DELETE ON %s
                 FOR EACH ROW EXECUTE FUNCTION pgsheet._cell_unscored()', overlay);
        END IF;
    END LOOP;
END
$unscored$;
