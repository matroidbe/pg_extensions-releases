-- Models written in the model language (design/pg_ortools/model.md).
--
-- Their queries run with the rights of whoever solves them, so only the owner of
-- a name may add a version to it: anyone else could make the next caller run SQL
-- of their choosing.
--
-- A replan (how a plan may react to change) is stored the same way, beside the
-- model it is for.
CREATE TABLE pgortools.models (
    name TEXT PRIMARY KEY,
    replans TEXT REFERENCES pgortools.models(name) ON DELETE CASCADE,
    owner REGROLE NOT NULL DEFAULT quote_ident(current_user)::regrole,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE pgortools.model_versions (
    id BIGSERIAL PRIMARY KEY,
    model TEXT NOT NULL REFERENCES pgortools.models(name) ON DELETE CASCADE,
    version INTEGER NOT NULL,
    source TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (model, version)
);

-- One row per solve. `version_id` is null for a model solved from its text.
CREATE TABLE pgortools.model_solutions (
    id BIGSERIAL PRIMARY KEY,
    version_id BIGINT REFERENCES pgortools.model_versions(id) ON DELETE CASCADE,
    -- For a proposal: the replan, and the plan it was computed from.
    replan_id BIGINT REFERENCES pgortools.model_versions(id) ON DELETE CASCADE,
    based_on JSONB,
    params JSONB NOT NULL,
    -- Null until a background solve is done. Until then `pending` holds the model
    -- it solves: filled with the rows its owner could see, so the worker, which
    -- may see everything, never runs a query of a model.
    result JSONB,
    pending JSONB,
    job_id BIGINT,
    solved_by REGROLE NOT NULL DEFAULT quote_ident(current_user)::regrole,
    solved_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

ALTER TABLE pgortools.models ENABLE ROW LEVEL SECURITY;
ALTER TABLE pgortools.model_versions ENABLE ROW LEVEL SECURITY;
ALTER TABLE pgortools.model_solutions ENABLE ROW LEVEL SECURITY;

CREATE POLICY read ON pgortools.models FOR SELECT USING (true);
CREATE POLICY create_own ON pgortools.models FOR INSERT
    WITH CHECK (owner = quote_ident(current_user)::regrole);
CREATE POLICY drop_own ON pgortools.models FOR DELETE
    USING (pg_has_role(owner, 'member'));

CREATE POLICY read ON pgortools.model_versions FOR SELECT USING (true);
CREATE POLICY create_own ON pgortools.model_versions FOR INSERT
    WITH CHECK (EXISTS (SELECT 1 FROM pgortools.models m
                        WHERE m.name = model AND pg_has_role(m.owner, 'member')));

-- A plan holds data its reader may not see in the tables themselves.
CREATE POLICY own ON pgortools.model_solutions
    USING (pg_has_role(solved_by, 'member'))
    WITH CHECK (solved_by = quote_ident(current_user)::regrole);

-- pg_dump writes the models; solutions can be computed again.
SELECT pg_catalog.pg_extension_config_dump('pgortools.models', '');
SELECT pg_catalog.pg_extension_config_dump('pgortools.model_versions', '');
SELECT pg_catalog.pg_extension_config_dump('pgortools.model_versions_id_seq', '');
