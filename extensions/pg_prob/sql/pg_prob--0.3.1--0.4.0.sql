-- pg_prob 0.3.1 -> 0.4.0
-- shared(id, dist): one draw per run, wherever the input appears.
-- SUM, MIN, MAX and AVG over dist build one flat node from rows collected in
-- memory. They nested one node per row, and past about 50 rows the result
-- could no longer be read (CBOR recursion limit).
-- correlate(id, dists, correlations): correlated inputs (Gaussian copula)
-- that arithmetic carries. joint_samples: runs of several dists drawn
-- together. covariance / correlation now draw both dists in the same run
-- (Rust only: same signatures).
-- inputs(dist): the distinct uncertain inputs of a tree, with uses and
-- independent draws per run (finds inputs written twice without shared).

CREATE FUNCTION "shared"(
	"id" TEXT,
	"dist" Dist
) RETURNS Dist
IMMUTABLE STRICT PARALLEL SAFE
LANGUAGE c
AS 'MODULE_PATHNAME', 'shared_wrapper';

CREATE FUNCTION "dist_rows_acc"(
	"state" internal,
	"value" Dist
) RETURNS internal
IMMUTABLE PARALLEL SAFE
LANGUAGE c
AS 'MODULE_PATHNAME', 'dist_rows_acc_wrapper';

CREATE FUNCTION "dist_rows_sum"("state" internal) RETURNS Dist
IMMUTABLE PARALLEL SAFE LANGUAGE c AS 'MODULE_PATHNAME', 'dist_rows_sum_wrapper';
CREATE FUNCTION "dist_rows_min"("state" internal) RETURNS Dist
IMMUTABLE PARALLEL SAFE LANGUAGE c AS 'MODULE_PATHNAME', 'dist_rows_min_wrapper';
CREATE FUNCTION "dist_rows_max"("state" internal) RETURNS Dist
IMMUTABLE PARALLEL SAFE LANGUAGE c AS 'MODULE_PATHNAME', 'dist_rows_max_wrapper';
CREATE FUNCTION "dist_rows_avg"("state" internal) RETURNS Dist
IMMUTABLE PARALLEL SAFE LANGUAGE c AS 'MODULE_PATHNAME', 'dist_rows_avg_wrapper';

DROP AGGREGATE @extschema@.sum(@extschema@.dist);
DROP AGGREGATE @extschema@.min(@extschema@.dist);
DROP AGGREGATE @extschema@.max(@extschema@.dist);
DROP AGGREGATE @extschema@.avg(@extschema@.dist);

CREATE AGGREGATE @extschema@.sum(@extschema@.dist) (
    SFUNC = @extschema@.dist_rows_acc,
    STYPE = internal,
    FINALFUNC = @extschema@.dist_rows_sum
);
CREATE AGGREGATE @extschema@.min(@extschema@.dist) (
    SFUNC = @extschema@.dist_rows_acc,
    STYPE = internal,
    FINALFUNC = @extschema@.dist_rows_min
);
CREATE AGGREGATE @extschema@.max(@extschema@.dist) (
    SFUNC = @extschema@.dist_rows_acc,
    STYPE = internal,
    FINALFUNC = @extschema@.dist_rows_max
);
CREATE AGGREGATE @extschema@.avg(@extschema@.dist) (
    SFUNC = @extschema@.dist_rows_acc,
    STYPE = internal,
    FINALFUNC = @extschema@.dist_rows_avg
);

CREATE FUNCTION "correlate"(
	"id" TEXT,
	"dists" Dist[],
	"correlations" double precision[]
) RETURNS Dist[]
IMMUTABLE STRICT PARALLEL SAFE
LANGUAGE c
AS 'MODULE_PATHNAME', 'correlate_wrapper';

CREATE FUNCTION "joint_samples"(
	"dists" Dist[],
	"n" INT DEFAULT 1000,
	"seed" bigint DEFAULT NULL
) RETURNS TABLE (
	"sample_idx" INT,
	"values" double precision[]
)
VOLATILE PARALLEL SAFE
LANGUAGE c
AS 'MODULE_PATHNAME', 'joint_samples_wrapper';

CREATE FUNCTION "inputs"(
	"dist" Dist
) RETURNS TABLE (
	"kind" TEXT,
	"params" jsonb,
	"shared_id" TEXT,
	"correlated" TEXT,
	"uses" INT,
	"draws" INT
)
IMMUTABLE STRICT PARALLEL SAFE
LANGUAGE c
AS 'MODULE_PATHNAME', 'inputs_wrapper';
