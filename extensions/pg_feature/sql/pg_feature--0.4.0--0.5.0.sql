-- pg_feature 0.4.0 -> 0.5.0
-- New registries: pinned interesting values (set/list/remove_interesting_values),
-- spatial relationships (add/list/remove_spatial_relationship).
-- synthesize_features gains, appended so positional calls keep working:
--   max_interesting_values, where_primitives  (conditional aggregations)
--   window_ratios                             (short/long window ratios)
--   prune                                     (drop constant/duplicate features)
--   ignore_columns                            (columns no primitive reads)
--   agg_trans_primitives                      (transforms of child columns, aggregated)
--   parents                                   (features of the tables the target references)
--   novelty_columns, deviations               (first-time-seen counts, deviation from history)
--   same_columns                              (spatial aggregations over rows sharing a value)
-- set_time_index gains known_after (how long after its time a row becomes known);
-- list_time_indexes returns it.

CREATE TABLE IF NOT EXISTS pgft.interesting_values (
    id SERIAL PRIMARY KEY,
    schema_name TEXT NOT NULL,
    table_name TEXT NOT NULL,
    column_name TEXT NOT NULL,
    pinned_values TEXT[] NOT NULL,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE(schema_name, table_name, column_name)
);

CREATE TABLE IF NOT EXISTS pgft.spatial_relationships (
    id SERIAL PRIMARY KEY,
    table_schema TEXT NOT NULL,
    table_name TEXT NOT NULL,
    column_name TEXT NOT NULL,
    other_schema TEXT NOT NULL,
    other_table TEXT NOT NULL,
    other_column TEXT NOT NULL,
    radius DOUBLE PRECISION NOT NULL,
    relationship_name TEXT,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE(table_schema, table_name, column_name, other_schema, other_table, other_column, radius)
);

ALTER TABLE pgft.time_indexes ADD COLUMN IF NOT EXISTS known_after INTERVAL;

DROP FUNCTION "set_time_index"(TEXT, TEXT);
DROP FUNCTION "list_time_indexes"();
DROP FUNCTION "synthesize_features"(TEXT, TEXT, TEXT, timestamp with time zone, TEXT, TEXT, TEXT, TEXT[], TEXT[], TEXT[], TEXT[], INT, TEXT, TEXT);

CREATE  FUNCTION "set_time_index"(
	"table_name" TEXT, /* &str */
	"time_column" TEXT, /* &str */
	"known_after" interval DEFAULT NULL /* core::option::Option<pgrx::datum::interval::Interval> */
) RETURNS bigint /* i64 */
LANGUAGE c /* Rust */
AS 'MODULE_PATHNAME', 'set_time_index_wrapper';

CREATE  FUNCTION "list_time_indexes"() RETURNS TABLE (
	"id" bigint,  /* i64 */
	"schema_name" TEXT,  /* alloc::string::String */
	"table_name" TEXT,  /* alloc::string::String */
	"time_column" TEXT,  /* alloc::string::String */
	"known_after" TEXT  /* core::option::Option<alloc::string::String> */
)
STRICT
LANGUAGE c /* Rust */
AS 'MODULE_PATHNAME', 'list_time_indexes_wrapper';

CREATE  FUNCTION "synthesize_features"(
	"project_name" TEXT, /* &str */
	"target_table" TEXT, /* &str */
	"target_id" TEXT, /* &str */
	"cutoff_time" timestamp with time zone DEFAULT NULL, /* core::option::Option<pgrx::datum::time_stamp_with_timezone::TimestampWithTimeZone> */
	"cutoff_times_table" TEXT DEFAULT NULL, /* core::option::Option<&str> */
	"cutoff_time_column" TEXT DEFAULT 'cutoff_time', /* core::option::Option<&str> */
	"cutoff_interval" TEXT DEFAULT NULL, /* core::option::Option<&str> */
	"windows" TEXT[] DEFAULT NULL, /* core::option::Option<alloc::vec::Vec<alloc::string::String>> */
	"tables" TEXT[] DEFAULT NULL, /* core::option::Option<alloc::vec::Vec<alloc::string::String>> */
	"agg_primitives" TEXT[] DEFAULT NULL, /* core::option::Option<alloc::vec::Vec<alloc::string::String>> */
	"trans_primitives" TEXT[] DEFAULT NULL, /* core::option::Option<alloc::vec::Vec<alloc::string::String>> */
	"max_depth" INT DEFAULT NULL, /* core::option::Option<i32> */
	"output_name" TEXT DEFAULT NULL, /* core::option::Option<&str> */
	"if_exists" TEXT DEFAULT 'error', /* core::option::Option<&str> */
	"max_interesting_values" INT DEFAULT 0, /* core::option::Option<i32> */
	"where_primitives" TEXT[] DEFAULT NULL, /* core::option::Option<alloc::vec::Vec<alloc::string::String>> */
	"window_ratios" bool DEFAULT false, /* core::option::Option<bool> */
	"prune" bool DEFAULT false, /* core::option::Option<bool> */
	"ignore_columns" TEXT[] DEFAULT NULL, /* core::option::Option<alloc::vec::Vec<alloc::string::String>> */
	"agg_trans_primitives" TEXT[] DEFAULT NULL, /* core::option::Option<alloc::vec::Vec<alloc::string::String>> */
	"parents" bool DEFAULT false, /* core::option::Option<bool> */
	"novelty_columns" TEXT[] DEFAULT NULL, /* core::option::Option<alloc::vec::Vec<alloc::string::String>> */
	"deviations" bool DEFAULT false, /* core::option::Option<bool> */
	"same_columns" TEXT[] DEFAULT NULL /* core::option::Option<alloc::vec::Vec<alloc::string::String>> */
) RETURNS TABLE (
	"project_name" TEXT,  /* alloc::string::String */
	"feature_count" INT,  /* i32 */
	"row_count" bigint,  /* i64 */
	"output_name" TEXT  /* alloc::string::String */
)
LANGUAGE c /* Rust */
AS 'MODULE_PATHNAME', 'synthesize_features_wrapper';

CREATE  FUNCTION "set_interesting_values"(
	"table_name" TEXT, /* &str */
	"column_name" TEXT, /* &str */
	"pinned_values" TEXT[] /* alloc::vec::Vec<core::option::Option<alloc::string::String>> */
) RETURNS bigint /* i64 */
LANGUAGE c /* Rust */
AS 'MODULE_PATHNAME', 'set_interesting_values_wrapper';

CREATE  FUNCTION "list_interesting_values"() RETURNS TABLE (
	"id" bigint,  /* i64 */
	"schema_name" TEXT,  /* alloc::string::String */
	"table_name" TEXT,  /* alloc::string::String */
	"column_name" TEXT,  /* alloc::string::String */
	"pinned_values" TEXT[]  /* alloc::vec::Vec<alloc::string::String> */
)
STRICT
LANGUAGE c /* Rust */
AS 'MODULE_PATHNAME', 'list_interesting_values_wrapper';

CREATE  FUNCTION "remove_interesting_values"(
	"table_name" TEXT, /* &str */
	"column_name" TEXT /* &str */
) RETURNS bool /* bool */
STRICT
LANGUAGE c /* Rust */
AS 'MODULE_PATHNAME', 'remove_interesting_values_wrapper';

CREATE  FUNCTION "add_spatial_relationship"(
	"table_name" TEXT, /* &str */
	"column_name" TEXT, /* &str */
	"other_table" TEXT, /* &str */
	"other_column" TEXT, /* &str */
	"radius" double precision, /* f64 */
	"relationship_name" TEXT DEFAULT NULL /* core::option::Option<&str> */
) RETURNS bigint /* i64 */
LANGUAGE c /* Rust */
AS 'MODULE_PATHNAME', 'add_spatial_relationship_wrapper';

CREATE  FUNCTION "list_spatial_relationships"() RETURNS TABLE (
	"id" bigint,  /* i64 */
	"table_schema" TEXT,  /* alloc::string::String */
	"table_name" TEXT,  /* alloc::string::String */
	"column_name" TEXT,  /* alloc::string::String */
	"other_schema" TEXT,  /* alloc::string::String */
	"other_table" TEXT,  /* alloc::string::String */
	"other_column" TEXT,  /* alloc::string::String */
	"radius" double precision,  /* f64 */
	"relationship_name" TEXT  /* core::option::Option<alloc::string::String> */
)
STRICT
LANGUAGE c /* Rust */
AS 'MODULE_PATHNAME', 'list_spatial_relationships_wrapper';

CREATE  FUNCTION "remove_spatial_relationship"(
	"relationship_id" bigint /* i64 */
) RETURNS bool /* bool */
STRICT
LANGUAGE c /* Rust */
AS 'MODULE_PATHNAME', 'remove_spatial_relationship_wrapper';

