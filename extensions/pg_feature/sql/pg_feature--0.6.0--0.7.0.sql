-- pg_feature 0.6.0 -> 0.7.0
-- Derived columns and derived entities (design: derived-entities.md):
--   add_derived_column / list_derived_columns / remove_derived_column add a
--   virtual generated column to a table, recorded in pgft.derived_columns
--   add_derived_entity / list_derived_entities / remove_derived_entity make a
--   key computed from a table's columns a parent table (a view of its
--   distinct values) with a relationship to the table, recorded in
--   pgft.derived_entities
--   suggest(table, sample_rows) proposes derived columns and entities from a
--   sample, with evidence; nothing is applied

CREATE TABLE IF NOT EXISTS pgft.derived_columns (
    id SERIAL PRIMARY KEY,
    schema_name TEXT NOT NULL,
    table_name TEXT NOT NULL,
    column_name TEXT NOT NULL,
    expression TEXT NOT NULL,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE(schema_name, table_name, column_name)
);

CREATE TABLE IF NOT EXISTS pgft.derived_entities (
    id SERIAL PRIMARY KEY,
    entity_schema TEXT NOT NULL,
    entity_name TEXT NOT NULL,
    source_schema TEXT NOT NULL,
    source_table TEXT NOT NULL,
    key_column TEXT NOT NULL,
    -- NULL: an existing column is the key
    key_expression TEXT,
    -- the key column was created for this entity (and goes with it)
    owns_column BOOLEAN NOT NULL,
    index_name TEXT,
    relationship_id INT,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE(entity_schema, entity_name)
);

CREATE  FUNCTION "add_derived_column"(
	"table_name" TEXT, /* &str */
	"column_name" TEXT, /* &str */
	"expression" TEXT /* &str */
) RETURNS bigint /* i64 */
STRICT
LANGUAGE c /* Rust */
AS 'MODULE_PATHNAME', 'add_derived_column_wrapper';

CREATE  FUNCTION "list_derived_columns"() RETURNS TABLE (
	"id" bigint,  /* i64 */
	"schema_name" TEXT,  /* alloc::string::String */
	"table_name" TEXT,  /* alloc::string::String */
	"column_name" TEXT,  /* alloc::string::String */
	"expression" TEXT  /* alloc::string::String */
)
STRICT
LANGUAGE c /* Rust */
AS 'MODULE_PATHNAME', 'list_derived_columns_wrapper';

CREATE  FUNCTION "remove_derived_column"(
	"table_name" TEXT, /* &str */
	"column_name" TEXT /* &str */
) RETURNS bool /* bool */
STRICT
LANGUAGE c /* Rust */
AS 'MODULE_PATHNAME', 'remove_derived_column_wrapper';

CREATE  FUNCTION "add_derived_entity"(
	"entity" TEXT, /* &str */
	"source_table" TEXT, /* &str */
	"key_columns" TEXT[] DEFAULT NULL, /* core::option::Option<alloc::vec::Vec<alloc::string::String>> */
	"key_expression" TEXT DEFAULT NULL, /* core::option::Option<&str> */
	"key_column" TEXT DEFAULT NULL, /* core::option::Option<&str> */
	"index" bool DEFAULT false, /* bool */
	"relationship_name" TEXT DEFAULT NULL /* core::option::Option<&str> */
) RETURNS bigint /* i64 */
LANGUAGE c /* Rust */
AS 'MODULE_PATHNAME', 'add_derived_entity_wrapper';

CREATE  FUNCTION "list_derived_entities"() RETURNS TABLE (
	"id" bigint,  /* i64 */
	"entity_schema" TEXT,  /* alloc::string::String */
	"entity_name" TEXT,  /* alloc::string::String */
	"source_schema" TEXT,  /* alloc::string::String */
	"source_table" TEXT,  /* alloc::string::String */
	"key_column" TEXT,  /* alloc::string::String */
	"key_expression" TEXT,  /* core::option::Option<alloc::string::String> */
	"owns_column" bool,  /* bool */
	"index_name" TEXT  /* core::option::Option<alloc::string::String> */
)
STRICT
LANGUAGE c /* Rust */
AS 'MODULE_PATHNAME', 'list_derived_entities_wrapper';

CREATE  FUNCTION "remove_derived_entity"(
	"entity" TEXT /* &str */
) RETURNS bool /* bool */
STRICT
LANGUAGE c /* Rust */
AS 'MODULE_PATHNAME', 'remove_derived_entity_wrapper';

CREATE  FUNCTION "suggest"(
	"table_name" TEXT, /* &str */
	"sample_rows" INT DEFAULT 200000 /* i32 */
) RETURNS TABLE (
	"kind" TEXT,  /* alloc::string::String */
	"column_name" TEXT,  /* alloc::string::String */
	"definition" TEXT,  /* alloc::string::String */
	"score" double precision,  /* f64 */
	"evidence" jsonb  /* pgrx::datum::json::JsonB */
)
STRICT
LANGUAGE c /* Rust */
AS 'MODULE_PATHNAME', 'suggest_wrapper';
