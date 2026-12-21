# pg_feature - Automated Feature Engineering

Deep Feature Synthesis (DFS) as pure SQL. Automated feature engineering directly in PostgreSQL without Python dependencies.

## Installation

Needs PostgreSQL 18 or later (from 0.5.0).

```bash
cargo pgrx install --release
```

## Schema

`pgft`

## SQL API

### set_time_index

Register a time index for a table to enable cutoff time filtering for ML.

```sql
SELECT pgft.set_time_index('orders', 'created_at');
```

**Parameters:**
- `table_name TEXT` - Table name (schema.table or just table)
- `time_column TEXT` - Column containing timestamp
- `known_after INTERVAL` (default none) - how long after its time a row becomes known: it feeds
  features only at cutoffs at least that much later. Windows and `time_since` still measure from
  the row's time, and the table's own rows still get a feature row at their time.

```sql
-- sales are registered the day after: a sale on 3 March sees sales up to 2 March
SELECT pgft.set_time_index('sales', 'sold_on', known_after => '1 day');
```

**Returns:** `BIGINT` - Time index ID

### list_time_indexes

List all registered time indexes.

```sql
SELECT * FROM pgft.list_time_indexes();
```

**Returns:** `TABLE (id BIGINT, schema_name TEXT, table_name TEXT, time_column TEXT)`

### remove_time_index

Remove a time index for a table.

```sql
SELECT pgft.remove_time_index('orders');
```

**Parameters:**
- `table_name TEXT` - Table name

**Returns:** `BOOLEAN` - True if removed

### discover_time_indexes

Auto-discover time indexes: timestamp or date columns with a common time column name, one per table.
Preference order: `created_at`, `occurred_at`, `event_time`, `event_timestamp`, `transaction_time`,
`order_date`, `purchase_date`, `timestamp`, `datetime`, `date`, `time`, and `updated_at` last (it moves
when a row changes). Tables that already have a time index are skipped.

```sql
SELECT pgft.discover_time_indexes('public');
```

**Parameters:**
- `schema_name TEXT DEFAULT 'public'` - Schema to scan

**Returns:** `INTEGER` - Number of time indexes registered

### add_relationship

Add a relationship between two tables for feature synthesis.

```sql
SELECT pgft.add_relationship('customers', 'id', 'orders', 'customer_id', 'customer_orders');
```

**Parameters:**
- `parent_table TEXT` - Parent table (one side)
- `parent_column TEXT` - Parent key column
- `child_table TEXT` - Child table (many side)
- `child_column TEXT` - Foreign key column
- `relationship_name TEXT DEFAULT NULL` - Optional name

**Returns:** `BIGINT` - Relationship ID

### list_relationships

List all registered relationships.

```sql
SELECT * FROM pgft.list_relationships();
```

**Returns:** `TABLE (id, parent_schema, parent_table, parent_column, child_schema, child_table, child_column, relationship_name)`

### remove_relationship

Remove a relationship by ID.

```sql
SELECT pgft.remove_relationship(1);
```

**Parameters:**
- `relationship_id BIGINT` - Relationship ID

**Returns:** `BOOLEAN` - True if removed

### discover_relationships

Auto-discover relationships from the foreign keys of tables in `schema_name` (the referenced table may
be in any schema). Composite foreign keys are skipped: a relationship joins on one column.

```sql
SELECT pgft.discover_relationships('public');
```

**Parameters:**
- `schema_name TEXT DEFAULT 'public'` - Schema to scan

**Returns:** `INTEGER` - Number of new relationships registered

### add_spatial_relationship

Relate each row of a table to the rows of another table within a radius, through PostGIS
`geometry`/`geography` columns. Used by `synthesize_features` when `table_name` is the target
(see [Geographic features](#geographic-features)).

```sql
SELECT pgft.add_spatial_relationship('orders', 'location', 'stores', 'location', 1000);
SELECT pgft.add_spatial_relationship('orders', 'location', 'regions', 'boundary', 0);  -- the region it is in
```

**Parameters:**
- `table_name TEXT`, `column_name TEXT` - The table (usually a target) and its geo column
- `other_table TEXT`, `other_column TEXT` - The table whose nearby rows are aggregated, and its geo column
- `radius DOUBLE PRECISION` - Meters, `>= 0`; 0 means touching or containing
- `relationship_name TEXT DEFAULT NULL` - Optional name

**Returns:** `BIGINT` - Spatial relationship ID (registering the same one again keeps it)

### list_spatial_relationships / remove_spatial_relationship

```sql
SELECT * FROM pgft.list_spatial_relationships();
SELECT pgft.remove_spatial_relationship(1);
```

### add_derived_column

Add a computed column to a table: a PostgreSQL 18 virtual generated column.
It takes no storage and causes no table rewrite, and new rows get it too, so
training and live scoring see the same value. Useful for a part of a
structured string, or a "days since" anchor that becomes a key part (see
[suggest](#suggest)).

```sql
SELECT pgft.add_derived_column('tx', 'browser_name',
    $$NULLIF(btrim(regexp_replace(browser, '[0-9]+(\.[0-9]+)+.*$', '')), '')$$);
SELECT pgft.add_derived_column('tx', 'd1_anchor',
    $$floor(extract(epoch from (ts - timestamptz '1970-01-01 00:00:00+00')) / 86400) - d1$$);
```

**Parameters:**
- `table_name TEXT` - The table (not a view)
- `column_name TEXT` - The new column
- `expression TEXT` - An **immutable** expression over the table's columns
  (PostgreSQL's rule for generated columns: `concat_ws`, `to_char` and
  `extract(... from timestamptz)` are not immutable; `||`, `split_part`,
  `substring` and `regexp_replace` are). It can't reference another
  generated column.

**Returns:** `BIGINT` - Derived column ID

`list_derived_columns()` lists them. `remove_derived_column(table, column)`
drops one, and refuses while a derived entity uses it as its key.

### add_derived_entity

Make an entity that no table declares out of a key computed from a table's
columns. It creates a view with one row per key value and a relationship
from that view to the table, so `synthesize_features` aggregates per entity
like it does for any parent table: windows, deviations, novelty and parent
features. On IEEE-CIS, for example, the client is card1 + addr1 + the day
the account opened.

```sql
SELECT pgft.add_derived_entity('client', 'tx',
    key_columns := ARRAY['card1', 'addr1', 'd1_anchor'], index := true);
-- tx.client_key = card1 || '|' || addr1 || '|' || <d1_anchor's expression>; view client
```

**Parameters:**
- `entity TEXT` - Name of the entity view (created in the source's schema unless qualified)
- `source_table TEXT` - The table whose rows belong to the entities
- `key_columns TEXT[] DEFAULT NULL` - A composite key: parts joined by `|`, a NULL part as an
  empty string, NULL when every part is NULL. Derived columns are inlined.
- `key_expression TEXT DEFAULT NULL` - Or any immutable expression over the source's columns
- `key_column TEXT DEFAULT NULL` - Name of the key column to create (default `<entity>_key`);
  given alone, an existing column to use as the key
- `index BOOLEAN DEFAULT false` - Create an index on (key expression, time index column). The
  Postgres engine reads it for per-entity aggregation. Without it, a NOTICE gives the
  `CREATE INDEX` statement
- `relationship_name TEXT DEFAULT NULL` - Default `<entity>_<source>`

**Returns:** `BIGINT` - The relationship ID

`list_derived_entities()` lists them. `remove_derived_entity(entity)` drops
the view, the relationship and the index, plus the key column if the entity
created it.

### suggest

Propose derived columns and derived entities for a table, from a sample,
each with the evidence behind it. Nothing is applied: `definition` is SQL to
review and run.

```sql
SELECT kind, column_name, definition, evidence FROM pgft.suggest('tx');
```

| kind | What it found | definition |
|------|---------------|------------|
| `composite_key` | A set of columns that groups rows into entities: the other columns are consistent within groups, beyond what splitting groups gives by chance | `add_derived_entity(... key_columns := ...)`, after any anchor columns |
| `time_anchor` | A number counting days since a per-entity event (`day(time) - value` stays constant within an entity). Needs a time index | `add_derived_column(... '<col>_anchor' ...)` |
| `composite_string` | A string column whose parts are other columns' values (a key built by concatenation) | `add_derived_entity(... key_column := ...)` |
| `split` | A separator in most values, with a consistent number of parts | one column per useful part |
| `version` | Values with a version number (`chrome 63.0`) | name and version columns |
| `prefix` | A leading word with few distinct values (`SM-G9650 Build/...` → `SM`) | the prefix column |
| `email`, `url` | Email addresses, URLs | the domain, the host |

**Parameters:**
- `table_name TEXT` - The table
- `sample_rows INT DEFAULT 200000` - Rows read for the key search (sampled by the hash of the
  best key column, so its groups stay whole); string profiling reads 20,000 random rows

**Returns:** `TABLE(kind TEXT, column_name TEXT, definition TEXT, score DOUBLE PRECISION, evidence JSONB)`

On IEEE-CIS (590k rows, 432 columns) it takes about 35 s. It proposes card1 +
two D-column anchors as the client key, finds the D columns that count days
since an event, recognizes a hand-built concatenated key, and proposes
browser/OS name and version, device brand and email provider columns.

### synthesize_features

Main entry point for automated feature engineering using Deep Feature Synthesis.

```sql
-- Basic usage with single cutoff
SELECT * FROM pgft.synthesize_features(
    'customer_features',
    'customers',
    'id',
    cutoff_time => '2024-01-01'::timestamptz,
    agg_primitives => ARRAY['sum', 'mean', 'count'],
    max_depth => 2
);

-- Advanced: auto-generate cutoffs with rolling windows for ML training
SELECT * FROM pgft.synthesize_features(
    project_name := 'churn_model',
    target_table := 'public.customers',
    target_id := 'customer_id',
    cutoff_interval := '1 month',  -- Auto-generate monthly cutoffs
    windows := ARRAY['30 days', '90 days', '365 days'],  -- Rolling windows
    max_depth := 2,
    output_name := 'public.churn_features'
);
-- Creates:
--   churn_features (table) - rebuild with CALL pgft.build_matrix('churn_model')
--   churn_features_train (view) - excludes cutoff_time, ML ready
--   churn_features_live (view) - uses now() as cutoff for inference
```

**Parameters:**
- `project_name TEXT` - Project identifier
- `target_table TEXT` - Entity table to generate features for
- `target_id TEXT` - Primary key column
- `cutoff_time TIMESTAMPTZ DEFAULT NULL` - Single cutoff time
- `cutoff_times_table TEXT DEFAULT NULL` - Table with per-entity cutoffs
- `cutoff_time_column TEXT DEFAULT 'cutoff_time'` - Column name in cutoff table
- `cutoff_interval TEXT DEFAULT NULL` - Interval for auto-generating cutoffs from data (e.g., '1 month')
- `windows TEXT[] DEFAULT NULL` - Rolling window intervals for time-relative features (e.g., ['30 days', '90 days'])
- `tables TEXT[] DEFAULT NULL` - Related tables to include (NULL = all related); the target is always included
- `agg_primitives TEXT[] DEFAULT NULL` - Aggregation primitives (see [Primitives](#primitives); unknown names are an error).
  NULL = `pg_feature.default_agg_primitives`, else `count, sum, mean, max, min, time_since_last,
  time_since_first` (the time ones only for children with a time index)
- `trans_primitives TEXT[] DEFAULT NULL` - Transform primitives (see [Primitives](#primitives))
- `max_depth INTEGER DEFAULT NULL` - Maximum feature depth (0-2; deeper behaves as 2)
- `output_name TEXT DEFAULT NULL` - Name for the output table (the matrix)
- `if_exists TEXT DEFAULT 'error'` - 'error' or 'replace'
- `max_interesting_values INTEGER DEFAULT 0` - Turns on [conditional aggregations](#conditional-aggregations):
  up to this many values per categorical child column (0 = off)
- `where_primitives TEXT[] DEFAULT NULL` - Aggregations computed per interesting value (NULL = `['count']`)
- `window_ratios BOOLEAN DEFAULT false` - Add [window ratios](#window-ratios) such as `orders_COUNT_30d_PER_90d`
- `prune BOOLEAN DEFAULT false` - [Drop features](#pruning) that are constant or duplicate an earlier one
- `agg_trans_primitives TEXT[] DEFAULT NULL` - Transforms applied to child columns before
  [aggregating them](#aggregated-transforms), e.g. `ARRAY['is_weekend', 'hour']`
- `parents BOOLEAN DEFAULT false` - Add [parent features](#parent-features): the referenced tables'
  column transforms and aggregations, e.g. `customers_orders_COUNT` for an `orders` target
- `novelty_columns TEXT[] DEFAULT NULL` - Target columns for [novelty counts](#event-logs-and-fraud),
  e.g. `accounts_events_COUNT_SAME_device_id`; needs `parents`
- `deviations BOOLEAN DEFAULT false` - [Deviations](#event-logs-and-fraud) of numeric target columns from
  the parent's history, e.g. `amount_ZSCORE_accounts_events_30d`; needs `parents`
- `ignore_columns TEXT[] DEFAULT NULL` - Columns no primitive reads, as `'table.column'` or
  `'schema.table.column'`: labels, and anything known only after the fact. Unknown columns are an error
- `build BOOLEAN DEFAULT true` - Build the matrix now, in this transaction. `false` defines the features
  and creates the empty matrix and its views; fill it with [`build_matrix`](#build_matrix)

Pass at most one of `cutoff_time`, `cutoff_times_table` and `cutoff_interval`. `cutoff_interval` and
every entry of `windows` must be positive intervals. The cutoff table needs the `target_id` column and
the `cutoff_time_column`.

**Returns:** `TABLE (project_name, feature_count, row_count, output_name)`

**Output Objects (when using per-entity cutoffs):**
- `{output_name}` - Table with a `cutoff_time` column (for train/test splitting; rebuild with
  `CALL pgft.build_matrix(project)`). 0.5.0 made it a materialized view; `if_exists => 'replace'` replaces one
- `{output_name}_train` - View selecting from the matrix, excluding `cutoff_time` (ML ready, use `SELECT *`)
- `{output_name}_live` - View with `cutoff = now()` (for real-time inference). Computed with exactly the
  same SQL expressions as the matrix, so a model scores on the features it was trained on

With `cutoff_interval`, the generated cutoffs are kept in `pgft."_cutoffs_<project_name>"` (the matrix
reads from it) and replaced on the next run.

**Cutoff semantics:**
- A child row counts iff its time index is `<= cutoff`; a window `w` also requires `> cutoff - w`.
  Without a cutoff, windows and `time_since*` are relative to `now()`
- If the **target** has a time index, an entity only appears at cutoffs at or after its own time
- Windows are only generated for child tables that have a time index
- At depth 2, cutoff and windows apply to both the child and the grandchild rows

**Feature names** (columns are in this order, deterministically):

| Feature | Name | Example |
|---------|------|---------|
| transform of a target column | `{column}_{PRIM}` | `signup_date_YEAR` |
| row count / time-index aggregation | `{child}_{PRIM}` | `orders_COUNT`, `orders_TIME_SINCE_LAST` |
| column aggregation | `{child}_{PRIM}_{column}` | `orders_SUM_amount` |
| depth 2 (stacked) | `{child}_{OUTER}_{grandchild}_{INNER}[_{column}]` | `orders_MEAN_order_items_SUM_quantity` |
| conditional | depth-1 name + `_WHERE_{column}_{value}` | `orders_SUM_amount_WHERE_status_refunded` |
| aggregated transform | `{child}_{PRIM}_{column}_{TRANS}` | `orders_PERCENT_TRUE_ordered_at_IS_WEEKEND` |
| parent transform | `{parent}_{column}_{PRIM}` | `customers_signup_TIME_SINCE` |
| parent aggregation | `{parent}_` + the sibling's depth-1 name | `customers_orders_MEAN_amount_30d` |
| novelty count | `{parent}_{sibling}_COUNT_SAME_{column}` | `accounts_events_COUNT_SAME_device_id` |
| deviation | `{column}_ZSCORE_…`, `{column}_PER_MEAN_…` + `{parent}_{sibling}` | `amount_ZSCORE_accounts_events_30d` |
| windowed | name + `_{suffix}` | `orders_COUNT_30d` |
| window ratio | unwindowed name + `_{short}_PER_{long}` | `orders_SUM_amount_30d_PER_90d` |

`COUNT` counts rows (one feature per relationship). Primary keys and relationship key columns of
child tables are never aggregated. When a parent has two relationships to the same table, `{child}`
becomes `{child}_{fk_column}`. Names over 63 bytes are shortened with a hash suffix; the full name is
kept in the feature's description.

### Conditional aggregations

A count of *all* orders says less than a count of *refunded* orders. With `max_interesting_values`
set, every `text` column of a child table that has between 2 and 100 distinct values contributes its
most frequent values, and each `where_primitives` aggregation is also computed over just the child
rows with that value:

```sql
SELECT * FROM pgft.synthesize_features(
    project_name := 'churn_model',
    target_table := 'customers',
    target_id := 'id',
    cutoff_interval := '1 month',
    windows := ARRAY['30 days'],
    max_interesting_values := 3,                 -- top 3 values per categorical column
    where_primitives := ARRAY['count', 'sum']    -- default: count
);
-- adds e.g. orders_COUNT_WHERE_status_refunded, orders_COUNT_WHERE_status_refunded_30d,
--           orders_SUM_amount_WHERE_channel_web, ...
```

- Conditional features are depth 1 and come after all other features, so existing columns keep
  their positions.
- The values are picked once, from the whole child table (cutoffs ignored), and written into the SQL:
  the matrix and `_live` use the same values. The feature *values* still respect cutoffs and windows.
- In names, characters outside `[A-Za-z0-9]` become `_` (`Credit Card` → `Credit_Card`); values that
  end up empty or the same get a hash suffix.
- Key columns are never conditions, and a where-primitive is not applied to its own condition column.

#### Pinning interesting values

Discovery picks the most frequent values; the value that matters is often rare. Pin a column's values
and conditional features are generated for exactly those, even without `max_interesting_values`:

```sql
SELECT pgft.set_interesting_values('orders', 'status', ARRAY['refunded', 'chargeback']);
SELECT pgft.set_interesting_values('orders', 'priority', ARRAY['1']);  -- any type: coerced
SELECT * FROM pgft.list_interesting_values();
SELECT pgft.remove_interesting_values('orders', 'priority');
```

Pinned values are used in the given order and never re-discovered, so the feature set stays the same
from run to run. Pinning again replaces the list. Discovery (with `max_interesting_values`) still covers
the columns you did not pin. A column in `ignore_columns` is never a condition.

### Aggregated transforms

`agg_trans_primitives` transforms each child column first and aggregates the result, which captures
*how* a customer behaves rather than how much:

```sql
SELECT * FROM pgft.synthesize_features(
    project_name := 'churn_model', target_table := 'customers', target_id := 'id',
    agg_primitives := ARRAY['count', 'mean', 'mode', 'percent_true'],
    agg_trans_primitives := ARRAY['is_weekend', 'hour', 'time_since']
);
-- orders_PERCENT_TRUE_ordered_at_IS_WEEKEND  share of orders placed at a weekend
-- orders_MODE_ordered_at_HOUR                usual hour of day
-- orders_MEAN_ordered_at_TIME_SINCE          average age of their orders at the cutoff
```

Only `mean, median, std, min, max, mode, num_unique, percent_true, any, all` from `agg_primitives`
sit over a transform (a sum of years or a count of hours means nothing). Windows apply; key and
ignored columns are skipped.

### Parent features

Features are generated *down* the target's relationships by default. For a target that references
other tables — orders → customers, transactions → accounts — `parents => true` also looks *up*:

```sql
-- one cutoff per order, at the moment it was placed
CREATE TABLE order_cutoffs AS SELECT id, ordered_at AS cutoff_time FROM orders;

SELECT * FROM pgft.synthesize_features(
    project_name := 'fraud', target_table := 'orders', target_id := 'id',
    cutoff_times_table := 'order_cutoffs',
    windows := ARRAY['30 days'],
    trans_primitives := ARRAY['time_since'],
    parents := true,
    ignore_columns := ARRAY['orders.is_fraud']   -- the label: keep it out of sibling features
);
-- customers_signup_TIME_SINCE       the customer's tenure when the order was placed
-- customers_orders_COUNT            the customer's other orders so far
-- customers_orders_MEAN_amount_30d  their average order in the 30 days before
-- customers_tickets_COUNT           their support tickets so far
```

- **Parent transforms** apply `trans_primitives` to the parent's columns (depth 1).
- **Parent aggregations** are the parent's aggregations of each of its children over the same key,
  windows included (depth 2). One of those children is the target table itself: a row's own values are
  never included, but the *other* rows' are, columns included. If the target holds the label, name it in
  `ignore_columns`; otherwise other orders' fraud flags become features, and labels usually arrive later
  than the rows.
- When the target references the same parent twice (`transfers.from_account`, `transfers.to_account`),
  names start with `{parent}_{column}`: `accounts_from_account_…`.

### Event logs and fraud

An event log — `events(id, account_id, device_id, type, amount, ts)` — becomes a point-in-time
training table by making the *event* the target, with one cutoff per event at its own time, and
looking up to the account (and device) with `parents`:

```sql
SELECT pgft.add_relationship('accounts', 'id', 'events', 'account_id');
SELECT pgft.add_relationship('devices',  'id', 'events', 'device_id');  -- devices can be SELECT DISTINCT
SELECT pgft.set_time_index('events', 'ts');
SELECT pgft.set_interesting_values('events', 'type', ARRAY['password_reset', 'chargeback']);
CREATE TABLE event_cutoffs AS SELECT id, ts AS cutoff_time FROM events;

SELECT * FROM pgft.synthesize_features(
    project_name := 'fraud', target_table := 'events', target_id := 'id',
    cutoff_times_table := 'event_cutoffs',
    windows := ARRAY['1 hour', '1 day', '30 days'],
    agg_primitives := ARRAY['count', 'mean', 'std', 'num_unique', 'time_since_last'],
    parents := true, deviations := true, novelty_columns := ARRAY['device_id'],
    ignore_columns := ARRAY['events.is_fraud']
);
```

| Signal | Feature |
|--------|---------|
| Unusual for this account | `amount_ZSCORE_accounts_events_30d`, `amount_PER_MEAN_accounts_events` |
| First time seen | `accounts_events_COUNT_SAME_device_id` = 0 |
| Shared across accounts | `devices_events_NUM_UNIQUE_account_id` |
| Suspicious sequence | `accounts_events_COUNT_WHERE_type_password_reset_1hour` |
| Velocity | `accounts_events_COUNT_1hour` next to `accounts_events_COUNT_1d` |
| Recency | `accounts_events_TIME_SINCE_LAST` |

- **Novelty counts** count the target's other rows under the same parent, before the cutoff, whose value
  in the column equals this row's. NULL when this row's value is NULL.
- **Deviations** compare the row's own numeric value with the parent's `mean` (and `std`, for the z-score)
  of the target's other rows, per window. `mean` (and `std`) must be in `agg_primitives`.
- **`num_unique` of foreign keys**: `num_unique` counts a child's foreign keys to other tables (never the
  key being aggregated over), so merchants per customer, accounts per device.
- Events at exactly the cutoff count as before it, so several events in the same instant see each other.
- **Running aggregations.** When every cutoff is its event's own time (one cutoff per event, as above),
  the all-time parent aggregations over the events themselves (`count, sum, mean, std, min, max,
  num_unique, percent_true, time_since_last, time_since_first, avg_time_between`, conditional ones and
  novelty counts) are computed as window functions: one sorted pass per parent instead of a scan of
  its whole history per event (n²/2 rows for a parent with n events). Over a window, `count, sum,
  mean, std, percent_true, time_since_last` and novelty counts run the same way. Same values; `std`
  and windowed means may differ in the last digits. Windowed `min`, `max`, `num_unique`,
  `time_since_first` and `avg_time_between`, `median`,
  `mode`, `first`, `last`, `trend` and `_live` keep the per-row subquery.
  `SET pg_feature.running_aggregates = off` turns it off.
- **Indexes.** The per-row subqueries (and `_live`) find a parent's events by its key: without an
  index on it they scan the whole table for every row. `synthesize_features` names the missing ones
  in a NOTICE, e.g. `CREATE INDEX ON public.events (account_id, ts)`.

### Geographic features

pg_feature does not need PostGIS, but where `geometry` or `geography` columns exist it turns them
into features. Distances are meters on the spheroid (geometry is transformed to SRID 4326, so it
needs an SRID), and PostGIS must be on the `search_path`.

| Feature | Needs | Example |
|---------|-------|---------|
| Aggregations of the rows within a radius | a spatial relationship | `stores_WITHIN_1km_COUNT`, `incidents_WITHIN_500m_COUNT_30d`, `houses_WITHIN_1km_MEAN_price` |
| Meters to the nearest row | a spatial relationship | `stores_NEAREST_DISTANCE` |
| Meters from the row to its parent | `parents`, geo columns on both | `location_DISTANCE_accounts_home` |
| Meters and speed (m/s) from the previous row of the same parent | `parents`, a target time index | `location_DISTANCE_PREV_accounts`, `location_SPEED_PREV_accounts` |

```sql
SELECT pgft.add_spatial_relationship('events', 'location', 'fraud_reports', 'location', 500);
SELECT * FROM pgft.synthesize_features(
    project_name := 'fraud', target_table := 'events', target_id := 'id',
    cutoff_times_table := 'event_cutoffs', windows := ARRAY['30 days'],
    parents := true
);
-- fraud_reports_WITHIN_500m_COUNT_30d: reports nearby in the 30 days before the event
-- location_SPEED_PREV_accounts: a card used in Brussels and 20 minutes later in Lisbon is ~1400 m/s
```

**Comparable nearby rows (`same_columns`).** The price of similar houses nearby is often the best
predictor of a house's price. With a house type per row — e.g. a cluster label from an
unsupervised clustering (augur's `clustering` task) on size, rooms, age, but never on price —
`same_columns` restricts the spatial aggregations to the rows sharing this row's value:

```sql
SELECT pgft.set_time_index('houses', 'sold_at');
SELECT pgft.add_spatial_relationship('houses', 'location', 'houses', 'location', 1000);
CREATE TABLE sale_cutoffs AS SELECT id, sold_at AS cutoff_time FROM houses;

SELECT * FROM pgft.synthesize_features(
    project_name := 'prices', target_table := 'houses', target_id := 'id',
    cutoff_times_table := 'sale_cutoffs', agg_primitives := ARRAY['count', 'mean', 'median'],
    same_columns := ARRAY['cluster']
);
-- houses_WITHIN_1km_MEAN_price_SAME_cluster: mean price of earlier sales of the same type within 1 km
-- houses_WITHIN_1km_COUNT_SAME_cluster:      how many sales that mean rests on
-- houses_WITHIN_1km_MEAN_price:              the same, all types mixed
```

The house itself is never among its neighbours, and with one cutoff per sale it only sees earlier
sales, so the training features are what you would have had when the price was not yet known.
`same_columns` entries are target columns; a spatial relationship's other table needs a column of
the same name.

- Spatial features respect cutoffs and windows on the other table's time index; when the other table
  is the target, the row itself is left out. A row without a location gets NULL, not 0.
- Radius 0 with a polygon table gives the polygons a point lies in: `regions_WITHIN_0m_MODE_name`.
- The previous row is the latest one strictly before this row's time that has a location.
- Use `geography` columns (or an expression index on `ST_Transform(geom, 4326)::geography`) so the
  radius and nearest-neighbour searches can use a GiST index.

### Window ratios

Is a customer speeding up or drifting away? `window_ratios => true` divides each windowed `count`,
`sum` and `mean` feature by the same feature over the next-longer window (windows sorted by length):

```sql
SELECT * FROM pgft.synthesize_features(
    project_name := 'churn_model', target_table := 'customers', target_id := 'id',
    cutoff_interval := '1 month',
    windows := ARRAY['7 days', '30 days', '90 days'],
    window_ratios := true
);
-- adds orders_COUNT_7d_PER_30d, orders_COUNT_30d_PER_90d, orders_SUM_amount_30d_PER_90d, ...
-- a steady customer has orders_COUNT_30d_PER_90d ≈ 0.33; a fading one tends to 0
```

Conditional features get ratios too. A ratio is NULL when the longer window's value is 0 or NULL.
Ratios come last in the matrix.

### Pruning

`prune => true` checks the built matrix and drops every feature that is constant over all its rows
(including all-NULL), or identical row for row to a feature earlier in the matrix. The matrix,
`_train` and `_live` are rebuilt without them, and only the kept features are recorded and counted.
A feature a kept window ratio is computed from is always kept. No label is involved, so this is safe
to run before training. Correlation-based selection, which needs cross-validation, belongs in the
modelling step.

### build_matrix

Builds (or rebuilds) a project's matrix in batches, on several sessions at once. With one cutoff per
event, every row aggregates its parents' history; one statement over millions of cutoffs runs on one
core for a long time, in one transaction. `build_matrix` commits each batch, reports progress, and
resumes where it stopped.

```sql
SELECT * FROM pgft.synthesize_features(project_name := 'fraud', target_table := 'transactions',
    target_id := 'tx_id', cutoff_times_table := 'tx_cutoffs', windows := ARRAY['1 day', '7 days'],
    parents := true, build := false);              -- define features; empty matrix and views
CALL pgft.build_matrix('fraud', workers => 8, batch_size => 5000);
-- NOTICE:  pg_feature: 43 of 81 batches, 215000 rows (2229 rows/s)
-- NOTICE:  pg_feature: built 400004 rows of 105 features for 'fraud'
```

**Parameters:**
- `project_name TEXT` - A project made by `synthesize_features` (0.6.0 or later)
- `workers INTEGER DEFAULT 4` - Sessions building batches: this one and `workers - 1` background workers
  (as many as free `max_worker_processes` slots allow)
- `batch_size BIGINT DEFAULT 10000` - Cutoffs per batch (each batch is one transaction)
- `restart BOOLEAN DEFAULT false` - Empty the matrix and start over instead of resuming

- The features are generated again from the project's stored parameters; if a defined feature can no
  longer be generated (a column, relationship or time index changed), the build stops: run
  `synthesize_features` again.
- A failing batch stops the build and raises its error; `CALL build_matrix` again resumes, rebuilding only
  the failed and unfinished batches. Cancelling the `CALL` stops its workers after their current batch.
- `prune` happens when the build is done: the dropped features' columns are dropped from the matrix.
- Progress is in `pgft.build_jobs` and `pgft.build_batches` (status, rows, error, and `built_by`: the
  backend that built each batch).
- Run it outside a transaction block: it commits after every batch.

**In the background:** `start_build` takes the same arguments, plans the build and returns; a background
coordinator builds it once your transaction commits. Follow it from any session:

```sql
SELECT pgft.start_build('fraud', workers => 8, batch_size => 5000);
SELECT * FROM pgft.build_status('fraud');
--  project_name | status  |  phase  | batches_done | batches_total | rows_built | rows_per_second | elapsed  |   eta    | active_builders | error
--  fraud        | running | batches |           43 |            81 |     215000 |          2229.0 | 00:01:36 | 00:01:25 |               7 |
SELECT pgft.stop_build('fraud');   -- stops now (batches in progress roll back): status 'stopped'
SELECT pgft.start_build('fraud');  -- resumes
```

`status` is `running`, `stopped` (its coordinator is gone: resume with `start_build` or `CALL
build_matrix`), `failed` (with `error`) or `done`. `phase` says where a build is: `planning`,
`running aggregates` (event logs: each parent's history, computed once, one parent per builder at a
time; with cutoffs for a part of the events, only their parents), `batches`, `finishing`
(pruning) or `done`; rate and ETA are those of the batches. Pruning statistics are collected by the
batches, so finishing takes seconds. Defining the project again with
`synthesize_features` clears its build.

On 400k card transactions (Sparkov) with 112 features: 81 batches on 7 sessions in 3.5 minutes, plus
1.5 minutes of pruning statistics; the single-statement build ran for over 35 minutes without finishing.

### export_matrix

For feature experiments, the matrix doesn't need to be a table: `export_matrix` computes it with an
embedded DuckDB and writes it, with columns of the target (the label, base columns), as an Arrow IPC
file. pg_augur trains on such a file memory-mapped (`data: "/path/matrix.arrow"`). Once the useful
features are known, keep them (`keep_features`) and build the matrix table (and `_live`) with
`build_matrix` or `start_build`. Design: [duckdb-engine](../../design/pg_feature/duckdb-engine.md).

```sql
SELECT * FROM pgft.synthesize_features('ukpp', 'sales', 'sale_id', ..., build => false);
SELECT pgft.export_matrix('ukpp', export_columns => ARRAY['log_price', 'easting', 'northing']);
-- NOTICE:  pg_feature: read 1042583 rows of 2 tables into Arrow in 0.5s; computing with DuckDB
-- $PGDATA/pg_feature/<database>/ukpp/matrix.arrow (and matrix.sql, the SQL DuckDB ran)
```

**Parameters:** `project_name`, `export_columns TEXT[] DEFAULT '{}'` (target columns added to the
file), `threads INT DEFAULT 0` (0 = every core). **Returns** the file's path.

- The same features and values as `build_matrix` (parity tests over every primitive); event-time
  cutoffs run as window functions, where DuckDB also slides windowed `min`, `max` and
  `num_unique`.
- The input tables are read in the current snapshot straight into Arrow; the rows are ordered by
  id and cutoff time, so a positional split of the file is stable.
- Needs `pg_write_server_files`. Spatial features stay on `build_matrix`.
- `pg_feature.duckdb_memory_limit` (default: a quarter of the machine's memory) is all DuckDB may
  use: an export that needs more fails, with what to do (more memory, a sample of the cutoffs, or
  spilling). `pg_feature.duckdb_spill_limit` (default `0`, off) lets it spill that much to disk,
  slower; a NOTICE says how much it spilled, and the spill files are removed when the export ends.
  `pg_feature.export_dir` (default `$PGDATA/pg_feature`).
- A cancel returns at once and leaves no file.

On UK Price Paid's SW and SE London areas (982k sales, 61k model rows, 108 features): 7.8 seconds,
where `build_matrix` needs 38.

### keep_features

Keep only some of a project's features: the ones a model found useful, after a feature experiment.

```sql
-- pg_augur's ranking of the exported matrix (`explain`), the top 30 kept
SELECT pgft.keep_features('ukpp', ARRAY(
    SELECT s.entry->>'feature'
    FROM pgaugur.experiment($augur$ ... explain xgboost_reg $augur$) e,
         jsonb_array_elements(e.metrics->'shap') WITH ORDINALITY s(entry, rank)
    WHERE e.action = 'explain'
      AND s.entry->>'feature' IN (SELECT feature_name FROM pgft.list_features('ukpp'))
    ORDER BY s.rank LIMIT 30));
SELECT pgft.start_build('ukpp');   -- computes only those
```

**Parameters:** `project_name`, `features TEXT[]`. **Returns** how many features are kept.

- Also keeps what a kept window ratio divides and what a kept deviation is measured against
  (with a NOTICE).
- The other features' columns leave the matrix and its views; the kept columns keep their
  values (nothing is recomputed). Later builds and exports compute only the kept features.
- A name that is not a feature of the project is an error that lists it; so is an empty list,
  and a build that is running (stop it first).
- `synthesize_features` again defines every feature again.

### make_temporal_cutoffs

Generate evenly-spaced cutoff times for time-series feature engineering.

```sql
SELECT pgft.make_temporal_cutoffs(
    'customers',
    'id',
    '2023-01-01'::timestamptz,
    '1 month',
    'customer_cutoffs',
    num_windows => 12
);
```

**Parameters:**
- `target_table TEXT` - Entity table
- `target_id TEXT` - Primary key column
- `start_time TIMESTAMPTZ` - Start of time range
- `window_size TEXT` - Interval between cutoffs (e.g., '1 month')
- `output_table TEXT` - Table to store cutoffs
- `end_time TIMESTAMPTZ DEFAULT NULL` - End of time range
- `num_windows INTEGER DEFAULT NULL` - Number of windows (alternative to end_time)

**Returns:** `BIGINT` - Number of cutoff rows created

An existing `output_table` is replaced, unless a feature matrix was built on it: then the call fails
(drop or rebuild that matrix first) instead of silently dropping the matrix. `num_windows` must be at
least 1 and `window_size` positive.

### list_features

List features generated for a project.

```sql
SELECT * FROM pgft.list_features('customer_features');
```

**Parameters:**
- `project_name TEXT` - Project identifier

**Returns:** `TABLE (feature_name, feature_type, primitive, base_column, source_table, depth, description)`

### explain_feature

Get human-readable explanation of how a feature was derived.

```sql
SELECT pgft.explain_feature('customer_features', 'orders_SUM_amount');
```

**Parameters:**
- `project_name TEXT` - Project identifier
- `feature_name TEXT` - Feature name

**Returns:** `TEXT` - Human-readable explanation

### list_primitives

List the available primitives.

```sql
SELECT * FROM pgft.list_primitives();
```

**Returns:** `TABLE (name, primitive_type, input, input_types, needs_time_index, description)`

## Primitives

**Aggregation** (applied to the rows of a child table, per target entity):

| Name | Applies to | Description |
|------|------------|-------------|
| `count` | rows | Number of rows |
| `sum`, `mean`, `std`, `median`, `min`, `max` | numeric columns | |
| `mode` | int/numeric/bool/text columns | Most common value |
| `num_unique` | int/numeric/bool/text/date/timestamp columns | Count of distinct values |
| `percent_true`, `any`, `all` | boolean columns | |
| `first`, `last` | int/numeric/bool/text columns, needs time index | Earliest / latest value |
| `trend` | numeric columns, needs time index | Slope of a linear fit, change per day |
| `time_since_last`, `time_since_first` | time index | Seconds from the latest / earliest row to the cutoff |
| `avg_time_between` | time index | Average seconds between rows |

At depth 2, an inner aggregation with a numeric result is aggregated again with `sum`, `mean`,
`std`, `median`, `min` or `max` (when listed in `agg_primitives`); a time aggregation is never
summed, and is only stacked when the child in between has no time index (a timed child's own times
already say when its rows happened).

**Transform** (applied to target table columns):

| Name | Applies to |
|------|------------|
| `year`, `quarter`, `month`, `week`, `day`, `weekday`, `is_weekend` | date/timestamp |
| `hour`, `minute` | timestamp/time |
| `time_since` | date/timestamp — seconds to the cutoff |
| `absolute` | numeric |
| `num_characters`, `num_words` | text |
| `is_null` | any |

**Geo** (`distance`, `nearest_distance`, `speed`): used by [geographic features](#geographic-features),
not selectable in `agg_primitives` or `trans_primitives`.

## Configuration

```sql
SET pg_feature.default_depth = 2;
SET pg_feature.default_agg_primitives = 'sum,mean,count,min,max';
SET pg_feature.default_trans_primitives = 'year,month,day';
SET pg_feature.max_features = 500;
SET pg_feature.running_aggregates = on;  -- event-time parent aggregations as window functions
SET pg_feature.duckdb_memory_limit = '8GB';  -- export_matrix's DuckDB (default: a quarter of RAM)
SET pg_feature.export_dir = '/srv/features';  -- where export_matrix writes (superuser)
```
