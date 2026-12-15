# pg_sheet — Domain-Aware Spreadsheet Overlays for PostgreSQL

Transparent overlay tables on top of existing entity tables, enabling spreadsheet-like editing with formulas, snapshots, audit trails, and cell locking — without modifying the source data.

## Quick Start

```sql
CREATE EXTENSION pg_sheet;

-- Create a spreadsheet overlay on an existing table
SELECT pgsheet.create_sheet('pipeline', 'sales', 'deal', 'status IN (''prospect'', ''negotiation'')');

-- Add overlay columns (only exist in the sheet)
SELECT pgsheet.add_column('pipeline', 'confidence', 'numeric');
SELECT pgsheet.add_column('pipeline', 'notes', 'text');

-- Add formula columns (computed in SQL)
SELECT pgsheet.add_formula('pipeline', 'weighted', '={revenue} * {confidence}');
SELECT pgsheet.add_formula('pipeline', 'risk_label', '=IF({confidence} > 0.7, "high", "low")');

-- Set cell values in the overlay
SELECT pgsheet.set_value('pipeline', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 'confidence', '0.85');
SELECT pgsheet.set_value('pipeline', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 'notes', 'Key account');

-- Set a formula in one cell
SELECT pgsheet.set_formula('pipeline', 'a0eebc99-...', 'confidence', '=IF({revenue} > 50000, 0.9, 0.5)');

-- Read the merged view (source + overlay + formulas)
SELECT * FROM pgsheet."_view_pipeline";
-- Or via the API:
SELECT pgsheet.get_data('pipeline', 100, 0);

-- Take a snapshot before experimenting
SELECT pgsheet.snapshot('pipeline', 'before Q4 adjustments');

-- Make changes...
-- Then diff or restore:
SELECT * FROM pgsheet.diff('pipeline', 'snapshot-uuid-here');
SELECT pgsheet.restore('pipeline', 'snapshot-uuid-here');

-- Cell locking for collaboration
SELECT pgsheet.lock_cell('pipeline', 'a0eebc99-...', 'confidence');
SELECT pgsheet.unlock_cell('pipeline', 'a0eebc99-...', 'confidence');

-- Audit trail
SELECT * FROM pgsheet.cell_history('pipeline', 'a0eebc99-...', 'confidence');
SELECT * FROM pgsheet.sheet_changes('pipeline');

-- Cleanup
SELECT pgsheet.drop_sheet('pipeline');
```

## Architecture

```
┌─────────────────────────────────┐
│  Merged View (_view_pipeline)   │  ← user queries this
│  source + overlay columns       │
│  + formula SQL expressions      │
├─────────────────────────────────┤
│  Overlay (_overlay_pipeline)    │  ← values & formulas, per cell
│  entity_id | col_name | value   │
├─────────────────────────────────┤
│  Source Table (sales.deal)      │  ← untouched, read-only
└─────────────────────────────────┘
```

## Cells and types

- **Source columns are read-only** and read live from the source table, which
  needs a `uuid` column named `id`. To experiment with a source value, add an
  overlay column next to it. Sheets made before 0.4.0 that already override
  source values keep doing so.
- **The merged view is typed**: source columns have their own type, overlay
  columns the declared one. `set_value` rejects a value that does not fit; an
  empty value clears a cell that is not text.
- **The reader's rights apply.** The view is `security_invoker`, so a reader
  needs SELECT on the source table and the overlay table, and row-level
  security on both applies to them.

## Working in Excel

`export_sheet` gives a file with one Excel Table: the source columns (shaded),
the inputs and the calculated columns with their formulas. Edit it and give it
back to `reimport_sheet`:

- Changed and new calculated columns, changed inputs and new input columns are
  applied. Results use the source data as it is **now**.
- If source data was changed in the file, the import fails and names the cells.
  Sorting and filtering are fine.
- If the sheet was changed in the database since the export, the import fails
  unless `overwrite => true`.
- A failed import changes nothing.

Formulas can use cells of their own row, whole columns such as
`SUM(pipeline[revenue])`, and the functions below. A column that uses another
sheet goes into the file as values and keeps its formula in the database. Charts, formatting and
cells outside the table are not kept; the report lists what was ignored, except
formatting. Rename or drop columns with `rename_column` and `drop_column`.

Every export stores a fingerprint per source cell; `expire_exports` removes
them.

## Starting from an Excel file

```sql
SELECT pgsheet.import_xlsx(pg_read_binary_file('/tmp/deals.xlsx'), 'sales');
```

Every Excel Table in the file becomes a Postgres table in that schema with a
sheet on it. A worksheet without Excel Tables gives its largest range that has a
header row. The data is copied once; from then on the Postgres table is the raw
data and the sheet cannot change it.

- Formula columns become calculated columns, also when they use other tables in
  the file (`=VLOOKUP(A2,Prices!A:C,3,0)`). Those that cannot, for example
  because they use the row above, are imported as data.
- Single cells that they use, such as a VAT rate in `$H$1`, become
  [named values](#named-values).
- Rows get a new `id uuid` key, unless the file has a column `id` with uuids.
- The result is a report: the tables, changed column names, columns with mixed
  values, results that differ from the file, and what was ignored.
- An existing table is never replaced. Pass `name` to choose another name.

The caller needs CREATE on the schema.

## Formula Support

### Column formulas

| Reference | Means |
|---|---|
| `{revenue}` | the cell of the same row, in any column of the sheet |
| `{{revenue}}` | the whole column |
| `{{prices}{sku}}` | a whole column of another sheet |
| `{{prices}{sku}{price}}` | several columns, for `VLOOKUP` and the like |
| `$vat_rate` | a named value |

```sql
SELECT pgsheet.add_formula('pipeline', 'weighted', '={revenue} * {confidence}');
SELECT pgsheet.add_formula('pipeline', 'share', '={revenue} / SUM({{revenue}})');
SELECT pgsheet.add_formula('pipeline', 'stage total', '=SUMIFS({{revenue}}, {{stage}}, {stage})');
SELECT pgsheet.add_formula('pipeline', 'price', '=XLOOKUP({sku}, {{prices}{sku}}, {{prices}{price}})');
```

Results are part of the merged view, so they are always current, also when
another sheet changes.

**About 465 of Excel's functions work**, from `XLOOKUP`, `SUMIFS` and `TEXT` to
statistics and finance. Simple formulas over one row become SQL; the others are
calculated by [IronCalc](https://www.ironcalc.com) inside the database. See the
[design](../../design/pg_sheet/engine.md) for how, and for the functions that
are refused:

- those that could take down the server: `LAMBDA`, `LET`, `SEQUENCE` and others
- those that need a position: `ROW`, `OFFSET`, `INDIRECT`
- `RAND`, and functions that need an outside service

Results follow Excel, not SQL: `-2^2` is 4, `"a" = "A"` is true, `ROUND(2.675, 2)`
is 2.68 and an empty cell counts as 0. An error such as `1/0` leaves that one
cell empty (NULL) instead of failing the query. `COALESCE` works too, though
Excel does not have it.

A column has one type, so `IF` with a number in one branch and text in the other
gives a text column.

**Speed.** Over 100,000 rows, `SUMIFS` per stage, a lookup of 1,000 products and
a share of the total take 0.1 to 0.5 s. Comparing every row with every other row
is slow: `RANK` over 100,000 different values takes minutes. Such a query can be
cancelled.

### Named values

A single value that formulas in any sheet can use:

```sql
SELECT pgsheet.set_name('vat_rate', '0.21');
SELECT pgsheet.add_formula('pipeline', 'total', '={revenue} * (1 + $vat_rate)');
SELECT pgsheet.set_name('vat_rate', '0.19');  -- shows at once
```

An exported file has the values it uses on a second worksheet, with their names
defined. A value that is changed there is applied on re-import, for all sheets.

### Cell formulas

`set_formula` puts a formula in one overlay cell. It is evaluated **once, when
it is set**, and again when a named value in its sheet changes; later changes to
the source do not update it. Use a column formula
for a live result.

Formulas with cell positions (`=SUM(B2:B10)`) are stored with their dependencies
for a client-side engine; the result's `reason` says why they were not
evaluated.

## Pivots

Group a sheet's rows by any of its columns, calculated ones too:

```sql
SELECT pgsheet.set_pivot('by stage', 'pipeline', '{
    "rows":    [{"column": "stage"}],
    "columns": [{"column": "close_date", "by": "quarter"}],
    "values":  [{"column": "revenue", "show": "sum"}]
}');
SELECT pgsheet.read_pivot('by stage');         -- with subtotals and totals
SELECT * FROM pgsheet."_pivot_by stage";       -- one line per group, for charts
SELECT pgsheet.pivot_rows('by stage', '["Won"]', '["2026 Q1"]');  -- behind a number
```

Nothing is stored but the definition, so a pivot is always up to date. Dates can
be grouped by `year`, `quarter`, `month` or `day`. `show` is `sum`, `count`,
`average`, `min` or `max`. There are filters and an order by size too: see the
[design](../../design/pg_sheet/pivots.md). An exported file has each pivot as an
Excel pivot table, which Excel rebuilds from the table when it opens the file.
Pivots changed in Excel come back with `reimport_sheet`, and pivot tables in an
imported file become pivots.

## Charts

A chart shows a sheet's rows or a pivot, and is drawn from the current data:

```sql
SELECT pgsheet.set_chart('Revenue per stage', 'pipeline', '{
    "kind": "column", "pivot": "by stage", "title": "Revenue per stage"
}');
SELECT pgsheet.set_chart('Deal sizes', 'pipeline', '{
    "kind": "bar", "categories": "deal", "series": ["revenue", "margin"], "stacked": true
}');
SELECT pgsheet.read_chart('Revenue per stage');  -- categories and series
```

`kind` is `column`, `bar`, `line`, `area`, `pie` or `scatter`. Over a sheet a
chart has one point per row, up to 10,000; to add up or group, chart a pivot.
Exports hold charts as Excel charts on a worksheet `Charts`, with our own
colours; a chart over a pivot is an Excel pivot chart. Charts changed in Excel
come back with `reimport_sheet`, and charts in an imported file become charts.
See the [design](../../design/pg_sheet/charts.md).

## Filters

Excel's AutoFilter, kept in the database: a filter is JSON that pg_sheet checks
and turns into SQL, so every interface filters the same way.

```sql
SELECT pgsheet.filter_sql('pipeline', '{"all": [
    {"column": "country", "is": "in", "values": ["Belgium", null]},
    {"column": "revenue", "is": "top", "n": 10}]}');
-- a condition over pgsheet._view_pipeline, to put after WHERE

SELECT pgsheet.set_filter('Big wins', 'pipeline',
    '{"column": "stage", "is": "=", "value": "Won"}');   -- saved, for everyone
SELECT pgsheet.filter_sql('pipeline', 'Big wins');
SELECT pgsheet.suggest_filters('pipeline', 'revenue');
-- [{"label": "Top 10", "filter": {…}, "rows": 10}, {"label": "Above average", …}, …]
```

- Tests: `in`, `not in` (with `null` for blanks), `blank`, `not blank`, `=`,
  `<>`, `<`, `<=`, `>`, `>=`, `between`, `contains`, `not contains`, `begins`,
  `ends`, `top`, `bottom`, `above average`, `below average`, `in period` and
  `not in period` (`this quarter`, `last month`, `year to date`, `last days`
  with `n`, …). Group them with `all` and `any`.
- Values are checked against the column's type; text is compared with case
  ignored; top, bottom and averages are taken over all rows, as in Excel.
- Saved filters belong to the sheet's owners, are recorded like pivots, and
  guard the columns they use. A simulation takes `"filter"`: a definition or the
  name of a saved filter.

See the [design](../../design/pg_sheet/filters.md).

## Models

With pg_augur, a sheet can learn one of its columns from the others, and its
prediction becomes a column. Formula columns are features like any other; what
a formula can't do, pg_augur's pipeline does per column.

```sql
SELECT pgsheet.set_filter('closed', 'pipeline', '{"column": "stage", "is": "in", "values": ["Won", "Lost"]}');
SELECT pgsheet.set_model('deal_win', 'pipeline', '{
    "predict": "stage", "features": ["revenue", "margin", "region", "deal age"],
    "transforms": {"revenue": {"scale": "robust", "transform": "yeo_johnson"}},
    "filter": "closed"}');
SELECT pgsheet.train_model('deal_win');   -- compares algorithms, deploys the best
SELECT pgsheet.read_model('deal_win');    -- metrics, algorithms compared, importance
SELECT pgsheet.add_formula('pipeline', 'win chance', '=PREDICT.PROBA("deal_win", "Won")');
```

- `transforms` per column: `impute` (a strategy or a number), `encode`, `scale`,
  `transform`, `winsorize`, `vectorize` (`tfidf`), `missing_indicator`.
  Numbers default to `impute median` and `scale standard`, text to `impute mode`
  and `encode onehot` (`target` above 15 values), dates to their parts.
- `action`: `compare` (default), `{"create": "xgboost"}` or `{"tune": "rf"}`.
- **Big sheets:** above 50,000 rows to learn from, `train_model` queues the
  training for pg_augur's worker (pg_augur 0.5.0, in `shared_preload_libraries`,
  with `pg_augur.training_database` set to the sheet's database)
  and returns at once; `read_model(...)->'training'` shows it, and the owners
  get a notice when it is done. `background => true` or `false` decides
  yourself. The worker trains as you, under your row security.
- **Stored predictions:** training predicts every row in one pass and stores it
  (`pgsheet._scores`); `PREDICT` reads it while a row's inputs are unchanged
  and asks pg_augur otherwise; `watch_models()` stores new and changed rows in
  one batch. A row's version (`xmin:ctid`) says whether it changed, so the
  source table gets no trigger; an edited cell drops its row's predictions. On
  a million rows: counting them takes 25 ms with a `PREDICT` column, reading a
  prediction and a chance column for every row 2.5 s.
- **Testing:** `"test": 0.2` of the rows is held out; `"folds": 5` cross-validate
  to choose the algorithm. `"split_by": "close date"` holds out the newest rows
  instead of random ones, the honest test for data that keeps arriving.
- **New data:** what a model predicts for rows whose target is still blank is
  remembered (`pgsheet._predictions`) and set against the outcome once it is
  there: `read_model(...)->'live'` has the metrics on new outcomes, per month,
  and drift per feature. `watch_models()` remembers new predictions and tells
  the owners when a model does worse or the data drifted; run it from pg_cron,
  or let the app call it.
- A model's name is a lowercase identifier. Owners only; recorded like pivots.
- `PREDICT.PROBA` needs an algorithm that gives probabilities (pg_augur 0.4
  and later give them for every classifier but the SVM). An SVM takes at most
  10,000 rows; a comparison on more leaves it out.

See the [design](../../design/pg_sheet/models.md).

## Owners, the record of changes, and the guard

Every sheet belongs to a database role, at first the one that made it. Only
members of that role change what the sheet is: columns, formulas, filter,
pivots and charts. Whoever may write a sheet's overlay table may change its
cells. Give a sheet to a team with a group role:

```sql
SELECT pgsheet.set_sheet_owner('pipeline', 'finance');
GRANT finance TO alice;
```

Every change is recorded: of a cell, and of a column, formula, pivot, chart or
named value. Nobody but a superuser can change the record, not even the
sheet's owner. A change can say why:

```sql
SELECT pgsheet.set_value('pipeline', '…', 'forecast', '80', reason => 'Customer confirmed a cut');
SET LOCAL pg_sheet.reason = 'Quarter close';          -- for everything after it
SELECT pgsheet.require_reason('pipeline', true);      -- no change without one

SELECT * FROM pgsheet.cell_history('pipeline', '…', 'forecast');
SELECT * FROM pgsheet.definition_changes('pipeline');
```

DDL that would break a sheet is refused, and the error names the sheets and
their owners: renaming or dropping a source table, schema or column that a
sheet uses, or switching off a sheet's record of changes.

```sql
SELECT * FROM pgsheet.sheets_using('sales', 'deals');  -- who to ask first
SET pg_sheet.allow_source_ddl = on;                    -- go ahead anyway
```

After a change to the source table goes through, `SELECT
pgsheet.rebuild_sheet('pipeline')` brings the sheet up to date (0.4.1): a column
dropped or renamed in the table leaves it, a new one joins it, and the input and
formula columns stay.

When such a change goes through anyway, or someone outside the owner role
changes a sheet or a named value that its formulas use, the owners get a
notice, also sent as `NOTIFY pg_sheet`:

```sql
SELECT * FROM pgsheet.notices();
SELECT pgsheet.mark_seen();
```

The guard needs a superuser to install it; `guard_installed()` says whether it
is there. See the [design](../../design/pg_sheet/governance.md).

## Uncertain values and predictions

With [pg_prob](../pg_prob/README.md) installed, a calculated column can hold a
range instead of one number, and with pg_augur, a model's prediction. Neither
is required: without them, formulas that use them are refused with the reason.

```sql
SELECT pgsheet.add_formula('pipeline', 'amount', '=SIM.TRIANGULAR({low}, {likely}, {high})');
SELECT pgsheet.add_formula('pipeline', 'win', '=PREDICT.PROBA("deal_win", "won")');
SELECT pgsheet.add_formula('pipeline', 'revenue', '={amount} * SIM.CHANCE({win})');
SELECT pgsheet.add_formula('pipeline', 'expected', '=SIM.MEAN({revenue})');
SELECT pgsheet.add_formula('pipeline', 'at_risk', '=SIM.PROB_BELOW({revenue}, 1000)');
```

- Distributions: `SIM.NORMAL`, `UNIFORM`, `TRIANGULAR`, `PERT`, `LOGNORMAL`,
  `BETA`, `POISSON`, `EXPONENTIAL`, and `SIM.CHANCE(p)` (1 with chance p).
  `+ - * /`, `ABS`, `SQRT`, `EXP`, `LN` and `SUM`/`MIN`/`MAX`/`AVERAGE` over the
  row work on them. In the view they are `pgprob.dist`, for all of pg_prob.
- Numbers from them: `SIM.MEAN`, `SD`, `PERCENTILE(x, p)`, `PROB_ABOVE(x, t)`,
  `PROB_BELOW`, `PROB_BETWEEN`. The same input is the same draw in a run, and
  every read gives the same numbers (a seed per row); `set_simulation_runs`
  sets the runs, 10,000 by default.
- A column of type `dist` takes a number, a formula such as
  `=SIM.NORMAL(100, 10)`, or pg_prob's text form, per cell.
- Pivots total distribution columns; the cell shows the total's mean.
- `snapshot` keeps every distribution cell's mean, P5, P50 and P95 in
  `pgsheet._forecasts`, to set against what happened.
- `PREDICT("model")` sends the row's columns to pg_augur's deployed model by
  name; `PREDICT("model", "feature", {column})` maps one. `check_models()` tells
  the owners when another model is deployed.
- In a file for Excel, these columns are values: a distribution as its mean.

A **simulation** sits next to a sheet's pivots and charts. It adds up a
distribution column and says how sure the total is, per group, against a
target, and which rows drive the uncertainty:

```sql
SELECT pgsheet.set_simulation('outlook', 'pipeline',
    '{"value": "revenue", "by": "stage", "target": 1000000}');
SELECT pgsheet.read_simulation('outlook');
-- {"total": {"mean": …, "p5": …, "p95": …, "histogram": […]}, "chance": 0.58,
--  "groups": [{"label": "Offer", "mean": …}, …], "drivers": [{"label": "Gamma", "share": 0.92}, …]}
```

See the [design](../../design/pg_sheet/simulation.md).

## Upgrading from 0.3

0.4.0 needs PostgreSQL 18. After `ALTER EXTENSION pg_sheet UPDATE`, existing
sheets keep their old, untyped view until one of their columns changes or you
run `SELECT pgsheet.rebuild_sheet('pipeline')`. That drops views that depend on
the merged view. Readers now need SELECT on the source and overlay tables.

Each existing sheet belongs to the owner of its overlay table, and only that
role's members can change what it is. Its history moves from `_audit_{sheet}`
into `_cell_changes`; the old table is no longer written. Applications that
change sheets as another role, such as Eidos's `app_user`, must own the sheet
or be members of its owner.

## API Reference

### Sheet Lifecycle
- `create_sheet(name, source_schema, source_table, filter?)` — Create overlay
- `drop_sheet(name)` — Drop everything
- `list_sheets()` — List all sheets
- `rebuild_sheet(name)` — Rebuild the merged view

### Columns
- `add_column(sheet, name, type, default?)` — Add overlay column
- `add_formula(sheet, name, formula, reason?)` — Add or change a formula column
- `drop_column(sheet, name)` — Remove overlay/formula column
- `rename_column(sheet, old, new)` — Rename column
- `list_columns(sheet)` — List all columns

### Cells
- `set_value(sheet, entity_id, col, value, reason?)` — Set cell value
- `set_formula(sheet, entity_id, col, formula, reason?)` — Set cell formula
- `clear_cell(sheet, entity_id, col, reason?)` — Revert to source
- `get_cell(sheet, entity_id, col)` — Get cell metadata
- `set_values(sheet, jsonb_array)` — Bulk update; a cell may have a `"reason"`
- `get_data(sheet, limit, offset)` — Read merged view
- `parse_formula(formula)` — Validate without storing

### Named values
- `set_name(name, value, type?, reason?)` — Make or change a value
- `drop_name(name)` — Remove one that no formula uses
- `list_names()` — List all

### Pivots
- `set_pivot(name, sheet, definition)` — Make or change a pivot
- `drop_pivot(name)` — Remove it
- `list_pivots()` — List all
- `read_pivot(name)` — The table, with subtotals and totals
- `pivot_rows(name, row_labels, column_labels, max_rows?)` — Rows behind a number
- `pivot_labels(sheet, column, by?, max_labels?)` — Labels to filter on

### Charts
- `set_chart(name, sheet, definition)` — Make or change a chart
- `drop_chart(name)` — Remove it
- `list_charts()` — List all
- `read_chart(name)` — Categories and series from the current data

### Snapshots
- `snapshot(sheet, label?)` — Capture current state
- `restore(sheet, snapshot_id)` — Restore snapshot; formula cells are calculated again from the current data
- `diff(sheet, snapshot_id)` — Compare changes
- `list_snapshots(sheet)` — List snapshots; `pgsheet._forecasts` holds the forecasts they kept

### Uncertain values and predictions
- `set_simulation_runs(sheet, runs, reason?)` — Runs of the sheet's simulations (1 to 1,000,000)
- `describe_cell(sheet, entity_id, col)` — A distribution cell's mean, P5, P50, P95 and histogram
- `check_models()` — Notices for sheets whose PREDICT columns now use another deployed model
- `set_simulation(name, sheet, definition, reason?)` — `{"value", "by"?, "target"?, "label"?, "filter"?}`
- `filter_sql(sheet, filter)` — A filter (JSON, or a saved one's name) as a SQL condition on the sheet's view
- `set_filter(name, sheet, definition, reason?)`, `drop_filter(name, reason?)`, `list_filters()` — Saved filters
- `suggest_filters(sheet, column)` — Filters worth offering for a column, with their row counts
- `set_model(name, sheet, definition, reason?)`, `drop_model(name, reason?)`, `list_models()` — Models
- `train_model(name, reason?, background?)` — Train with pg_augur and deploy, now or in its worker; `read_model(name)` — metrics, algorithms compared, importance, live
- `watch_models()` — Remember new predictions; notices when a model does worse or new data drifted
- `read_simulation(name)` — Total, chance of the target, groups and drivers from the current data
- `drop_simulation(name, reason?)`, `list_simulations()`

### Excel files
- `export_sheet(sheet)` — The sheet as an `.xlsx` file (`bytea`)
- `reimport_sheet(sheet, file, overwrite?)` — Apply the file's calculations and inputs
- `import_xlsx(file, schema, name?)` — Make tables and sheets from an Excel file
- `expire_exports(sheet, older_than)` — Forget old exports (e.g., `'30 days'`)

### Audit
- `cell_history(sheet, entity_id, col, limit?)` — A cell's changes, with reason and role
- `sheet_changes(sheet, limit?)` — Recent changes of a sheet's cells
- `definition_changes(sheet, limit?)` — Changes of its columns, formulas, pivots and charts; with NULL, of named values

### Owners and notices
- `set_sheet_owner(sheet, role)` — Give a sheet, its tables and views to a role
- `require_reason(sheet, required)` — Refuse changes without a reason
- `sheets_using(schema, table)` — Sheets over a table, their owners and columns
- `guard_installed()` — Whether DDL that breaks a sheet is refused
- `notices(include_seen?)` — Notices for the roles one is a member of
- `mark_seen(id?)` — Mark one, or all

### Locking
- `lock_cell(sheet, entity_id, col)` — Lock for editing
- `unlock_cell(sheet, entity_id, col, force?)` — Release lock
- `locked_cells(sheet)` — List active locks
- `expire_locks(sheet, interval)` — Cleanup stale locks
