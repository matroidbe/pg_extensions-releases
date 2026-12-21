# Changelog

All notable changes to this repository. A release tag (`vX.Y.Z`) names a
snapshot of the whole repo; each extension also carries its own version in its
`Cargo.toml` (`default_version` in the control file).

## v0.10.0 — 2026-12-21

Extension versions: pg_feature 0.7.0, pg_ml 0.3.7.

### Added
- **pg_feature 0.7.0: derived entities and `suggest`.** A key computed from a
  table's columns becomes a parent table, so DFS aggregates per entity that no
  table declares (IEEE-CIS: the client is card1 + addr1 + the account's opening
  day). `add_derived_column(table, column, expression)` adds a PostgreSQL 18
  virtual generated column (no storage, no rewrite; the expression must be
  immutable). `add_derived_entity(entity, source, key_columns | key_expression |
  key_column, index, relationship_name)` adds a key column, a view of its
  distinct values and a relationship; DFS, SQL generation and the DuckDB engine
  are unchanged. `list_*` / `remove_*` for both; a key column in use is refused,
  never dropped with CASCADE. `suggest(table, sample_rows)` proposes composite
  keys, "days since" time anchors, concatenated string keys and string-column
  parts, with evidence, and never applies them. Design:
  `design/pg_feature/derived-entities.md`.

### Fixed
- **pg_ml 0.3.7: training runs in the backend, not in forked workers.** With no
  `n_jobs` in a call's options, PyCaret used all CPUs: joblib forked the backend
  and started worker programs from it. A sandboxed server (eidos's host shield)
  refuses those, and the refused start left the backend with broken file
  descriptors: `create_model` failed and the backend PANICked, restarting every
  connection. The new setting `pg_ml.n_jobs` (default 1) is used when the
  options name none; set it to `-1` (or pass `n_jobs`) for parallel training on
  an unsandboxed server.

## v0.9.1 — 2026-12-21

Extension versions: pg_ml 0.3.6.

### Fixed
- **pg_ml 0.3.6: MLflow runs can live on the data volume.** `pg_ml.mlruns_path`
  sets where training writes MLflow runs and the MLflow UI reads them (unset:
  `mlruns/` in the venv, as before). In a read-only or sandboxed install the venv
  cannot be written, so `pgml.setup()` failed with tracking on, and in a
  container the runs were lost with the container.

## v0.9.0 — 2026-12-19

Extension versions: pg_ortools 0.4.0, pg_feature 0.6.0, pg_delta 0.3.5, pg_streaming 0.3.7.

### Added
- **pg_ortools 0.4.0: a language for optimisation models.** Sets are SQL
  queries; variables, constraints and goals range over their rows:
  `constraint staffed: for s in shift: exactly_one(e in employee: works[e, s])`.
  `create_model` stores a version, `solve_model` returns the plan as rows that
  join back to the tables, `explain_model` shows sizes, ignored rows and which
  solvers take the model, and `solve_model_text` solves without storing. Goals
  have priorities; one that ran out of time keeps counting while later ones are
  settled. An infeasible model names the constraints that clash. See
  design/pg_ortools/model.md.
- **pg_ortools 0.4.0: replanning.** A `replan` block says what the plan is now,
  what may no longer move and what a change costs. `replan_model` returns the
  differences as a proposal, and `check_proposal` refuses it once the plan has
  changed since.
- **pg_ortools 0.4.0: schedules in the model language.** `interval run[s in
  step]: s.minutes within 0 .. 90` is a task, and `running(...) <= cooks` a
  station. `auto` gives such a model to Pumpkin, now 0.5, which reads the same
  model as the other solvers; the `cp_*` functions use it too.
- **pg_ortools 0.4.0: microlp**, a MIP solver in Rust, by name
  (`solver => 'microlp'`). `ortools_core` can be built with it alone, without the
  C++ of HiGHS (`--no-default-features --features microlp`).
- **pg_ortools 0.4.0: models in the background.** `solve_model_async` reads the
  rows with the caller's rights and returns a job; the worker solves it without
  running any of the model's SQL. `model_result(job)` gives the result.
- **pg_feature 0.6.0: batched, parallel, resumable matrix builds.**
  `synthesize_features(..., build => false)` defines the features and creates
  the empty matrix; `CALL pgft.build_matrix(project, workers, batch_size)`
  fills it in batches of cutoffs, one transaction each, on the calling session
  and dynamic background workers, with progress NOTICEs. A failing batch
  stops the build with its error; calling again resumes.
  `pgft.start_build` does it in the background (it plans and returns; the
  build starts when the transaction commits), `pgft.build_status(project)`
  reports status, batches, rows, rows/s, elapsed time and an ETA from any
  session, `pgft.stop_build` stops it at once for a later resume (the
  batches in progress roll back). Build processes end on SIGTERM inside a
  statement too, so they never hold up a server shutdown.
  **Running aggregations**: with one cutoff per event at its own time, the
  all-time parent aggregations over the events themselves run as window
  functions (one sorted pass per parent) instead of rescanning each parent's
  history per event, n²/2 rows for a parent of n events; same values
  (`pg_feature.running_aggregates`, on by default). Windowed `count`, `sum`,
  `mean`, `std`, `percent_true` and `time_since_last` run in the same pass,
  summed in `numeric` so the frames slide in linear time (a `float8` sum
  has no inverse transition: Postgres re-adds the frame for every row).
  `start_build`'s coordinator and workers compute the running tables
  together, one parent group per process at a time; with cutoffs for under
  half the events, the groups read only those events' parents. A child
  table without an index on its parent key gets a NOTICE with the
  `CREATE INDEX` it needs (the per-row subqueries and `_live` scan it
  whole otherwise).
  `build_status` shows the phase (`planning`, `running aggregates`,
  `batches`, `finishing`, `done`); the batches collect the pruning
  statistics, so finishing no longer scans the whole matrix. On 400k Sparkov
  transactions it builds in 3.5 minutes where the single statement ran for
  over 35 without finishing (PostgreSQL does not run the matrix's lateral
  subqueries in parallel workers).

- **pg_feature 0.6.0: `export_matrix`, a DuckDB engine for feature
  experiments.** `pgft.export_matrix(project, export_columns)` computes the
  project's matrix with an embedded DuckDB and writes it, with the target's
  `export_columns`, as an Arrow IPC file that pg_augur trains on
  memory-mapped. The same values as `build_matrix` (parity tests over every
  primitive); the input is read straight into Arrow by a DestReceiver; a
  cancel returns at once. `pg_feature.duckdb_memory_limit` (default a
  quarter of RAM) and `pg_feature.export_dir`. An export that needs more
  memory fails and says what to do (more memory, a sample of the cutoffs,
  or spilling); it spills to disk only up to `pg_feature.duckdb_spill_limit`
  (default `0`, off), with a NOTICE of how much, and its spill files go with
  it (a cancelled export used to leave tens of GB behind).
  Windowed `num_unique` runs as a DuckDB window aggregate (it was a lateral
  join, quadratic in a parent's rows), and a running group of more than 16
  features is computed in chunks of 16: IEEE-CIS (590k transactions, 224
  features) needed over 30 GB, and spilled 70 GB before. On 982k UK sales (108
  features, 61k rows): 7.8 s. Design: `design/pg_feature/duckdb-engine.md`.

- **pg_feature 0.6.0: `keep_features`.** `pgft.keep_features(project,
  features)` keeps only the named features (and what a kept window ratio or
  deviation is computed from): the rest leave the matrix and its views, with
  nothing recomputed, and later builds compute only those. For the features
  a feature experiment found useful (pg_augur's `explain` ranking).

### Changed
- **DuckDB 2.0.1, deltalake 1.1.** pg_feature's DuckDB engine moves from
  DuckDB 1.2.2 to 2.0.1 (`duckdb` 1.20001, arrow 60) and drops its 1.2
  workarounds (the C API to interrupt a query, 2048-row appends). Olist's
  matrix for 500 orders: 616 s on 1.2.2; all 95,818 orders on 2.0.1: 7 s.
  Home Credit (307k applicants, 58M input rows, 451 features), which spilled
  tens of GB on 1.2.2: 28 s. pg_delta 0.3.5 moves to `deltalake` 1.1 (from 0.22), arrow 59
  and object_store 0.13, which let the workspace take a `chrono` >= 0.4.40;
  pg_streaming 0.3.7's `parquet` parser to parquet 59.
- **pg_feature 0.6.0**: the matrix is a table instead of a materialized
  view; `CALL pgft.build_matrix(project)` replaces `REFRESH MATERIALIZED
  VIEW`, and `if_exists => 'replace'` replaces a 0.5.0 materialized view.
  `prune` drops the pruned features' columns instead of building the matrix a
  second time. `synthesize_features` stores its arguments
  (`feature_matrices.params`) so a build can plan again; projects made before
  0.6.0 need `synthesize_features` again before `build_matrix`.

### Fixed
- **pg_ortools 0.4.0: no plans that silently ignore rules.** MIP read only
  linear rules and local search only typed constraints, and `auto` chose between
  them by size alone. Every solver now reads both forms, and pins. **This can
  turn a wrong plan into an error**: a problem that relied on a rule being
  ignored will honour it or fail. An objective given in both forms must be the
  same goal.
- **pg_ortools 0.4.0: a pin keeps its place.** Local search froze a pinned item
  wherever it had first put it, and MIP ignored pins.
- **pg_ortools 0.4.0: `group_balance` needs `groups`**, the group of each item.
  It took the name of a column it could not read, and was then ignored.
- **pg_ortools 0.4.0: a faster local search**, on the shared model. It takes any
  linear rule and a cost per pair, starts from the current plan given to
  `pin_current`, and can be cancelled. Solutions no longer have `iterations`.
- **pg_ortools 0.4.0: `auto` uses MIP up to 200,000 variables** (was 500):
  HiGHS proved the optimum of a 144,000-variable roster in 10 s.
- **pg_ortools 0.4.0: "infeasible" names the rule** when one can never hold.
- **pg_ortools 0.4.0: the time limit applies to MIP.** `solver_time_limit` and a
  job's `time_limit_seconds` never reached HiGHS. It now stops there with the
  best solution found, or an error when it has none.
- **pg_ortools 0.4.0: statuses say what was proven.** A MIP solution without a
  proof (time limit, greedy) is `FEASIBLE`, not `OPTIMAL`; local search that
  finds nothing is `UNKNOWN`, not `INFEASIBLE`.
- **pg_ortools 0.4.0: MIP plans are checked before they are returned.** Every plan
  is tested against the problem's bounds and constraints; one that breaks a rule
  is an error naming it. `ortools_core` now solves through one solver-neutral
  `Model` (design/pg_ortools/model.md), with HiGHS as its first solver.
- **pg_ortools 0.4.0: the `local_search` strategy works in the worker.** It was
  documented but failed as unknown.

## v0.8.1 — 2026-12-15

Extension versions: pg_sheet 0.4.1.

### Fixed
- **pg_sheet 0.4.1**: a sheet kept the source columns it was made with. A
  column dropped or renamed in the source table stayed in the sheet, so its
  merged view could no longer be built, and one added never appeared.
  `rebuild_sheet` now takes the source table's columns as they are: gone ones
  leave, new ones join, and input and formula columns (with their cells) stay,
  also when a new source column has the same name as one.

## v0.8.0 — 2026-12-14

Extension versions: pg_feature 0.5.0, pg_prob 0.4.0, pg_sheet 0.4.0. pg_feature
and pg_sheet now need PostgreSQL 18.

### Fixed
- **pg_delta, pg_xarray**: the FDW validators were declared returning nothing,
  where PostgreSQL calls every C function as returning a `Datum`. Harmless on
  x86-64 in practice, a trap ("indirect call type mismatch") on WebAssembly.
  They now return `(Datum) 0`. No catalog change, so no version bump.

### Added
- **WASIX builds of pg_prob and pg_ortools** (for hexon's WASIX carrier):
  `pg_bgworker` and pg_ortools no longer use `libc` signal masks or
  `std::process::id()` on `wasm32-wasi`; the workspace builds against
  matroidbe/pgrx (pgrx 0.16.1 plus the 32-bit `Datum` fixes, identical on
  64-bit targets).

### Changed
- **pg_feature 0.5.0**: the default aggregations (`agg_primitives` NULL, GUC
  unset) add `time_since_last` and `time_since_first`, for children with a
  time index: recency and tenure. On Online Retail II churn the old defaults
  had no "days since last purchase", the strongest signal there. Depth 2 no
  longer sums time aggregations (`orders_SUM_items_TIME_SINCE_LAST` measured
  nothing), and stacks the grandchild's time aggregations only under a
  child without a time index: under a timed child (an invoice's lines)
  they restated the child's own times.

### Fixed
- **pg_prob 0.4.0**: `correlate` failed with `type "dist" does not exist` unless
  `pgprob` was on the search_path (pgrx looked the type up by its bare name to
  build a `dist[]`).
- **pg_sheet 0.4.0**: `PREDICT` read pg_augur's answer wrongly: it is JSON
  text, and a class comes as its place in the model's classes. A model's
  formula-column features are now computed before the prediction.
- **pg_prob 0.4.0**: `sum`, `min`, `max` and `avg` over `dist` failed past about
  50 rows (`failed to decode CBOR: RecursionLimitExceeded`). They now build one
  flat node, and 10,000 rows take about a second.
- **pg_prob 0.4.0**: `covariance` and `correlation` sampled each dist on its own,
  so they were always about 0 (and warned that they were deprecated). They now
  draw both in the same run and show the dependence through `shared` inputs and
  `correlate` groups.
- **pg_prob 0.4.0**: an undefined run (`x / 0`, `sqrt` of a negative) made the
  mean NaN and scrambled the percentiles. Statistics now leave such runs out, and
  `summarize` counts them in `nan`. `percentile` with `n <= 0` errors instead of
  failing on an empty sample.

### Added
- **pg_feature 0.5.0** (needs PostgreSQL 18). New `synthesize_features` options,
  all off by default and appended after the existing parameters:
  - `max_interesting_values`, `where_primitives`: conditional aggregations over
    the frequent values of a categorical column, e.g.
    `orders_COUNT_WHERE_status_refunded`. `set_interesting_values` pins a
    column's values by hand.
  - `window_ratios`: short over next-longer window ratios of count, sum and mean
    features, e.g. `orders_COUNT_30d_PER_90d`.
  - `agg_trans_primitives`: aggregations of transformed child columns, e.g.
    `orders_PERCENT_TRUE_ordered_at_IS_WEEKEND`, `orders_MODE_ordered_at_HOUR`.
  - `parents`: features of the tables the target references: transforms of their
    columns (`customers_signup_TIME_SINCE`) and their aggregations of their
    children (`customers_orders_COUNT`, the target row itself excluded).
  - `prune`: drop constant and duplicate features from the matrix.
  - `novelty_columns`: first-time-seen counts against the parent's history, e.g.
    `accounts_events_COUNT_SAME_device_id`.
  - `deviations`: a row's value against its parent's history, e.g.
    `amount_ZSCORE_accounts_events_30d`.
  - `ignore_columns`: keep labels and other leaky columns out of every primitive.
  - With `parents`, siblings get conditional aggregations too, e.g.
    `accounts_events_COUNT_WHERE_type_password_reset_1hour`.
  - `num_unique` now also counts a child's foreign keys to other tables
    (`orders_NUM_UNIQUE_merchant_id`). Calls that list `num_unique` get these
    extra columns, in column order.
  - Geographic features from PostGIS `geometry`/`geography` columns (PostGIS
    stays optional): `add_spatial_relationship` aggregates the rows of another
    table within a radius (`stores_WITHIN_1km_COUNT`) and the distance to the
    nearest one (`stores_NEAREST_DISTANCE`); with `parents`, the distance to the
    parent (`location_DISTANCE_accounts_home`) and travel from the previous row
    (`location_SPEED_PREV_accounts`). `same_columns` restricts spatial
    aggregations to rows sharing this row's value, e.g. the mean price of houses
    of the same type nearby (`houses_WITHIN_1km_MEAN_price_SAME_cluster`).
  - `set_time_index(table, column, known_after => '1 day')`: a row feeds
    features only at cutoffs at least that long after its time, e.g. a sale
    registered the day after it (sales of the same day stay out of each
    other's features). `list_time_indexes` returns it.
- **examples/king-county**: comparable sales on 21,613 real house sales,
  under a random and a time split.
- **pg_sheet 0.4.0**: models. `set_model` and `train_model` learn a column of
  a sheet from others with pg_augur: formula columns as features, per-column
  transforms for pg_augur's pipeline, the rows of a filter, AutoML by default.
  `read_model` gives the metrics, the algorithms compared and SHAP importance
  per feature.
- **pg_sheet 0.4.0**: models on big sheets. Training stores every row's
  prediction in one pass (`pgsheet._scores`, pg_augur's `predict_batch`), and
  `PREDICT` reads it through a join while a row's inputs are unchanged; a query
  that uses no prediction no longer makes any. Above 50,000 rows to learn from,
  `train_model` trains in pg_augur's worker (`background`, pg_augur 0.5.0) and
  `read_model` shows and finishes it. On a million rows: a count with a
  `PREDICT` column went from about 7 minutes to 25 ms, reading two prediction
  columns from about 14 minutes to 2.5 s. A stored prediction records the
  source row's version (`xmin:ctid`); an edited cell drops it; a changed
  formula or named value has every row checked again by its inputs.
- **pg_sheet 0.4.0**: models are tested on the newest rows by a date column if
  asked (`split_by`), with `test` and `folds` to set; their predictions for rows
  not yet known are remembered and checked against what happens
  (`read_model`'s `live`, `watch_models()` with notices on worse results and
  drift).
- **pg_sheet 0.4.0**: filters. A filter is JSON (values from a list, blanks,
  comparisons, between, text, top and bottom N, above average, periods such as
  "this quarter", with `all` and `any`) that `filter_sql` checks and compiles to
  SQL. Saved filters per sheet (`set_filter`), suggestions per column with row
  counts (`suggest_filters`), and simulations of the rows of a filter.
- **pg_prob 0.4.0**: `shared(id, dist)` draws an input once per run, wherever it
  appears, so `d - d` is 0.
- **pg_prob 0.4.0**: `correlate(id, dists, correlations)` returns correlated
  inputs (Gaussian copula) that keep their own distributions, and arithmetic on
  them carries the correlation into totals and probabilities.
  `joint_samples(dists, n, seed)` returns runs of several dists drawn together.
- **pg_prob 0.4.0**: `inputs(dist)` lists the distinct uncertain inputs of a
  model, with `uses` and independent `draws` per run. `draws > 1` shows an input
  written more than once without `shared`.

### Changed
- **pg_sheet 0.4.0** needs PostgreSQL 18 and changes how sheets behave:
  - Source columns are read-only: `set_value` and `set_formula` reject them.
    Sheets that already override source values keep doing so after the upgrade.
  - The merged view has real column types instead of text, so `get_data` returns
    numbers as JSON numbers. `set_value` rejects a value that does not fit its
    column, and an unknown or formula column.
  - The merged view is `security_invoker`. Readers need SELECT on the source and
    overlay tables, and row-level security on both applies to them.
  - Formulas give Excel's results (precedence, rounding, case-insensitive text,
    empty cells as 0), and an error leaves one cell empty instead of failing the
    query. Formulas that cannot match Excel are refused with the reason.

  Existing sheets keep their old view until a column changes or
  `pgsheet.rebuild_sheet(name)` runs; the update itself only sets
  `security_invoker`.

  - Every sheet has an owner role. Only its members change what the sheet is:
    columns, formulas, filter, pivots and charts. Applications that change
    sheets as another role (Eidos's `app_user`) must own the sheet or be in its
    owner. `cell_history` and `sheet_changes` return more columns, and
    `set_value`, `set_formula`, `clear_cell`, `add_formula` and `set_name` take a
    `reason`.

### Added
- **pg_sheet 0.4.0**: uncertain values and predictions. With pg_prob, `SIM.*`
  formulas make distributions, and `SIM.MEAN`, `PERCENTILE` and `PROB_ABOVE` give
  numbers from them, the same on every read; a `dist` column takes one per cell;
  pivots total them; snapshots keep the forecasts. With pg_augur, `PREDICT` and
  `PREDICT.PROBA` use a deployed model, and `check_models()` tells owners when
  another is deployed. Both are optional. The app shows a cell's range, its
  histogram and the chance above a number. Simulations, next to pivots and
  charts (`set_simulation`, `read_simulation`), show how sure a column's total
  is, per group and against a target, and which rows drive the uncertainty.
- **pg_sheet 0.4.0**: a record of every change of a cell and of a definition,
  with the database role and an optional reason, that nobody but a superuser
  can change; `require_reason` per sheet. DDL that would break a sheet is
  refused and names the sheets' owners (`pg_sheet.allow_source_ddl` lets it
  through); owners get notices (`notices()`, `NOTIFY pg_sheet`). The app shows a
  cell's history, asks for reasons and shows notices.

### Security
- **pg_sheet 0.4.0**: `PUBLIC` could write all of pg_sheet's tables, so any
  database user could change any sheet, including its filter, which is SQL that
  runs with the rights of whoever reads the sheet. Row-level security now lets
  only a sheet's owners change it, and the record of changes is written by
  triggers only.
- **pg_sheet 0.4.0**: column names, sheet names and column types went into SQL
  unquoted. Whoever could call `add_formula` or `add_column` could run SQL as the
  functions' owner where these are SECURITY DEFINER, as Eidos makes them. The
  merged view read the source table with its owner's rights, bypassing row-level
  security.

### Fixed
- **pg_sheet 0.4.0**: formula columns can use overlay columns and other formula
  columns, which the README's quick start did and failed. They are calculated
  from the shown values. Renaming a column updates the formulas that use it, and
  dropping one in use is refused.
- **pg_sheet 0.4.0**: `pg_dump` left out every sheet's definition, so a restored
  database had the cells but no sheets. It now includes them, and the list of
  snapshots.
- **pg_sheet 0.4.0**: `restore` left formula cells empty. It now calculates them
  again, from the current source data. A cell formula whose result does not fit
  its column leaves the cell empty instead of failing.

### Added
- **pg_sheet 0.4.0**: about 465 of Excel's functions, over the own row, whole
  columns (`{{revenue}}`) and other sheets (`{{prices}{sku}}`), calculated by
  IronCalc inside the database. Imported files keep their lookups between
  worksheets as live formulas.
- **pg_sheet 0.4.0**: pivots. `set_pivot` stores which columns go to rows,
  columns and values; `read_pivot` gives the table with subtotals from the
  current data, `pivot_rows` the rows behind a number, and the view
  `_pivot_<name>` suits charts and SQL. The app has a field list to drag from.
  Exported files hold them as Excel pivot tables; pivot tables in imported
  files become pivots.
- **pg_sheet 0.4.0**: charts of a sheet or a pivot: column, bar, line, area,
  pie and scatter. `set_chart` stores the kind and what it shows, `read_chart`
  gives the data. The app draws them and has a panel to change them. Exported
  files hold them as Excel charts, pivot charts for pivots; charts in imported
  or re-imported files become charts.
- **pg_sheet 0.4.0**: named values, such as a VAT rate, that formulas use as
  `$vat_rate`: `set_name`, `drop_name`, `list_names`. A change shows at once in
  every sheet. On import, single cells next to a table (`$H$1`, `Inputs!$B$2`, a
  name defined in the file) become named values, and totals below a table stay
  live.
- **pg_sheet 0.4.0**: edit a sheet in Excel. `export_sheet` returns an `.xlsx`
  file, `reimport_sheet` applies its formulas and inputs to the live data and
  refuses a file in which source data was changed. `expire_exports` removes old
  exports.
- **pg-sheet-app** (`crates/sheet_app`): a local web app for pg_sheet. A
  spreadsheet over live tables, with formulas, key figures per column, and Excel
  files in and out.
- **pg_sheet 0.4.0**: `import_xlsx` makes Postgres tables and sheets from an
  Excel file. Formula columns become calculated columns where possible, and the
  report lists everything that was changed or left out.
- **`scripts/check-upgrade-chains.sh`** (CI, lint job): every released version
  of every extension — each `sql/released/` baseline and the version at the
  last tag, pg_ml included — must have an upgrade script chain to the current
  version, or a reasoned line in `scripts/upgrade-reinstall-only.txt`; the
  tag's version must have been frozen. Every extension passes today, so the
  list is empty. Consumers that update in place (hexon's entrypoint, `eidos
  setup`) rely on these chains.

## v0.7.7 — 2026-12-09

Extension versions: eidos_oauth 0.4.1. Its upgrade script is empty (Rust only);
the 0.4.0 → 0.4.1 upgrade matches a fresh install.

### Fixed
- **eidos_oauth 0.4.1**: verifying an identity provider's RS256/ES256 token in
  SQL (`oauth_validate_token`, which eidos's `_eidos.jwt_verify` calls) now
  fetches the key set from `eidos_oauth.jwks_url` when the backend's cache is
  empty, older than `eidos_oauth.jwks_cache_seconds` or lacks the token's
  `kid`. It used to read only the cache, which nothing filled in a pooled
  backend, so every external token failed with "No key with kid=… in JWKS
  cache". An unknown `kid` costs at most one fetch per 10 s per backend; a
  failed fetch keeps using a key already cached; a successful one replaces the
  set, so a key the provider dropped stops verifying. The OAUTHBEARER
  validator uses the same path. No catalog change.
- **pg_image**: `make setup-onnx` downloads ONNX Runtime 1.23.0 from
  Microsoft's NuGet package, checked against a pinned sha256. The GitHub release
  URL answers 404. The library is byte-identical. On aarch64 it now picks
  `linux-arm64`, the package's name for it.

## v0.7.6 — 2026-11-22

Extension versions: eidos_oauth 0.4.0. Its upgrade script adds three functions.

**eidos_oauth signs tokens (0.4.0).** Three new functions let a database mint
RS256 access tokens that other resource servers verify from a published JWKS
(matroidbe/eidos#322). `jwt_rsa_generate(bits)` returns a PKCS#8 PEM private
key and its public JWK, whose `kid` is the RFC 7638 thumbprint.
`jwt_sign_rs256(private_pem, kid, claims)` returns a compact JWS.
`jwt_verify_rs256(jwk, token)` checks the signature only and returns false,
never an error, for anything other than a valid RS256 signature (`alg: none`
and `HS256` included). The extension keeps no key: the caller passes it in.
Signing uses ring, whose private-key operation is constant-time. The upgrade
script adds the three functions. eidos_oauth's tests now run in CI, and its
JWT tests no longer race the JWKS cache tests.

## v0.7.5 — 2026-11-03

Extension versions: pg_mqtt 0.4.4, pg_image 0.3.1, pg_git 0.3.5,
pg_currency 0.3.1, pg_streaming 0.3.6. pg_mqtt's upgrade script adds columns,
pg_image's recreates the PostGIS bridge; the others have empty upgrade scripts.

**pg_streaming reads OPC UA (0.3.6).** A new `opcua` input connector
subscribes to an OPC UA server (security none, anonymous). It emits one record
per DataChange notification (`kind`, `name`, `node_id`, `namespace_uri`,
`value`, `status`, `status_code`, `source_ts`, `server_ts`), plus records when
the link comes up or is lost. Nodes are string NodeIds or browse paths from
the Objects folder, resolved again on every connect. A lost session ends the
stream, and the pipeline reconnects after `reconnect_interval`, up to
`max_consecutive_failures`. Its crypto is pure Rust, with no OpenSSL.
Design: design/pg_streaming/connectors.md.

**pg_mqtt: a slow subscriber no longer loses QoS 1 and 2 messages silently.**
Its queue used to drop the newest messages once 1,024 waited, whatever their
QoS (a load test lost 186 QoS 1 messages to one subscriber of 64 publishers).
Now each subscriber has one bounded queue (`pg_mqtt.max_queued_messages`,
default 10,000): when it is full, the oldest QoS 0 message is dropped and
counted, and a subscriber whose queue is full of QoS 1/2 messages is
disconnected with 0x97 Quota exceeded instead of losing any. Publishers are
never slowed down by a slow subscriber. Session takeover reaches the old
connection even when its queue is full.

**pg_mqtt: PUBLISHes are stored in batches.** One transaction per message
capped a worker at about 2,000-3,000 messages a second. Connections now queue
PUBLISHes for the worker's main thread, which stores whatever has queued in one
transaction (group commit: no timer, batches grow with load) and answers each
after the commit, so PUBACK/PUBREC and forwarding still follow storage. QoS 1
went from about 2,800 to 28,700 messages a second with four clients, and to
56,400 with eight, on a laptop. A row that does not fit its typed table now
fails only its own message (0x80) instead of being dropped silently. A full
queue stops the broker reading from publishers. `examples/mqtt_load.rs` is the
load generator.

**pg_mqtt 0.4.4: MQTT 3.1.1 and the MQTT 5 features a UNS needs.** What
Sparkplug B needs from a broker (NDEATH as a Will, the host's retained STATE,
QoS 1), and what the Eclipse Paho interoperability suites check for everyday
clients:
- MQTT 3.1.1 clients (protocol level 4) next to MQTT 5 ones: many gateways and
  Sparkplug edge nodes speak 3.1.1. Messages cross versions; a 3.1.1
  subscriber gets them without properties.
- Last Will, published when a connection ends without DISCONNECT, on DISCONNECT
  0x04, on a keep-alive timeout (now enforced: 1.5 × keep-alive) and on session
  takeover (DISCONNECT 0x8E to the old connection).
- Retained messages in `pgmqtt.retained`, sent to new subscriptions per Retain
  Handling, with Retain As Published.
- QoS 1 and 2 in both directions, within each side's Receive Maximum; a STRICT
  typed topic that rejects a payload answers 0x99 instead of dropping it
  silently.
- PUBLISH and Will properties forwarded to subscribers, and No Local.
- Wildcards no longer match `$` topics; invalid filters and `$share/` are
  refused in the SUBACK.
- Sessions end with their connection: CONNACK answers a Session Expiry Interval
  with 0 and Session Present is always 0. Subscriptions used to outlive the
  connection without anything being queued for them.
- Correlation data (property 0x09) is read as binary, not UTF-8.

`extensions/pg_mqtt/tests/compliance/` runs both Paho suites against a profile
that lists, test by test, what is still missing (persistent sessions, shared
subscriptions, subscription identifiers, topic aliases). The upgrade script adds
`retained.qos`/`properties`, `subscriptions.retain_as_published`/`no_local` and
`outbox.qos`/`retain`/`properties`/`origin_client`.

**pg_solid and pg_xarray ship as Linuxbrew bottles again.** v0.7.4's
linux-amd64 bottles of both were Debian builds: pg_solid linked Debian 12's
OCCT 7.6, which an eidos install does not have, and pg_xarray had no NetCDF or
GRIB reader. The release workflow now builds both on Linuxbrew, against the
`matroidbe/eidos` tap's `eidos-opencascade@7.9`, `eidos-hdf5@1.14` and
`eidos-netcdf@4.9`, next to pg_ml, and the Debian bottler skips all three.
The Linuxbrew image now builds on Ubuntu 24.04 (glibc 2.39): the tap's Linux
keg bottles need glibc 2.38+ at build time, which Debian 12 does not have. The
ordinary bottles stay on Debian 12. v0.7.3's and v0.7.4's Linuxbrew builds of
both were made by hand; v0.7.4's replaced its Debian assets on 2026-10-26.

**Fixes from macOS reports.**
- pg_image 0.3.1: `CREATE EXTENSION pg_image` no longer fails with `type
  "geometry" does not exist` when PostGIS is already installed. The GPS bridge
  now schema-qualifies PostGIS's names. `ALTER EXTENSION pg_image UPDATE` also
  adds `img_gps_point`/`img_gps_pointz` to databases that got PostGIS after
  pg_image (#181).
- pg_git 0.3.5: with `pg_git.default_repo_path` unset, `git_init` without a
  path creates the repo under `<data directory>/pg_git`, not `/var/lib/pg_git`.
  The old path does not exist on macOS (#182).
- pg_currency 0.3.1: `set_rate` on the base currency (`pgcurrency.base_currency`,
  default USD) raises an error instead of storing a rate that conversions
  ignore. To enter rates against EUR, set the GUC to `EUR` (#183).

**darwin bottles declare the kegs they link (#165, #190).** The release
workflow's pgx (pgbrew 04dd8ad) records each linked Homebrew keg in
`bottle.json` `requires`: pg_solid needs `eidos-opencascade@7.9`, pg_xarray
needs `eidos-hdf5@1.14` and `eidos-netcdf@4.9`, and pg_ml needs
`eidos-python@3.11`. `pgx install --bottle` now refuses such a bottle when the
keg is missing, or installs it with `--install-deps`, instead of
`CREATE EXTENSION` failing with "Library not loaded". v0.7.4's darwin bottles
have no `requires`.

**CI links the system OpenSSL (#188).** `openssl-sys` picked up an OpenSSL 4
from one runner's environment, and pg_delta's test binary could not load it.
`setup-pgrx` now pins the distro's libssl-dev.

## v0.7.4 — 2026-10-26

Extension versions: pg_kafka 0.3.4, pg_s3 0.3.4, pg_git 0.3.4, pg_delta 0.3.4,
pg_mqtt 0.4.3, pg_ml 0.3.5, pg_ortools 0.3.5, pg_streaming 0.3.5. No SQL
changes; each has an empty upgrade script.

**A signal no longer crashes the server through a worker's threads.** pgrx's
bgworker signal handlers call into PostgreSQL, and panic ("postgres FFI may not
be called from multiple threads") when the kernel delivers the signal to any
thread but the worker's main one. A SIGHUP is enough, and pg_aurum sends one on
every pipeline deploy. On a rayon thread the panic aborts the process and the
postmaster restarts every session on the server. Threads a worker creates now
start with every signal blocked (`pg_bgworker::with_signals_blocked`):

- pg_kafka, pg_s3, pg_mqtt and pg_git: their server's tokio runtime.
- pg_ml and pg_ortools: each job (Python, BLAS, OpenMP and solver threads).
- pg_delta and pg_streaming: each tick (tokio's blocking pool, connector bridges).

**pg_ml is bottled for linux-amd64 (#179).** The release workflow builds it
on Linuxbrew, against the `matroidbe/eidos` tap's `eidos-python@3.11` and
`eidos-postgresql@18`, as the darwin-arm64 bottle is. v0.7.4's was built by
hand from the tag: the workflow's Linuxbrew step failed twice (checkout's
persisted token hid the private tap, then `brew tap` of a local path failed on
overlayfs), both fixed after the release.

**Linuxbrew recipes for pg_solid and pg_xarray (#180).**
`build-linuxbrew-bottles.sh` builds them against the tap's
`eidos-opencascade@7.9`, `eidos-hdf5@1.14` and `eidos-netcdf@4.9`. The release
still ships their Debian bottles; the Linuxbrew ones are built by hand
(design/bottles). pg_solid now links `TKXSBase` for every OCCT, which GNU ld
needs.

## v0.7.3 — 2026-10-20

**pg_feature reworked against Featuretools (0.4.0, #168).** The matrix, `_train`
and `_live` are now rendered by one generator from the same per-feature SQL
expressions, so a model never scores on features computed differently from
the ones it was trained on (`_live` counted `COUNT(*)` where the matrix counted
`COUNT(col)`).

- **`cutoff_interval`:** the generated `pgft._cutoffs_<project>` table is kept.
  Dropping it with CASCADE used to take the matrix and `_train` with it.
- **Depth 2:** depth-2 features are now computed (child ⋈ grandchild, inner
  then outer aggregation). Before, `_train` selected columns the matrix did
  not have.
- **Windows** now apply with no cutoff or a single cutoff, where they were
  silently all-time. Target rows are filtered by the target's time index.
- **Column order** follows feature order. Names over 63 bytes get a hash
  suffix, and duplicate or unknown primitive names are an error.
- **New primitives:** `median`, `any`, `all`, `first`, `last`, `trend`, and
  more (`pgft.list_primitives()`).
- **Registry functions** (`add_relationship`, `remove_relationship`,
  `remove_time_index`, `discover_*`) work as the first write of a
  transaction. Before, they failed with "INSERT is not allowed in a
  non-volatile function".
- **`discover_time_indexes`** no longer fails on its own query, and prefers
  `created_at`-style columns over `updated_at`.
- **`discover_relationships`** finds foreign keys whose parent table is in
  another schema. It no longer cross-products composite keys, which it now
  skips.
- **`make_temporal_cutoffs`:** `num_windows` works, and a dependent matrix is
  no longer dropped (no CASCADE).
- **`avg_time_between`** works on `date` time indexes.
- **Keyword columns** such as `desc` are quoted.
- **`tables`:** the filter always includes the target.
- **Input validation:** conflicting or non-positive cutoff options, bad
  windows and unknown `target_id`s are rejected up front.

**pg_ml runs on macOS and can be bottled there (0.3.4).** The embedded
interpreter gets the venv's `PYTHONEXECUTABLE`, so joblib/loky workers no
longer exit at once. The Python lock resolves for darwin-arm64: PyCaret's
`[full]` extras minus catboost, which has no macOS wheel. XGBoost and LightGBM
need Homebrew's `libomp`. A bottle built against a fixed Python creates its
runtime venv on that interpreter, in `<data directory>/pg_ml/venv`.

**Every extension builds on macOS.** pgrx cdylibs link with
`-undefined dynamic_lookup` on Apple targets. The upgrade-path and bottle
scripts run on macOS.

**darwin-arm64 bottles are built in CI.** The release workflow builds and
verifies a darwin-arm64 bottle of every extension on a GitHub-hosted
`macos-15` runner, next to the linux-amd64 ones. The release carries one
`SHA256SUMS` for both targets. pg_solid, pg_xarray and pg_ml link the pinned
kegs of the `matroidbe/eidos` tap (`eidos-opencascade@7.9`, `eidos-hdf5@1.14`
and `eidos-netcdf@4.9`, `eidos-python@3.11`), which `brew upgrade` does not
replace.

**CI tests each tree once.** A commit whose files already passed CI, reached
through another branch or merge commit, skips the suite (design/ci).

Extension versions: pg_feature 0.4.0, pg_ml 0.3.4. Every other extension is
unchanged from v0.7.2.

## v0.7.2 — 2026-10-15

**Idle background workers no longer write WAL.** An idle server committed
~490 empty transactions a second — ~22 KB/s of WAL (≈2 GB a day) and 42 million
transaction IDs a day pushed toward wraparound vacuum, with no data changing.
pgrx's `Spi::get_one*` / `Spi::run*` / `SpiClient::update` take a transaction ID
before running anything, so every poll — even a read, even an `UPDATE …
RETURNING` claim that matches nothing — ended in a commit record. Polls now run
through `pg_bgworker::spi` (and the same change in `pg_spi`'s bridge executor),
which runs statements `read_only = false` without that step: PostgreSQL takes an
ID only when a row is written.

- pg_streaming (0.3.4): executor and coordinator ticks and input polls (table,
  Kafka topic, CDC) and the CEP expiry. Executors now back off while no pipeline
  takes in records, doubling from `pg_streaming.poll_interval_ms` (10 ms) up to
  the new `pg_streaming.idle_poll_interval_ms` (250 ms) — 400 polls a second
  idle became 16.
- pg_mqtt (0.4.2), pg_kafka (0.3.3), pg_s3 (0.3.3), pg_git (0.3.3): reads
  through the SPI bridge — pg_mqtt's 50 ms outbox fan-out poll, Kafka fetch
  long-polls. Their main loops also slept only 1 ms between checks for a
  request (~1,000 wakeups a second per worker); a request now sets the worker's
  latch (`SpiBridge::waking_worker`) and the loop sleeps up to 100 ms between.
- pg_ml (0.3.3), pg_ortools (0.3.4), pg_swarm (0.3.3): the job / task claim of
  an idle worker.

## v0.7.1 — 2026-10-14

**pg_mqtt publishes from SQL to a typed topic over a table with no `id` (0.4.1).**
`mqtt_publish()` to a topic made by `mqtt_create_typed_topic_from_table()`
failed with `column "id" does not exist` when the table has no `id` column — a
timeseries table keyed by time, for instance — because the insert always ended
in `RETURNING id`. It now returns the `id` only when the column exists and 0
otherwise, as an MQTT client's publish to the same topic already did.

Extension versions: pg_mqtt 0.4.1. Every other extension is unchanged from
v0.7.0.

## v0.7.0 — 2026-10-13

**pg_mqtt delivers every publish to every subscriber (0.4.0).** Two paths
never reached a subscriber before (#26):

- `mqtt_publish()` from SQL only stored the message.
- With `pg_mqtt.worker_count > 1` (default 4) an MQTT publish reached only the
  subscribers on the publisher's worker.

Messages now fan out through a new unlogged `pgmqtt.outbox` table that every
worker polls every 50 ms (design/pg_mqtt/fanout.md).

- A SQL publish is delivered when its transaction commits. It is never
  delivered if the transaction rolls back.
- A long-running write transaction elsewhere in the cluster delays fan-out
  until it ends.
- `mqtt_publish()` also no longer fails on payloads containing a backslash
  sequence such as `\x41`.

**pg_prob draws fresh random values per row (0.3.1).** `sample`, `samples`,
`summarize`, `mean`, `percentile`, `variance`, `stddev`, the `prob_*`
functions, `covariance`, `correlation`, `correlated_pair` and
`correlated_sample` were IMMUTABLE. PostgreSQL therefore folded an unseeded
call with constant arguments into one value for the whole query. They are
VOLATILE now, and a seeded call is still reproducible (#146).

`pert(min, mode, max)` with the mode at the midpoint sampled almost only the
two ends. It now uses the standard PERT Beta parameters (#152).

**pg_xarray georeferences TELEMAC meshes and serves them to web maps (0.5.0).**

- **SELAFIN origin:** the reader applies the file's IPARAM origin.
- **`register_file(…, transform)`:** takes a 2D affine in `ST_Affine` order
  that maps a mesh's local frame into its SRID. Registering again with another
  transform moves the mesh, and the mesh extent moves with it.
- **Faster registration:** a SELAFIN mesh registers with two set-based
  statements instead of one per node and cell. On Malpasset that cut 85 s
  to 2 s.
- **WMS GetMap parameters:** `COLORSCALERANGE`, `BELOWMINCOLOR` and
  `ABOVEMAXCOLOR` (ncWMS names). `xarray_to_png` gains matching `below_min` /
  `above_max` options.
- **Capabilities:** `EX_GeographicBoundingBox` is now in degrees.
- **CORS:** every response carries `Access-Control-Allow-Origin: *`.

**CI fixes:**

- pg_mqtt's integration tests run on a random free MQTT port, because the
  broker binds with SO_REUSEPORT and a second pg_mqtt on a fixed port
  silently took a share of the test connections.
- New clippy 1.98 lints are fixed in pg_streaming and pg_xarray. The
  pg_streaming change is lint-only, so it is still 0.3.3.

Extension versions: pg_mqtt 0.4.0, pg_prob 0.3.1, pg_xarray 0.5.0. Every
other extension is unchanged from v0.6.0.

## v0.6.0 — 2026-10-09

**pg_streaming reads a raw zone (0.3.3).** The opendal source can now serve
as the reader for an engine-neutral raw zone: immutable Parquet and Zarr on
S3 that several engines ingest and replay from.

- `parse_as: parquet` emits one record per row. GeoParquet WKB comes out as hex.
- `order: lexicographic` keeps a constant-size cursor that resumes mid-file.
  An unreadable file stops the stream, so later files cannot overtake it.
- `parse_as: listing` emits one record per new file, for N-D arrays that
  pg_xarray indexes in place.
- Every file record carries `source_file` / `source_row`, so a target can
  drop duplicates when a stream is replayed.
- `pgstreams.replay(name, after)` rewinds a stopped pipeline. S3 support is
  now built in by default.
- Private S3 for the arrays lane is not supported yet (design/pg_streaming/connectors.md).

**pg_solid reads an IFC model's true north (0.4.0).** A new
`ifc_true_north(path)` returns a model's
`IfcGeometricRepresentationContext.TrueNorth` direction and the local axes'
rotation, in the same convention as `ifc_map_conversion.rotation_deg`. IFC2x3
has no `IfcMapConversion`, so this is the only orientation such a file carries.
`solid_georeference` to 4326 / 4978 now applies it when a file has no map
conversion; before, those models came out with local Y taken as north
(matroidbe/eidos#719).

Extension versions: pg_solid 0.4.0, pg_streaming 0.3.3. Every other extension
is unchanged from v0.5.1.

## v0.5.1 — 2026-10-07

**pg_ortools local search solves rosters.** Local search assigns each item
exactly one slot; a roster is the other way round — every shift gets exactly
one employee, and an employee takes many shifts. A new typed constraint
`assignment` with `{"each": "slot"}` declares that shape: the loader hands the
engine the transposed problem and maps the solution back, with constraint
configs staying in the caller's terms (`no_overlap` becomes a slot-conflict
rule, `skill_match` is transposed, costs move sides, `pin_current` is per
slot; `group_balance` is refused). A typed constraint whose config does not
parse now fails the solve instead of being skipped. The design doc's
typed-constraint tables, which documented field-name configs the parser never
read, now give the real shapes (design/pg_ortools/metaheuristic.md).

pg_git's integration test serves git-HTTP on a free port instead of a fixed
5433, which collided with a PostgreSQL on the same host.

Extension versions: pg_ortools 0.3.3 (ortools_core 0.3.1). Every other
extension is unchanged from v0.5.0.

## v0.5.0 — 2026-10-05

**Supervised background workers.** Every extension with background workers
now supervises them (design/bgworker-supervision). After a failure a worker
backs off (5s, doubling to 60s); after `<ext>.max_worker_failures`
consecutive failures (default 10, `0` = never give up) it stays idle in a
`failed` state until `SELECT <schema>.reset_workers()` (superuser) or a
server restart. `<schema>.worker_status()` shows each worker's state, failure
count, restarts and last failure reason. A worker stopped on purpose
(SIGTERM, disabled) is not counted, and 60s of healthy running resets the
count.

**pg_kafka advertised listener.** New `pg_kafka.advertised_port` for clients
that reach the broker through a remapped port (NAT, proxy, a container
publishing 9092 elsewhere). An unset `pg_kafka.advertised_host` now means the
address the client connected to, never `0.0.0.0`. Both follow
`pg_reload_conf()`, including on open connections
(design/pg_kafka/advertised-listener).

**pg_ml installs a locked Python environment.** `make install` and
`pgml.setup_venv()` install the hashed export of `uv.lock` embedded in the
extension, so every venv has exactly the packages that were tested
(design/pg_ml/python-environment).

Extension versions: **pg_delta 0.3.3, pg_git 0.3.2, pg_kafka 0.3.2, pg_ml
0.3.2, pg_mqtt 0.3.2, pg_ortools 0.3.2, pg_s3 0.3.2, pg_streaming 0.3.2,
pg_swarm 0.3.2, pg_xarray 0.4.2**; all others unchanged. Upgrade with
`ALTER EXTENSION <ext> UPDATE`. A server restart is needed for supervision:
it uses shared memory that is set up when the library is preloaded.

### Fixed
- Background workers never applied `pg_reload_conf()`: pgrx only flags
  SIGHUP and nothing reloaded the configuration. `pg_xarray.wms_enabled`,
  documented as toggled by reload, needed a server restart.
- A background worker stopped by `pg_terminate_backend()` or
  `DROP DATABASE … WITH (FORCE)` exited with code 0 and was never started
  again until a server restart. pg_xarray's WMS worker was never restarted
  after any exit.
- `DROP DATABASE` could hang on background workers that waited without
  servicing interrupts (pg_delta, pg_git, pg_ml, pg_streaming, pg_swarm, and
  shared waits in every extension).
- pg_kafka, pg_mqtt, pg_s3, pg_git: a listener that could not bind its port
  left the worker idling; it is now a reported failure that is retried.
- pg_kafka (#125): the advertised host was read once at startup and
  defaulted to `0.0.0.0`, so remote clients could not connect.
- pg_ml: training jobs ran in one transaction, so `training_status()` showed
  `queued` until a job finished and `cancel_training()` waited for the
  training to end. Jobs left running by a worker that died are now failed.
- pg_git: the HTTP worker logged from a tokio thread.
- pg_swarm: the scheduler could take another node's id as its own.
- Tests: integration suites skipped, and so passed, when their server was
  down; `test.sh` now fails instead. pg_git's integration tests had never run.
- CI: the pgrx test cluster has its own port, so other projects' CI on the
  same runner host no longer collides with it.

## v0.4.1 — 2026-10-03

**Background-worker configuration.** Every extension with background workers
reads `<prefix>.database` (pg_delta: `delta.database`; new for pg_delta and
pg_swarm, which always used `postgres`; pg_ortools and pg_ml keep
`solver_database` / `training_database` as deprecated aliases). A worker whose
database does not have the extension yet now logs once and waits for
`CREATE EXTENSION` instead of exiting and being restarted in a loop. Bottles
declare the database and listen addresses in `[postgresql.settings]`, so
`pgx install --configure --set <ext>.database=<db>` (pgbrew) configures them
(design/bgworker-config).

Install bottles with pgx from pgbrew 1b25cc4 or later: `--set` needs
pgbrew#8, and older pgx wrote values such as `0.0.0.0` unquoted into the
conf.d drop-in, which stops PostgreSQL from starting (pgbrew#9).

Extension versions: **pg_delta 0.3.2, pg_git 0.3.1, pg_kafka 0.3.1, pg_mqtt
0.3.1, pg_ml 0.3.1, pg_ortools 0.3.1, pg_s3 0.3.1, pg_streaming 0.3.1,
pg_swarm 0.3.1, pg_xarray 0.4.1**; all others unchanged. Upgrade with
`ALTER EXTENSION <ext> UPDATE`.

### Fixed
- Bottle verification left files in the CI checkout that the runner could
  not delete, failing every later CI run at checkout.
- Bottles: the builder image pins Rust to CI's toolchain, and pgx no longer
  packs a stale install script of an earlier version from the build cache
  (pgbrew#10).

## v0.4.0 — 2026-10-02

**PostgreSQL 18 is the default target.** Every crate's default feature is now
`pg18`, CI builds and tests against PostgreSQL 18, and so do `test.sh` and
`scripts/check-upgrade-path.sh`. Other majors still build with
`--no-default-features --features pgNN` plus the crate's other default
features.

**Prebuilt bottles.** Each release attaches a bottle of every extension except
pg_ml (PostgreSQL 18, linux-amd64, glibc 2.36+) and a `SHA256SUMS` to the
public GitHub release, installable with `pgx install --bottle <url>`
(design/bottles). v0.4.0 is the first release with bottles. The pg_solid
bottle needs OpenCASCADE 7.6 on the host (Debian 12, Ubuntu 24.04).

Extension versions: **pg_delta 0.3.1, pg_sheet 0.3.1, pg_xarray 0.4.0**; all
others unchanged at 0.3.0. Upgrade with `ALTER EXTENSION <ext> UPDATE`.

### Fixed
- pg_delta: the index-mode FDW did not compile against PostgreSQL 18.
- pg_sheet: `create_sheet` failed on databases without an `app_user` role; the
  grants to it are now made only when the role exists.
- pg_xarray: chunks that differ only in their `chunk_key` (Zarr levels and
  spatial tiles of one time step) collapsed into one catalog row. The dedupe
  key now includes `chunk_key`; re-register affected Zarr variables after
  `ALTER EXTENSION pg_xarray UPDATE`.
- CI: pg_image and pg_solid are linted and upgrade-checked again (only pg_ml
  is still skipped), and a reused CI workspace registers the PostgreSQL major
  the crates target.
- Tests: a pg_registry unit test no longer calls into pgrx off the main
  thread, and eidos_oauth's JWKS cache tests no longer race each other.

## v0.3.0 — 2026-10-01

**Upgrade baseline.** v0.3.0 is the last release that replaces extensions in
place without upgrade scripts, and it is where every extension's upgrade chain
starts. Databases on any earlier build — including images built from `develop`
that report `0.2.0` — must `DROP EXTENSION … CASCADE` / `CREATE EXTENSION`
(or dump and restore their data): `ALTER EXTENSION … UPDATE` from 0.2.0 is not
supported because no 0.2.0 SQL state exists in the wild to upgrade from. From
v0.3.0 on, each extension is versioned on its own and every version change
ships a `sql/<ext>--<old>--<new>.sql` upgrade script.

All extensions are at **0.3.0**.

### Removed
- **pg_augur** — now maintained in its own repository (`matroidbe/augur`).

### Added
- **pg_kafka** — consumer-group coordinator (JoinGroup/SyncGroup/Heartbeat/
  LeaveGroup, offset commit/fetch) and admin APIs.
- **pg_ortools** — CP-SAT scheduling engine (pure Rust, via Pumpkin), in the
  default build (`cpsat` feature, on by default): CP scheduling SQL surface,
  async `solve_cp` that is time-bounded and cancellable; Eidos live catalog
  (`eidos_catalog_*`).
- **pg_streaming** — `call` output connector (with `set_role`), Modbus TCP and
  Siemens S7 input connectors, Modbus and S7 write sinks.
- **pg_delta** — index mode: catalog a Delta table's `_delta_log`, prune files,
  and query them in place through the `pg_delta_server` FDW, without copying.
- **pg_ml** — `predict_proba_row`, the by-name probability entry point.
- **pg_fsm** — idempotent seeding via `if_not_exists`.
- **prob_core** — pure-Rust distribution core extracted from pg_prob; pg_prob
  now wraps it.
- `eidos_catalog` contract shipped for pg_prob, pg_solid and pg_ml.
- Background-worker extensions declare their required PostgreSQL configuration;
  pg_solid declares its OpenCASCADE dependency (for pgbrew).

### Fixed
- **pg_spi** — SPI parameters are bound instead of spliced into SQL text
  (SQL-injection fix); correct `rows_affected`, error resilience, and read-only
  SPI selection.
- **pg_ortools** — no panic on infeasible CP scheduling models.
- **pg_streaming** — connector errors no longer crash-loop the executor;
  `set_role` is assumed inside the guarded call.
- **pg_solid** — builds against OCCT 7.6+ and relocatable prefixes.
- Build: machine-specific cargo settings and local patches kept out of the
  committed manifests; clippy clean with `--all-targets` across the workspace.

## v0.2.0 — 2026-06-29

New extensions: pg_xarray, pg_solid, pg_streaming, pg_augur, pg_currency,
pg_sequence, pg_sheet, pg_git, pg_swarm. All extensions bumped to 0.2.0.
Background workers idle on `wait_latch` and absorb `ProcSignalBarrier`, so
`DROP DATABASE` and shutdown no longer hang.

## v0.1.0 — 2025-12-18

Initial release.
