# pg_extensions

> **Status: Proof of Concept**
> This project explores a PostgreSQL-first approach to application infrastructure — bringing compute to data instead of data to compute. It is not production-ready, not supported, and not accepting contributions. APIs will change without notice.

PostgreSQL extensions that bring compute to data. Stop extracting data into external services — run ML, stream processing, optimization, and business logic where your data already lives.

Built with Rust and [pgrx](https://github.com/pgcentralfoundation/pgrx). Standard `CREATE EXTENSION` installation. No forks, no sidecars, no external daemons.

## Extensions

Self-contained tools — no dependencies on other pg_extensions, useful in any context.

### Data & Streaming

| Extension | Description |
|-----------|-------------|
| [pg_kafka](extensions/pg_kafka/) | Kafka protocol server backed by PostgreSQL tables |
| [pg_mqtt](extensions/pg_mqtt/) | MQTT 5.0 and 3.1.1 broker backed by PostgreSQL tables |
| [pg_delta](extensions/pg_delta/) | Bidirectional streaming between PostgreSQL and Delta Lake |
| [pg_s3](extensions/pg_s3/) | S3-compatible object storage with metadata in Postgres, binary on disk |
| [pg_streaming](extensions/pg_streaming/) | Declarative stream-processing engine — sources, transforms, and sinks inside PostgreSQL |
| [pg_registry](extensions/pg_registry/) | JSON Schema registry with Kafka topic binding |

### Intelligence

| Extension | Description |
|-----------|-------------|
| [pg_ml](extensions/pg_ml/) | Machine learning with PyCaret — async training via background worker |
| [pg_feature](extensions/pg_feature/) | Automated feature engineering using Deep Feature Synthesis |
| [pg_prob](extensions/pg_prob/) | Probabilistic data types with Monte Carlo simulation |
| [pg_ortools](extensions/pg_ortools/) | Constraint optimization using HiGHS MIP solver |
| [pg_image](extensions/pg_image/) | Image processing, EXIF extraction, perceptual hashing, ONNX detection |

### Business Logic

| Extension | Description |
|-----------|-------------|
| [pg_fsm](extensions/pg_fsm/) | Transactional finite state machines with guards and triggers |
| [pg_ledger](extensions/pg_ledger/) | Double-entry accounting engine |
| [pg_calendar](extensions/pg_calendar/) | Working calendar with culture-specific holidays and exceptions |
| [pg_uom](extensions/pg_uom/) | Unit of measure conversions with dimensional analysis |
| [pg_currency](extensions/pg_currency/) | Multi-currency exchange rates with base-relative triangulation |
| [pg_sequence](extensions/pg_sequence/) | ERP document numbering — formatted, scoped, auto-incrementing sequences |
| [pg_sheet](extensions/pg_sheet/) | Domain-aware spreadsheet overlays — formulas, snapshots, audit |

### Scientific & Geospatial

| Extension | Description |
|-----------|-------------|
| [pg_xarray](extensions/pg_xarray/) | Catalog & query layer for chunked scientific arrays (NetCDF, Zarr, HDF5, GRIB, COG, SELAFIN) over object storage |
| [pg_solid](extensions/pg_solid/) | 3D solid geometry (CAD/BIM) powered by OpenCASCADE — STEP/IGES/IFC import, GiST spatial index, glTF export |

### Infrastructure

| Extension | Description |
|-----------|-------------|
| [eidos_oauth](extensions/eidos_oauth/) | OAuth 2.0 / JWT validator module |
| [pg_git](extensions/pg_git/) | Git version control backed by PostgreSQL tables |
| [pg_swarm](extensions/pg_swarm/) | Distributed task-processing swarm with background workers |

## Quick Start

### Prerequisites

- PostgreSQL 18 (the default target; pg_sheet and pg_feature need it). For 14–17, build with
  `--no-default-features --features pgNN` plus the crate's other default
  features (pg_ortools: `--features "pgNN cpsat"`), or let `pgx install` do it
- Rust toolchain ([rustup](https://rustup.rs/))
- [cargo-pgrx](https://github.com/pgcentralfoundation/pgrx)

### Installation

#### Prebuilt bottles (no compiler)

Every release attaches a prebuilt bottle of each extension for
PostgreSQL 18 on linux-amd64 (glibc 2.36+: Debian 12+, Ubuntu 24.04+, the
official `postgres:18` images) to the
[public release](https://github.com/matroidbe/pg_extensions-releases/releases).
Install one with [pgbrew](https://github.com/matroidbe/pgbrew)'s `pgx` (from
pgbrew `1b25cc4` or later: `go install github.com/matroidbe/pgbrew/cmd/pgx@main`);
the file name carries the extension's own version:

```bash
pgx install --configure --set pg_kafka.database=app --bottle \
  https://github.com/matroidbe/pg_extensions-releases/releases/download/vX.Y.Z/pg_kafka-<version>-pg18-linux-amd64.tar.gz
```

The linux-amd64 pg_ml bottle (from v0.7.3) is the exception to that host list: it embeds
the (private) `matroidbe/eidos` tap's Python and runs only in that tap's Linuxbrew
`eidos-postgresql@18`, with `eidos-python@3.11` installed.

`--configure` writes the server settings the extension needs to a conf.d
drop-in: `shared_preload_libraries`, and for extensions with background
workers the database they connect to (`<prefix>.database`, default
`postgres`) and where they listen. `--set` overrides any of them; the
workers wait until `CREATE EXTENSION` has run in that database.

Background workers are supervised. A worker that keeps failing (a port
already in use, for example) backs off between retries, and after
`<prefix>.max_worker_failures` failures in a row (default 10) it stops in a
`failed` state. `SELECT * FROM <schema>.worker_status()` shows why; fix the
cause, then run `SELECT <schema>.reset_workers()` (design/bgworker-supervision).

Each release's `SHA256SUMS` covers its bottles. Runtime libraries are not bundled: pg_solid needs
OpenCASCADE 7.6 (Debian 12 / Ubuntu 24.04; build from source against 7.8),
pg_xarray needs PostGIS, and pg_image's ONNX functions need ONNX Runtime.

Releases from v0.7.2 also carry darwin-arm64 bottles (Apple Silicon, macOS 14+; Intel Macs build
from source). These link Homebrew's libraries at their versioned paths. In v0.7.2 the pg_solid
bottle needs exactly the Homebrew `opencascade` it was built against (7.9.x): after `brew upgrade
opencascade` moves to another version, `CREATE EXTENSION pg_solid` fails with "Library not
loaded"; build pg_solid from source (`pgx install <checkout>/extensions/pg_solid`) or install the
bottle of a later release. Later releases build their darwin bottles in CI, and pg_solid, pg_xarray
and pg_ml link the pinned kegs of the (private) `matroidbe/eidos` Homebrew tap, which `brew
upgrade` does not replace; `pgx install --bottle <url> --install-deps` installs the keg. pgx
refuses a bottle whose linked libraries are missing, so a mismatch shows up at install time rather
than at `CREATE EXTENSION`.

#### From source

```bash
cargo install cargo-pgrx
cargo pgrx init

git clone https://github.com/matroidbe/pg_extensions.git
cd pg_extensions

# Build and install any extension
cd extensions/pg_kafka
cargo pgrx install --release
```

The committed `.cargo/config.toml` holds only settings that are true for every
clone. Machine-specific ones — mold, sccache, a pinned libclang — belong in
your own `~/.cargo/config.toml`; `.cargo/config.toml.example`
has them ready to copy, and explains why cargo cannot make them conditional on
the host.

```sql
CREATE EXTENSION pg_kafka;

SELECT pgkafka.create_topic('events');
SELECT pgkafka.produce('events', '{"event": "test"}'::bytea);
-- Connect any Kafka client to localhost:9092
```

## Architecture

Every extension runs inside PostgreSQL — no external processes. Network-facing extensions (pg_kafka, pg_mqtt, pg_s3, pg_xarray) use background workers with async I/O via Tokio.

```
PostgreSQL
├── pg_kafka     ── Kafka protocol ──── Kafka clients
├── pg_mqtt      ── MQTT 5.0 ───────── IoT devices
├── pg_s3        ── S3 REST API ────── S3 clients
├── pg_delta     ── Delta Lake ─────── Cloud storage (S3/Azure/GCS)
├── pg_xarray    ── WMS / arrays ───── Scientific data (NetCDF/Zarr/GRIB)
├── pg_ml        ── PyCaret ────────── ML models
├── pg_solid     ── OpenCASCADE ────── 3D CAD / BIM (STEP/IFC/glTF)
├── pg_fsm       ─┐
├── pg_ledger     │ Business logic extensions
├── pg_calendar   │ operate on PostgreSQL tables
├── pg_uom       ─┘
│
└── PostgreSQL Tables (single source of truth)
```

## Status

This is a proof of concept demonstrating the "PostgreSQL as application platform" approach. It exists to show what's possible, not to provide production software.

- **Not production-ready** — expect bugs, missing features, and breaking changes
- **Not supported** — no issue tracking, no SLA, no guarantees
- **Not open to contributions** — source is available for learning and evaluation

If the approach interests you, watch the repo for releases.

## License

**Matroid Source Available License v1.0** — See [LICENSE](LICENSE)

Free for internal use. If you run Postgres with these extensions to operate your own business — go ahead. If you want to build a commercial product or service on top of them, you need a commercial license.

For commercial licensing: tom@matroid.be
