//! The DuckDB engine (design: duckdb-engine.md): a project's input tables
//! read into Arrow, the matrix computed by an embedded DuckDB, written as an
//! Arrow IPC file

use std::sync::Arc;

use arrow::array::{
    ArrayRef, BooleanBuilder, Date32Builder, Float64Builder, Int64Builder, StringBuilder,
    TimestampMicrosecondBuilder,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use arrow::record_batch::RecordBatch;
use pgrx::prelude::*;

use crate::schema::{get_table_columns, quote_identifier, ColumnInfo, PgType, TableRef};
use crate::sql_gen::CutoffSpec;
use crate::PgFeatureError;

/// Rows per Arrow record batch read from a table
const BATCH_ROWS: i64 = 65_536;

/// Appends Arrow batches to a DuckDB table (duckdb-rs splits each batch
/// into data chunks of DuckDB's vector size)
pub(crate) fn append_batches(
    app: &mut duckdb::Appender,
    batches: impl IntoIterator<Item = RecordBatch>,
) -> duckdb::Result<()> {
    for b in batches {
        app.append_record_batch(b)?;
    }
    Ok(())
}

/// How a Postgres column travels into Arrow: the SQL that reads it as one of
/// four transfer types, and the Arrow type it becomes
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Transfer {
    /// The SELECT expression for column `c`, with `{c}` for the quoted name
    pub sql: &'static str,
    pub arrow: DataType,
}

/// The transfer of a column; `None` for types the engine does not read
/// (PostGIS: spatial features stay on the Postgres engine)
pub(crate) fn transfer(col: &ColumnInfo) -> Option<Transfer> {
    let dt = col.data_type.trim().to_lowercase();
    let (sql, arrow) = match col.pg_type {
        PgType::Integer => ("({c})::int8", DataType::Int64),
        PgType::Numeric => ("({c})::float8", DataType::Float64),
        PgType::Boolean => ("({c})::bool", DataType::Boolean),
        PgType::Date => ("(({c}) - DATE '1970-01-01')::int8", DataType::Date32),
        PgType::Timestamp => (
            "(EXTRACT(EPOCH FROM ({c})) * 1000000)::int8",
            DataType::Timestamp(
                TimeUnit::Microsecond,
                (dt.contains("with time zone") || dt == "timestamptz").then(|| "UTC".into()),
            ),
        ),
        PgType::Geometry | PgType::Geography => return None,
        PgType::Text | PgType::Time | PgType::Json | PgType::Array | PgType::Other => {
            ("({c})::text", DataType::Utf8)
        }
    };
    Some(Transfer { sql, arrow })
}

/// The SELECT that reads `columns` of `table` in their transfer types
pub(crate) fn read_sql(table: &TableRef, columns: &[ColumnInfo]) -> Result<String, String> {
    let exprs = columns
        .iter()
        .map(|c| {
            transfer(c)
                .map(|t| t.sql.replace("{c}", &quote_identifier(&c.name)))
                .ok_or_else(|| {
                    format!(
                        "the duckdb engine does not read {}.{} ({})",
                        table.name, c.name, c.data_type
                    )
                })
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(format!(
        "SELECT {} FROM {}",
        exprs.join(", "),
        table.sql_identifier()
    ))
}

/// The Arrow schema of `columns` (all nullable)
pub(crate) fn arrow_schema(columns: &[ColumnInfo]) -> Result<SchemaRef, String> {
    let fields = columns
        .iter()
        .map(|c| {
            transfer(c)
                .map(|t| Field::new(&c.name, t.arrow, true))
                .ok_or_else(|| format!("unsupported column {} ({})", c.name, c.data_type))
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Arc::new(Schema::new(fields)))
}

enum Builder {
    Int(Int64Builder),
    Float(Float64Builder),
    Bool(BooleanBuilder),
    Text(StringBuilder),
    Date(Date32Builder),
    Ts(TimestampMicrosecondBuilder, Option<Arc<str>>),
}

impl Builder {
    fn new(t: &DataType) -> Self {
        match t {
            DataType::Int64 => Builder::Int(Int64Builder::new()),
            DataType::Float64 => Builder::Float(Float64Builder::new()),
            DataType::Boolean => Builder::Bool(BooleanBuilder::new()),
            DataType::Date32 => Builder::Date(Date32Builder::new()),
            DataType::Timestamp(_, tz) => {
                Builder::Ts(TimestampMicrosecondBuilder::new(), tz.clone())
            }
            _ => Builder::Text(StringBuilder::new()),
        }
    }

    /// Append one value of its transfer type (int8, float8 and the int8
    /// days and microseconds are by value; text is detoasted and read in
    /// place: the database encoding is UTF-8, checked before reading)
    ///
    /// # Safety
    /// `d` is a datum of this builder's transfer type, from the current row
    unsafe fn push_datum(&mut self, d: pg_sys::Datum, null: bool) {
        if null {
            match self {
                Builder::Int(b) => b.append_null(),
                Builder::Float(b) => b.append_null(),
                Builder::Bool(b) => b.append_null(),
                Builder::Text(b) => b.append_null(),
                Builder::Date(b) => b.append_null(),
                Builder::Ts(b, _) => b.append_null(),
            }
            return;
        }
        match self {
            Builder::Int(b) => b.append_value(d.value() as i64),
            Builder::Float(b) => b.append_value(f64::from_bits(d.value() as u64)),
            Builder::Bool(b) => b.append_value(d.value() != 0),
            Builder::Date(b) => b.append_value(d.value() as i64 as i32),
            Builder::Ts(b, _) => b.append_value(d.value() as i64),
            Builder::Text(b) => {
                let v = pg_sys::pg_detoast_datum_packed(d.cast_mut_ptr());
                let len = pgrx::varlena::varsize_any_exhdr(v);
                let data = pgrx::varlena::vardata_any(v) as *const u8;
                b.append_value(std::str::from_utf8_unchecked(std::slice::from_raw_parts(
                    data, len,
                )));
            }
        }
    }

    fn finish(&mut self) -> ArrayRef {
        match self {
            Builder::Int(b) => Arc::new(b.finish()),
            Builder::Float(b) => Arc::new(b.finish()),
            Builder::Bool(b) => Arc::new(b.finish()),
            Builder::Text(b) => Arc::new(b.finish()),
            Builder::Date(b) => Arc::new(b.finish()),
            Builder::Ts(b, tz) => Arc::new(b.finish().with_timezone_opt(tz.clone())),
        }
    }
}

/// What the receiver fills: the open builders and the sealed batches
struct Collect {
    schema: SchemaRef,
    builders: Vec<Builder>,
    rows: usize,
    batches: Vec<RecordBatch>,
}

impl Collect {
    fn seal(&mut self) {
        if self.rows == 0 {
            return;
        }
        let arrays = self.builders.iter_mut().map(Builder::finish).collect();
        let batch = RecordBatch::try_new(self.schema.clone(), arrays)
            .unwrap_or_else(|e| pgrx::error!("pg_feature: arrow batch: {}", e));
        self.batches.push(batch);
        self.rows = 0;
    }
}

/// A DestReceiver the executor hands each row to: its values go straight
/// into the Arrow builders, with no tuple copied
#[repr(C)]
struct ArrowDest {
    dest: pg_sys::DestReceiver,
    collect: *mut Collect,
}

#[pg_guard]
unsafe extern "C-unwind" fn arrow_receive(
    slot: *mut pg_sys::TupleTableSlot,
    dest: *mut pg_sys::DestReceiver,
) -> bool {
    let collect = &mut *(*(dest as *mut ArrowDest)).collect;
    let natts = (*(*slot).tts_tupleDescriptor).natts;
    if ((*slot).tts_nvalid as i32) < natts {
        pg_sys::slot_getsomeattrs_int(slot, natts);
    }
    for (i, b) in collect.builders.iter_mut().enumerate() {
        b.push_datum(*(*slot).tts_values.add(i), *(*slot).tts_isnull.add(i));
    }
    collect.rows += 1;
    if collect.rows as i64 == BATCH_ROWS {
        collect.seal();
    }
    true
}

#[pg_guard]
unsafe extern "C-unwind" fn arrow_startup(
    _dest: *mut pg_sys::DestReceiver,
    _operation: std::ffi::c_int,
    _typeinfo: pg_sys::TupleDesc,
) {
}

#[pg_guard]
unsafe extern "C-unwind" fn arrow_noop(_dest: *mut pg_sys::DestReceiver) {}

/// Read `columns` of `table` into Arrow record batches: one conversion per
/// value, by a DestReceiver on the executor (in the current snapshot)
pub(crate) fn load_table(
    table: &TableRef,
    columns: &[ColumnInfo],
) -> Result<(SchemaRef, Vec<RecordBatch>), String> {
    let sql = read_sql(table, columns)?;
    let schema = arrow_schema(columns)?;
    let utf8 = Spi::get_one::<bool>("SELECT current_setting('server_encoding') = 'UTF8'")
        .map_err(|e| e.to_string())?
        .unwrap_or(false);
    if !utf8
        && schema
            .fields()
            .iter()
            .any(|f| f.data_type() == &DataType::Utf8)
    {
        return Err("the duckdb engine reads text from UTF8 databases only".to_string());
    }
    let mut collect = Collect {
        schema: schema.clone(),
        builders: schema
            .fields()
            .iter()
            .map(|f| Builder::new(f.data_type()))
            .collect(),
        rows: 0,
        batches: Vec::new(),
    };
    let mut dest = ArrowDest {
        dest: pg_sys::DestReceiver {
            receiveSlot: Some(arrow_receive),
            rStartup: Some(arrow_startup),
            rShutdown: Some(arrow_noop),
            rDestroy: Some(arrow_noop),
            mydest: pg_sys::CommandDest::DestNone,
        },
        collect: &mut collect,
    };
    let query = std::ffi::CString::new(sql).map_err(|e| e.to_string())?;
    Spi::connect(|_client| {
        // not read-only: a fresh snapshot, which sees what this transaction
        // wrote (read-only reuses the active one)
        let options = pg_sys::SPIExecuteOptions {
            read_only: false,
            dest: &mut dest as *mut ArrowDest as *mut pg_sys::DestReceiver,
            ..Default::default()
        };
        // SAFETY: SPI is connected; dest outlives the call; errors are
        // raised by ereport (longjmp, which pgrx turns into a Rust error)
        let rc = unsafe { pg_sys::SPI_execute_extended(query.as_ptr(), &options) };
        if rc < 0 {
            pgrx::error!(
                "pg_feature: reading {}: SPI error {}",
                table.sql_identifier(),
                rc
            );
        }
    });
    collect.seal();
    Ok((schema, collect.batches))
}

/// An in-memory DuckDB with `threads` threads (0: DuckDB's default). Call
/// with signals blocked: opening starts DuckDB's thread pool
fn open_duckdb(threads: usize) -> duckdb::Result<duckdb::Connection> {
    let mut config = duckdb::Config::default();
    if threads > 0 {
        config = config.threads(threads as i64)?;
    }
    duckdb::Connection::open_in_memory_with_flags(config)
}

/// The spill limit if spilling is allowed: `None` for none or a zero size
fn spill_allowed(limit: Option<&str>) -> Option<&str> {
    limit.filter(|l| {
        let number = l.trim().trim_end_matches(|c: char| c.is_ascii_alphabetic());
        number
            .trim()
            .parse::<f64>()
            .map(|v| v > 0.0)
            .unwrap_or(true)
    })
}

/// The settings an export's DuckDB runs with. Without a spill limit DuckDB
/// gets no temporary directory: past its memory limit a query fails instead
/// of going on, slower, on disk (design: Memory and disk)
fn duckdb_settings(
    timezone: &str,
    memory_limit: &str,
    spill_limit: Option<&str>,
    spill_dir: &std::path::Path,
) -> String {
    let q = |v: &str| v.replace('\'', "''");
    let spill = match spill_allowed(spill_limit) {
        Some(limit) => format!(
            "SET GLOBAL temp_directory = '{}'; SET GLOBAL max_temp_directory_size = '{}';",
            q(&spill_dir.display().to_string()),
            q(limit)
        ),
        None => "SET GLOBAL temp_directory = '';".to_string(),
    };
    format!(
        "SET GLOBAL TimeZone = '{}'; SET GLOBAL memory_limit = '{}'; {} \
         SET GLOBAL preserve_insertion_order = false;",
        q(timezone),
        q(memory_limit),
        spill
    )
}

/// Removes DuckDB's spill files from `dir`, and `dir` if that empties it
fn clear_spill(dir: &std::path::Path) {
    if let Ok(entries) = std::fs::read_dir(dir) {
        for e in entries.flatten() {
            if e.file_name().to_string_lossy().starts_with("duckdb_temp") {
                let _ = std::fs::remove_file(e.path());
            }
        }
    }
    let _ = std::fs::remove_dir(dir);
}

/// Bytes in DuckDB's spill files in `dir`
fn spill_bytes(dir: &std::path::Path) -> u64 {
    std::fs::read_dir(dir)
        .map(|entries| {
            entries
                .flatten()
                .filter_map(|e| e.metadata().ok())
                .map(|m| m.len())
                .sum()
        })
        .unwrap_or(0)
}

/// A DuckDB error as the export reports it: out of memory names the limits
/// and the ways out, with DuckDB's first line (the rest of its advice is
/// about settings the engine owns)
fn explain_duckdb_error(e: &str, memory_limit: &str, spill_limit: Option<&str>) -> String {
    let duck = e.lines().next().unwrap_or(e).trim_end_matches('.');
    // DuckDB words it by the step that hit the limit ("could not allocate
    // block", "failed to allocate data", "failed to pin block", ...), and the
    // appender drops the "Out of Memory Error". All end in "(x/y used)".
    if !e.starts_with("Out of Memory Error") && !duck.ends_with(" used)") {
        return e.to_string();
    }
    let needs = match spill_allowed(spill_limit) {
        None => format!(
            "the matrix needs more memory than pg_feature.duckdb_memory_limit ({memory_limit}), \
             and spilling to disk is off"
        ),
        Some(spill) => format!(
            "the matrix needs more than pg_feature.duckdb_memory_limit ({memory_limit}) and \
             pg_feature.duckdb_spill_limit ({spill}) on disk"
        ),
    };
    format!(
        "{needs}. Raise the memory limit, run on a machine with more memory, export a sample of \
         the cutoffs, or let DuckDB spill to disk, slower (SET pg_feature.duckdb_spill_limit = \
         '100GB'). DuckDB: {duck}"
    )
}

/// DuckDB's type for an Arrow transfer type
fn duck_type(t: &DataType) -> &'static str {
    match t {
        DataType::Int64 => "BIGINT",
        DataType::Float64 => "DOUBLE",
        DataType::Boolean => "BOOLEAN",
        DataType::Date32 => "DATE",
        DataType::Timestamp(_, Some(_)) => "TIMESTAMPTZ",
        DataType::Timestamp(_, None) => "TIMESTAMP",
        _ => "VARCHAR",
    }
}

/// The generator's Postgres SQL in DuckDB's dialect: `numeric` is DuckDB's
/// DECIMAL(18,3), which would round means to 3 decimals; the generator only
/// writes it as a cast of a parenthesized expression, `)::numeric`
pub(crate) fn duckdb_dialect(sql: &str) -> String {
    sql.replace(")::numeric", ")::DOUBLE")
}

/// Whether `sql` reads column `c` (as `alias.c`)
fn reads_column(sql: &str, c: &str) -> bool {
    sql.contains(&format!(".{}", quote_identifier(c)))
}

/// Directory a project's files go in: `pg_feature.export_dir` (default
/// `$PGDATA/pg_feature`) / database / project
fn export_path(project: &str) -> Result<std::path::PathBuf, PgFeatureError> {
    let base = match crate::export_dir() {
        Some(d) => std::path::PathBuf::from(d),
        None => {
            // SAFETY: DataDir is set at postmaster start and never changes
            let data = unsafe { std::ffi::CStr::from_ptr(pg_sys::DataDir) };
            std::path::PathBuf::from(data.to_string_lossy().as_ref()).join("pg_feature")
        }
    };
    let db = Spi::get_one::<String>("SELECT current_database()::text")?.unwrap_or_default();
    // a name, not a path: anything but [A-Za-z0-9_-] becomes _
    let safe = |n: &str| -> String {
        n.chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                    c
                } else {
                    '_'
                }
            })
            .collect()
    };
    Ok(base.join(safe(&db)).join(safe(project)))
}

/// DuckDB's memory limit: `pg_feature.duckdb_memory_limit`, else a quarter
/// of the machine's memory (DuckDB's own default, 80%, is no share to take
/// inside a database server); beyond it DuckDB spills to the export dir
fn duckdb_memory_limit() -> String {
    crate::duckdb_memory_limit().unwrap_or_else(|| {
        let kb = std::fs::read_to_string("/proc/meminfo")
            .ok()
            .and_then(|m| {
                m.lines()
                    .find(|l| l.starts_with("MemTotal:"))
                    .and_then(|l| l.split_whitespace().nth(1)?.parse::<u64>().ok())
            })
            .unwrap_or(16 * 1024 * 1024);
        format!("{}MB", (kb / 4 / 1024).max(1024))
    })
}

/// What the export did, for the NOTICE
struct Done {
    rows: usize,
    load_secs: f64,
    compute_secs: f64,
}

/// Compute a project's matrix with DuckDB and write it, with the target's
/// `export_columns`, as an Arrow IPC file; returns the file's path
pub(crate) fn export_matrix(
    project: &str,
    export_columns: &[String],
    threads: usize,
) -> Result<String, PgFeatureError> {
    let allowed =
        Spi::get_one::<bool>("SELECT pg_has_role(current_user, 'pg_write_server_files', 'USAGE')")?
            .unwrap_or(false);
    if !allowed {
        return Err(PgFeatureError::PermissionDenied(
            "writing files needs pg_write_server_files".to_string(),
        ));
    }
    let started = std::time::Instant::now();
    let (params, plan) = crate::build::defined_plan(project)?;
    // event-time cutoffs: the running (window) form, inline; on DuckDB every
    // frame is near linear, windowed extremes included. Per-row subqueries
    // are decorrelated into range joins, which grow with rows x history
    let mut generator = plan.generator();
    generator.duckdb = true;
    let mut matrix = duckdb_dialect(&generator.select_query(&plan.cutoff));
    // running window starts: Postgres evaluates them, DuckDB gets literals
    if let Some(tick) = plan.event_time_tick {
        for w in params.windows.iter().flatten() {
            let expr = crate::sql_gen::window_start_expr(tick, w);
            if matrix.contains(&expr) {
                let lit = Spi::get_one::<String>(&format!("SELECT ({})::text", expr))?
                    .unwrap_or_default();
                matrix = matrix.replace(&expr, &format!("INTERVAL '{}'", lit.replace('\'', "''")));
            }
        }
    }

    let target_cols = get_table_columns(&plan.target)?;
    for c in export_columns {
        if !target_cols.iter().any(|t| &t.name == c) {
            return Err(PgFeatureError::ColumnNotFound(
                plan.target.name.clone(),
                c.clone(),
            ));
        }
    }
    let exports: Vec<String> = export_columns
        .iter()
        .map(|c| format!(", x.{}", quote_identifier(c)))
        .collect();
    // in a fixed order: a reader that splits by position (pg_augur's seeded
    // split) gets the same rows from the same file
    let order = if plan.per_entity() {
        format!("m.{}, m.cutoff_time", quote_identifier(&plan.target_id))
    } else {
        format!("m.{}", quote_identifier(&plan.target_id))
    };
    let sql = format!(
        "SELECT m.*{} FROM (\n{}\n) m JOIN {} x ON x.{id} = m.{id}\nORDER BY {order}",
        exports.concat(),
        matrix,
        plan.target.sql_identifier(),
        id = quote_identifier(&plan.target_id),
    );

    // the tables the SQL reads, with the columns it reads
    let mut tables: Vec<TableRef> = vec![plan.target.clone()];
    for f in &plan.features {
        for r in f.path.iter().chain(f.up.iter()) {
            for t in [&r.parent, &r.child] {
                if !tables.contains(t) {
                    tables.push(t.clone());
                }
            }
        }
    }
    if let CutoffSpec::PerEntity { table, .. } = &plan.cutoff {
        if !tables.contains(table) {
            tables.push(table.clone());
        }
    }
    tables.retain(|t| sql.contains(&t.sql_identifier()));
    let mut inputs = Vec::new();
    for t in &tables {
        let cols: Vec<ColumnInfo> = get_table_columns(t)?
            .into_iter()
            .filter(|c| {
                reads_column(&sql, &c.name)
                    || (t == &plan.target && export_columns.contains(&c.name))
            })
            .collect();
        let (schema, batches) = load_table(t, &cols).map_err(PgFeatureError::SqlError)?;
        inputs.push((t.clone(), schema, batches));
    }
    let load_secs = started.elapsed().as_secs_f64();
    pgrx::notice!(
        "pg_feature: read {} rows of {} tables into Arrow in {:.1}s; computing with DuckDB",
        inputs
            .iter()
            .map(|(_, _, b)| b.iter().map(|b| b.num_rows()).sum::<usize>())
            .sum::<usize>(),
        inputs.len(),
        load_secs
    );
    let timezone = Spi::get_one::<String>("SELECT current_setting('TimeZone')")?
        .unwrap_or_else(|| "UTC".to_string());
    let dir = export_path(project)?;
    let file = dir.join("matrix.arrow");

    // DuckDB on its own thread (and its pool), signals blocked; this thread
    // stays Postgres's, watching for a cancel or terminate
    let memory_limit = duckdb_memory_limit();
    let spill_limit = crate::duckdb_spill_limit();
    let spill = dir.join("tmp");
    // spill files a crashed export left behind
    clear_spill(&spill);
    let settings = duckdb_settings(&timezone, &memory_limit, spill_limit.as_deref(), &spill);
    let spill_in = spill.clone();
    let (tx, rx) = std::sync::mpsc::channel();
    let path = file.clone();
    // set when the statement is cancelled: the thread then never publishes
    // the file, even if DuckDB finishes before it notices the interrupt
    let cancelled = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let cancelled_in = cancelled.clone();
    let worker = pg_bgworker::with_signals_blocked(|| {
        std::thread::spawn(move || -> Result<Done, String> {
            let e = |e: duckdb::Error| e.to_string();
            let con = open_duckdb(threads).map_err(e)?;
            let _ = tx.send(con.interrupt_handle());
            let rows = (|| -> Result<(usize, f64), String> {
                con.execute_batch(&settings).map_err(e)?;
                for (t, schema, batches) in inputs {
                    let defs: Vec<String> = schema
                        .fields()
                        .iter()
                        .map(|f| {
                            format!(
                                "{} {}",
                                quote_identifier(f.name()),
                                duck_type(f.data_type())
                            )
                        })
                        .collect();
                    con.execute_batch(&format!(
                        "CREATE SCHEMA IF NOT EXISTS {}; CREATE TABLE {} ({});",
                        quote_identifier(&t.schema),
                        t.sql_identifier(),
                        defs.join(", ")
                    ))
                    .map_err(e)?;
                    let mut app = con.appender_to_db(&t.name, &t.schema).map_err(e)?;
                    append_batches(&mut app, batches).map_err(e)?;
                    app.flush().map_err(e)?;
                }
                std::fs::create_dir_all(path.parent().unwrap()).map_err(|e| e.to_string())?;
                // the SQL DuckDB runs, next to the file, to reproduce or inspect it
                std::fs::write(path.with_extension("sql"), &sql).map_err(|e| e.to_string())?;
                let computing = std::time::Instant::now();
                let tmp = path.with_extension("arrow.tmp");
                // a failed or cancelled export leaves no partial file behind
                let write = || -> Result<usize, String> {
                    let mut writer: Option<arrow::ipc::writer::FileWriter<std::fs::File>> = None;
                    let mut rows = 0;
                    let mut stmt = con.prepare(&sql).map_err(e)?;
                    let mut stream = stmt.stream_arrow([]).map_err(e)?;
                    let schema = stream.get_schema();
                    for batch in &mut stream {
                        let batch = batch.map_err(e)?;
                        if writer.is_none() {
                            let out = std::fs::File::create(&tmp).map_err(|e| e.to_string())?;
                            writer = Some(
                                arrow::ipc::writer::FileWriter::try_new(out, &batch.schema())
                                    .map_err(|e| e.to_string())?,
                            );
                        }
                        rows += batch.num_rows();
                        writer
                            .as_mut()
                            .unwrap()
                            .write(&batch)
                            .map_err(|e| e.to_string())?;
                    }
                    let mut writer = match writer {
                        Some(w) => w,
                        // no rows: a file with the schema alone
                        None => arrow::ipc::writer::FileWriter::try_new(
                            std::fs::File::create(&tmp).map_err(|e| e.to_string())?,
                            &schema,
                        )
                        .map_err(|e| e.to_string())?,
                    };
                    writer.finish().map_err(|e| e.to_string())?;
                    if cancelled_in.load(std::sync::atomic::Ordering::SeqCst) {
                        return Err("cancelled".to_string());
                    }
                    std::fs::rename(&tmp, &path).map_err(|e| e.to_string())?;
                    Ok(rows)
                };
                let rows = write().inspect_err(|_| {
                    let _ = std::fs::remove_file(&tmp);
                })?;
                Ok((rows, computing.elapsed().as_secs_f64()))
            })();
            drop(con);
            // the spill files go with the export, however it ended
            clear_spill(&spill_in);
            let (rows, compute_secs) = rows?;
            Ok(Done {
                rows,
                load_secs: 0.0,
                compute_secs,
            })
        })
    });
    let interrupt = rx.recv().ok();
    let mut spilled: u64 = 0;
    let mut sampled = std::time::Instant::now();
    while !worker.is_finished() {
        if sampled.elapsed() >= std::time::Duration::from_secs(1) {
            spilled = spilled.max(spill_bytes(&spill));
            sampled = std::time::Instant::now();
        }
        // SAFETY: flags set by Postgres's signal handlers, read on its thread
        let stop = unsafe { pg_sys::QueryCancelPending != 0 || pg_sys::ProcDiePending != 0 };
        if stop {
            cancelled.store(true, std::sync::atomic::Ordering::SeqCst);
            if let Some(handle) = &interrupt {
                handle.interrupt();
            }
            // DuckDB sees the interrupt between steps of its work, and one
            // step (a large window) can take minutes: wait briefly, then
            // leave the thread to finish alone (it does not touch Postgres,
            // and removes its temporary file); a terminate ends the process
            // and its threads with it
            let waited = std::time::Instant::now();
            while !worker.is_finished() && waited.elapsed() < std::time::Duration::from_secs(2) {
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
            pgrx::check_for_interrupts!();
            return Err(PgFeatureError::SqlError("cancelled".to_string()));
        }
        // other interrupts (catchup, barriers) are handled as usual
        pgrx::check_for_interrupts!();
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    let done = worker
        .join()
        .map_err(|_| PgFeatureError::SqlError("the DuckDB thread panicked".to_string()))?
        .map_err(|e| {
            PgFeatureError::SqlError(format!(
                "duckdb: {}",
                explain_duckdb_error(&e, &memory_limit, spill_limit.as_deref())
            ))
        })?;
    if spilled > 0 {
        pgrx::notice!(
            "pg_feature: DuckDB spilled up to {:.1} GB to {} (pg_feature.duckdb_spill_limit)",
            spilled as f64 / 1e9,
            spill.display()
        );
    }
    let done = Done { load_secs, ..done };
    pgrx::notice!(
        "pg_feature: exported {} rows of '{}' to {}: read {} tables in {:.1}s, DuckDB {:.1}s",
        done.rows,
        project,
        file.display(),
        tables.len(),
        done.load_secs,
        done.compute_secs
    );
    Ok(file.to_string_lossy().into_owned())
}

#[cfg(any(test, feature = "pg_test"))]
#[pgrx::pg_schema]
mod tests {
    use super::*;

    fn col(name: &str, data_type: &str) -> ColumnInfo {
        ColumnInfo {
            name: name.to_string(),
            data_type: data_type.to_string(),
            pg_type: PgType::from_data_type(data_type),
            is_nullable: true,
            ordinal_position: 1,
        }
    }

    #[test]
    fn test_duckdb_dialect_casts_numeric_to_double() {
        assert_eq!(
            duckdb_dialect("(t.amount)::numeric / NULLIF((g0.\"m\")::numeric, 0)"),
            "(t.amount)::DOUBLE / NULLIF((g0.\"m\")::DOUBLE, 0)"
        );
    }

    #[test]
    fn test_transfer_types() {
        let t = |dt: &str| transfer(&col("c", dt)).map(|t| t.arrow);
        assert_eq!(t("integer"), Some(DataType::Int64));
        assert_eq!(t("bigint"), Some(DataType::Int64));
        assert_eq!(t("numeric(10,2)"), Some(DataType::Float64));
        assert_eq!(t("double precision"), Some(DataType::Float64));
        assert_eq!(t("boolean"), Some(DataType::Boolean));
        assert_eq!(t("text"), Some(DataType::Utf8));
        assert_eq!(t("date"), Some(DataType::Date32));
        assert_eq!(
            t("timestamp without time zone"),
            Some(DataType::Timestamp(TimeUnit::Microsecond, None))
        );
        assert_eq!(
            t("timestamp with time zone"),
            Some(DataType::Timestamp(
                TimeUnit::Microsecond,
                Some("UTC".into())
            ))
        );
        assert_eq!(t("geography"), None);
    }

    #[test]
    fn test_read_sql_casts_to_transfer_types() {
        let sql = read_sql(
            &TableRef::new("public", "sales"),
            &[
                col("id", "bigint"),
                col("Sold On", "date"),
                col("price", "numeric"),
            ],
        )
        .unwrap();
        assert_eq!(
            sql,
            "SELECT (id)::int8, ((\"Sold On\") - DATE '1970-01-01')::int8, (price)::float8 \
             FROM public.sales"
        );
        assert!(
            read_sql(&TableRef::new("public", "t"), &[col("g", "geometry")])
                .unwrap_err()
                .contains("does not read")
        );
    }
    use arrow::array::{
        Array, BooleanArray, Date32Array, Float64Array, Int64Array, StringArray,
        TimestampMicrosecondArray,
    };

    /// A DuckDB with `limit` of memory, settings as the engine makes them,
    /// sorting more than fits: (result, the spill directory)
    fn sort_over_the_limit(
        name: &str,
        spill_limit: Option<&str>,
    ) -> (Result<i64, String>, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!("pgft-{}-{}", name, std::process::id()));
        let con = open_duckdb(2).unwrap();
        con.execute_batch(&duckdb_settings("UTC", "60MB", spill_limit, &dir))
            .unwrap();
        con.execute_batch("CREATE TABLE t AS SELECT range i, random() r FROM range(20000000)")
            .map_err(|e| e.to_string())
            .and_then(|_| {
                con.query_row(
                    "SELECT max(n) FROM (SELECT row_number() OVER (ORDER BY r) n FROM t)",
                    [],
                    |r| r.get(0),
                )
                .map_err(|e| e.to_string())
            })
            .map(|n| (Ok(n), dir.clone()))
            .unwrap_or_else(|e| (Err(e), dir.clone()))
    }

    /// Without a spill limit, more than the memory limit is an error, not a
    /// slow export on disk
    #[test]
    fn test_no_spilling_by_default() {
        let (result, dir) = sort_over_the_limit("nospill", None);
        let e = result.unwrap_err();
        assert!(e.starts_with("Out of Memory Error"), "{e}");
        assert!(!dir.exists() || std::fs::read_dir(&dir).unwrap().next().is_none());
    }

    /// With a spill limit, DuckDB spills up to it; the engine removes the
    /// spill files afterwards
    #[test]
    fn test_spilling_when_allowed() {
        let (result, dir) = sort_over_the_limit("spill", Some("4GB"));
        assert_eq!(result.unwrap(), 20_000_000);
        clear_spill(&dir);
        assert!(!dir.exists() || std::fs::read_dir(&dir).unwrap().next().is_none());
    }

    #[test]
    fn test_spill_limit_zero_is_no_spilling() {
        for zero in ["0", "0GB", " 0 MB", "0.0"] {
            assert!(spill_allowed(Some(zero)).is_none(), "{zero}");
        }
        assert_eq!(spill_allowed(Some("50GB")), Some("50GB"));
        assert_eq!(spill_allowed(None), None);
    }

    /// Out of memory names the limits and the ways out, and keeps DuckDB's
    /// first line only (its advice is about settings the engine owns)
    #[test]
    fn test_out_of_memory_says_what_to_do() {
        let duck = "Out of Memory Error: could not allocate block of size 256.0 KiB (57.0 MiB/57.2 MiB used)\n\
                    Database is launched in in-memory mode and no temporary directory is specified.";
        let m = explain_duckdb_error(duck, "8GB", None);
        assert!(m.contains("pg_feature.duckdb_memory_limit (8GB)"), "{m}");
        assert!(m.contains("more memory") && m.contains("sample"), "{m}");
        assert!(m.contains("pg_feature.duckdb_spill_limit"), "{m}");
        assert!(m.ends_with("(57.0 MiB/57.2 MiB used)"), "{m}");
        assert!(!m.contains("temporary directory"), "{m}");

        let m = explain_duckdb_error(
            "Out of Memory Error: failed to offload data block of size 256.0 KiB (28.5 MiB/28.6 MiB used).\n\
             This limit was set by the 'max_temp_directory_size' setting.",
            "8GB",
            Some("50GB"),
        );
        assert!(
            m.contains("(8GB)") && m.contains("duckdb_spill_limit (50GB)"),
            "{m}"
        );

        // Which step hits the limit first differs from run to run, and each
        // has its own words.
        for what in [
            "Failed to append: could not allocate block of size 256.0 KiB (1.0 MiB/976.5 KiB used)",
            "Failed to append: failed to allocate data of size 16.0 KiB (995.9 KiB/976.5 KiB used)",
            "Failed to append: failed to pin block of size 256.0 KiB (900.0 KiB/976.5 KiB used)",
        ] {
            let e = format!("{what}\nDatabase is launched in in-memory mode");
            let m = explain_duckdb_error(&e, "1MB", None);
            let start = "the matrix needs more memory than pg_feature.duckdb_memory_limit (1MB)";
            assert!(m.starts_with(start), "{m}");
            assert!(m.ends_with(what), "{m}");
        }

        assert_eq!(
            explain_duckdb_error("Binder Error: x", "8GB", None),
            "Binder Error: x"
        );
    }

    /// A batch larger than one DuckDB data chunk (2048 rows) is appended
    /// whole: every row, every null, every type the loader produces
    #[test]
    fn test_append_batches_larger_than_a_duckdb_chunk() {
        let n = 5000;
        let schema = Arc::new(Schema::new(vec![
            Field::new("i", DataType::Int64, true),
            Field::new("f", DataType::Float64, true),
            Field::new("b", DataType::Boolean, true),
            Field::new("s", DataType::Utf8, true),
            Field::new("d", DataType::Date32, true),
            Field::new(
                "t",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
        ]));
        let null = |k: usize| k % 7 == 3;
        let i: Int64Array = (0..n).map(|k| (!null(k)).then_some(k as i64)).collect();
        let f: Float64Array = (0..n).map(|k| (!null(k)).then_some(k as f64)).collect();
        let b: BooleanArray = (0..n).map(|k| (!null(k)).then_some(k % 2 == 0)).collect();
        let s: StringArray = (0..n)
            .map(|k| (!null(k)).then(|| format!("row {k}")))
            .collect();
        let d: Date32Array = (0..n).map(|k| (!null(k)).then_some(k as i32)).collect();
        let t = (0..n)
            .map(|k| (!null(k)).then_some(k as i64 * 1_000_000))
            .collect::<TimestampMicrosecondArray>()
            .with_timezone("UTC");
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(i),
                Arc::new(f),
                Arc::new(b),
                Arc::new(s),
                Arc::new(d),
                Arc::new(t),
            ],
        )
        .unwrap();
        let con = duckdb::Connection::open_in_memory().unwrap();
        con.execute_batch(
            "CREATE TABLE x (i BIGINT, f DOUBLE, b BOOLEAN, s VARCHAR, d DATE, t TIMESTAMPTZ)",
        )
        .unwrap();
        let mut app = con.appender("x").unwrap();
        append_batches(&mut app, vec![batch]).unwrap();
        app.flush().unwrap();
        drop(app);
        let valid = (0..n).filter(|&k| !null(k));
        let sum: i64 = valid.clone().map(|k| k as i64).sum();
        let row: (i64, i64, i64, f64, i64, i64, String, i64, i64) = con
            .query_row(
                "SELECT count(*), count(i), sum(i), sum(f), count(*) FILTER (b), \
                 count(s), max(s) FILTER (i = 4999), \
                 max(d - DATE '1970-01-01'), max(epoch(t))::bigint FROM x",
                [],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                        r.get(6)?,
                        r.get(7)?,
                        r.get(8)?,
                    ))
                },
            )
            .unwrap();
        let count = valid.clone().count() as i64;
        let trues = valid.filter(|k| k % 2 == 0).count() as i64;
        assert_eq!(
            row,
            (
                n as i64,
                count,
                sum,
                sum as f64,
                trues,
                count,
                "row 4999".to_string(),
                4999,
                4999
            )
        );
    }

    /// DuckDB runs inside a Postgres backend, its parallel query on several
    /// threads, and the backend carries on afterwards
    #[pg_test]
    fn test_duckdb_runs_in_postgres() {
        let con = pg_bgworker::with_signals_blocked(|| open_duckdb(4)).unwrap();
        let sum: i64 = con
            .query_row("SELECT SUM(i)::BIGINT FROM range(10000000) t(i)", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(sum, 49_999_995_000_000);
        let threads: i64 = con
            .query_row("SELECT current_setting('threads')", [], |r| r.get(0))
            .unwrap();
        assert_eq!(threads, 4);
        drop(con);
        assert_eq!(Spi::get_one::<i32>("SELECT 1").unwrap(), Some(1));
    }

    /// Every transfer type, NULLs, and a table larger than one batch
    #[pg_test]
    fn test_load_table_into_arrow() {
        Spi::run(
            "CREATE TABLE eng_t (id int, amount numeric, ok boolean, name text, d date,
                                 ts timestamp, tz timestamptz);
             SET LOCAL timezone = 'Europe/Brussels';
             INSERT INTO eng_t VALUES
               (1, 2.5, true, 'a', '2024-01-02', '2024-01-02 03:04:05.000006',
                '2024-01-02 03:04:05+01'),
               (2, NULL, NULL, NULL, NULL, NULL, NULL);
             INSERT INTO eng_t (id) SELECT g FROM generate_series(3, 70000) g;",
        )
        .unwrap();
        let cols = crate::schema::get_table_columns(&TableRef::new("public", "eng_t")).unwrap();
        let (schema, batches) = load_table(&TableRef::new("public", "eng_t"), &cols).unwrap();
        assert_eq!(schema.fields().len(), 7);
        assert_eq!(batches.len(), 2, "65,536 rows per batch");
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 70000);
        let b = &batches[0];
        let get = |i: usize| b.column(i).clone();
        let id = get(0);
        let id = id.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!((id.value(0), id.value(1)), (1, 2));
        let amount = get(1);
        let amount = amount.as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(amount.value(0), 2.5);
        assert!(amount.is_null(1));
        let ok = get(2);
        assert!(ok.as_any().downcast_ref::<BooleanArray>().unwrap().value(0));
        let name = get(3);
        assert_eq!(
            name.as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "a"
        );
        let d = get(4);
        // 2024-01-02 is day 19724 since 1970-01-01
        assert_eq!(
            d.as_any().downcast_ref::<Date32Array>().unwrap().value(0),
            19724
        );
        let ts = get(5);
        let ts = ts
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        assert_eq!(ts.value(0), 1_704_164_645_000_006);
        assert_eq!(ts.timezone(), None);
        let tz = get(6);
        let tz = tz
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        // 03:04:05+01 is 02:04:05 UTC
        assert_eq!(tz.value(0), 1_704_161_045_000_000);
        assert_eq!(tz.timezone(), Some("UTC"));
        for i in 1..7 {
            assert!(b.column(i).is_null(1), "column {i} row 2");
        }
    }
}
