//! Convert a Massive CSV(.gz) byte stream into zstd-compressed Parquet.
//!
//! Streaming and parallel, so multi-GB trades/quotes files (13+ GiB gzip per
//! day for stock quotes) never touch a temp CSV file:
//!
//! ```text
//! reader (S3 stream or file) -> gunzip -> chunker (this thread, cuts at '\n')
//!     -> N parser threads (CSV -> Arrow, timestamps normalised)
//!     -> writer thread (re-orders chunks, sortedness check, part files)
//! ```
//!
//! - Columns are matched to the CSV header **by name**. Types: catalog >
//!   stored table types (`_table.json`) > inference from a sample (numbers
//!   widened to Float64), so later rows/days never fail to parse or drift.
//! - Epoch columns (`window_start`, `*_timestamp`) become
//!   `Timestamp(Nanosecond, "UTC")`; the unit is detected once from the
//!   sample's median positive value; overflowing values become NULL.
//! - Aggregates (`ds.sort`) are small and sorted by (ticker, ts) in memory.
//!   Other datasets keep file order; if that order is already (ticker, ts) the
//!   writer detects it for free and reports it, so queries can rely on it.
//! - Output: `part-00000.parquet`, `part-00001.parquet`, ... of at most
//!   `part_rows` rows each, so large days are scanned in parallel.
//! - Assumes no newlines inside quoted fields (true for Massive files).

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufRead, BufReader, Cursor, Read};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::sync_channel;
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result};
use datafusion::arrow::array::{
    Array, ArrayRef, Int64Array, RecordBatch, StringArray, TimestampNanosecondArray,
};
use datafusion::arrow::compute::{
    cast, concat_batches, lexsort_to_indices, take_record_batch, SortColumn, SortOptions,
};
use datafusion::arrow::csv::reader::Format;
use datafusion::arrow::csv::ReaderBuilder;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::basic::{Compression, ZstdLevel};
use datafusion::parquet::file::properties::{EnabledStatistics, WriterProperties};
use datafusion::parquet::schema::types::ColumnPath;
use flate2::read::MultiGzDecoder;

use crate::catalog::Dataset;

const BATCH_ROWS: usize = 64 * 1024;
const ROW_GROUP_ROWS: usize = 256 * 1024;
/// Lines / bytes buffered up front for schema inference and unit detection.
/// (Large enough that a column empty for the first 20k rows usually still
/// gets a real type instead of falling back to text.)
const SAMPLE_LINES: usize = 200_000;
const SAMPLE_BYTES: usize = 32 << 20;
/// Raw CSV bytes per parse task.
const CHUNK_BYTES: usize = 4 << 20;

pub fn ts_type() -> DataType {
    DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum EpochUnit {
    Seconds,
    Millis,
    Micros,
    Nanos,
}

impl EpochUnit {
    /// Guess the unit from a representative epoch value (dates 1973..2286).
    fn detect(v: i64) -> Self {
        let a = v.unsigned_abs();
        if a >= 100_000_000_000_000_000 {
            EpochUnit::Nanos
        } else if a >= 100_000_000_000_000 {
            EpochUnit::Micros
        } else if a >= 100_000_000_000 {
            EpochUnit::Millis
        } else {
            EpochUnit::Seconds
        }
    }
    fn to_nanos_factor(self) -> i64 {
        match self {
            EpochUnit::Seconds => 1_000_000_000,
            EpochUnit::Millis => 1_000_000,
            EpochUnit::Micros => 1_000,
            EpochUnit::Nanos => 1,
        }
    }
}

/// Wrap a reader, transparently gunzipping if it starts with the gzip magic.
pub fn maybe_gunzip<R: Read + Send + 'static>(mut r: R) -> Result<Box<dyn Read + Send>> {
    // Read the 2 magic bytes even if the source returns them one at a time.
    let mut head = Vec::with_capacity(2);
    while head.len() < 2 {
        let mut b = [0u8; 2];
        let n = r.read(&mut b[..2 - head.len()]).context("reading input")?;
        if n == 0 {
            break;
        }
        head.extend_from_slice(&b[..n]);
    }
    let gz = head == [0x1f, 0x8b];
    let r = BufReader::with_capacity(1 << 20, Cursor::new(head).chain(r));
    if gz {
        Ok(Box::new(BufReader::with_capacity(1 << 20, MultiGzDecoder::new(r))))
    } else {
        Ok(Box::new(r))
    }
}

fn open_file(path: &Path) -> Result<Box<dyn Read + Send>> {
    maybe_gunzip(File::open(path).with_context(|| format!("opening {}", path.display()))?)
}

/// Column names from the CSV header line (lower-cased, trimmed, unquoted).
fn parse_header(line: &str) -> Result<Vec<String>> {
    let cols: Vec<String> = line
        .trim_end_matches(['\r', '\n'])
        .split(',')
        .map(|c| c.trim().trim_matches('"').to_ascii_lowercase())
        .collect();
    anyhow::ensure!(!(cols.len() == 1 && cols[0].is_empty()), "empty file or missing header");
    let mut seen = std::collections::HashSet::new();
    for c in &cols {
        anyhow::ensure!(seen.insert(c), "duplicate column `{c}` in header");
    }
    Ok(cols)
}

/// Stable, serialisable type tag for stored column types.
pub fn type_tag(t: &DataType) -> &'static str {
    match t {
        DataType::Int64 => "int64",
        DataType::Float64 => "float64",
        DataType::Boolean => "bool",
        _ => "utf8",
    }
}

pub fn tag_type(tag: &str) -> DataType {
    match tag {
        "int64" => DataType::Int64,
        "float64" => DataType::Float64,
        "bool" => DataType::Boolean,
        _ => DataType::Utf8,
    }
}

/// Widen an inferred type so later rows/days parse: numbers -> Float64,
/// unknown/empty -> Utf8.
fn widen(t: &DataType) -> DataType {
    match t {
        DataType::Int64 | DataType::Float64 => DataType::Float64,
        DataType::Boolean => DataType::Boolean,
        _ => DataType::Utf8,
    }
}

/// Columns whose type is fixed regardless of data.
fn forced_type(ds: &Dataset, name: &str) -> Option<DataType> {
    if Dataset::is_ts_column(name) {
        Some(DataType::Int64)
    } else if matches!(name, "conditions" | "indicators" | "id" | "ticker") {
        Some(DataType::Utf8)
    } else {
        ds.csv_schema
            .as_ref()
            .and_then(|s| s.field_with_name(name).ok().map(|f| f.data_type().clone()))
    }
}

/// Types inferred from the sample for columns not fixed by the catalog,
/// widened (numbers -> Float64). A column empty in the whole (large) sample
/// becomes text: every file of a table must agree on each column's type, so
/// the first file's decision is final even if a later file has numbers there.
fn propose_types(
    ds: &Dataset,
    cols: &[String],
    header_line: &str,
    sample: &[u8],
    stored: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, String>> {
    let needs = cols.iter().any(|c| forced_type(ds, c).is_none() && !stored.contains_key(c));
    if !needs {
        return Ok(BTreeMap::new());
    }
    let text = Cursor::new(header_line.as_bytes()).chain(Cursor::new(sample));
    let (inferred, _) = Format::default()
        .with_header(true)
        .infer_schema(text, None)
        .context("inferring CSV schema")?;
    Ok(cols
        .iter()
        .zip(inferred.fields())
        .filter(|(c, _)| forced_type(ds, c).is_none())
        .map(|(c, f)| {
            let numeric = crate::catalog::is_numeric_column(c);
            let t = if numeric { DataType::Float64 } else { widen(f.data_type()) };
            (c.clone(), type_tag(&t).to_string())
        })
        .collect())
}

/// The CSV read schema, in header order: forced (catalog / timestamps / ids)
/// > the table's stored types > text.
fn build_schema(ds: &Dataset, cols: &[String], types: &BTreeMap<String, String>) -> SchemaRef {
    let fields: Vec<Field> = cols
        .iter()
        .map(|name| {
            let t = forced_type(ds, name)
                .or_else(|| types.get(name).map(|t| tag_type(t)))
                .unwrap_or(DataType::Utf8);
            Field::new(name, t, true)
        })
        .collect();
    Arc::new(Schema::new(fields))
}

/// Column types (non-timestamp) of a read schema, for storing in `_table.json`.
pub fn column_tags(read: &Schema) -> BTreeMap<String, String> {
    read.fields()
        .iter()
        .filter(|f| !Dataset::is_ts_column(f.name()))
        .map(|f| (f.name().clone(), type_tag(f.data_type()).to_string()))
        .collect()
}

fn output_schema(read: &SchemaRef) -> SchemaRef {
    Arc::new(Schema::new(
        read.fields()
            .iter()
            .map(|f| {
                if Dataset::is_ts_column(f.name()) {
                    Field::new(f.name(), ts_type(), true)
                } else {
                    f.as_ref().clone()
                }
            })
            .collect::<Vec<_>>(),
    ))
}

fn csv_reader(
    read: &SchemaRef,
    input: impl Read,
) -> Result<impl Iterator<Item = Result<RecordBatch>>> {
    Ok(ReaderBuilder::new(read.clone())
        .with_header(false)
        .with_batch_size(BATCH_ROWS)
        .build(input)?
        .map(|b| b.map_err(anyhow::Error::from)))
}

/// Converts epoch columns to nanosecond timestamps with per-column units.
#[derive(Clone)]
struct TsNormalizer {
    units: Vec<Option<EpochUnit>>,
    out_schema: SchemaRef,
}

impl TsNormalizer {
    /// Units decided once from the sample (identical for every chunk/thread).
    fn from_sample(read: &SchemaRef, sample: &[u8]) -> Result<Self> {
        let mut values: Vec<Vec<i64>> = vec![vec![]; read.fields().len()];
        for batch in csv_reader(read, Cursor::new(sample))? {
            let batch = batch.context("parsing sample")?;
            for (i, f) in read.fields().iter().enumerate() {
                if Dataset::is_ts_column(f.name()) && values[i].len() < 1001 {
                    let ints = batch.column(i).as_any().downcast_ref::<Int64Array>();
                    if let Some(ints) = ints {
                        values[i].extend(ints.iter().flatten().filter(|v| *v > 0).take(1001));
                    }
                }
            }
        }
        let units = values
            .into_iter()
            .map(|mut v| {
                if v.is_empty() {
                    return None;
                }
                let mid = v.len() / 2;
                let (_, median, _) = v.select_nth_unstable(mid);
                Some(EpochUnit::detect(*median))
            })
            .collect();
        Ok(Self { units, out_schema: output_schema(read) })
    }

    fn apply(&self, batch: RecordBatch) -> Result<RecordBatch> {
        let mut cols: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns());
        for (i, field) in batch.schema().fields().iter().enumerate() {
            let col = batch.column(i);
            if !Dataset::is_ts_column(field.name()) {
                cols.push(col.clone());
                continue;
            }
            let ints = col.as_any().downcast_ref::<Int64Array>().context("ts column not Int64")?;
            let unit = self.units[i].or_else(|| detect_unit(ints)).unwrap_or(EpochUnit::Nanos);
            let factor = unit.to_nanos_factor();
            let scaled: Int64Array = if factor == 1 {
                ints.clone()
            } else {
                // Overflow (garbage values) -> NULL, never a saturated year-2262 timestamp.
                ints.iter().map(|v| v.and_then(|x| x.checked_mul(factor))).collect()
            };
            cols.push(cast(&scaled, &ts_type())?);
        }
        Ok(RecordBatch::try_new(self.out_schema.clone(), cols)?)
    }
}

/// Unit from the median of up to 1001 positive values (ignores 0 / negative
/// sentinels and single outliers). `None` if there is no positive value.
fn detect_unit(ints: &Int64Array) -> Option<EpochUnit> {
    let mut sample: Vec<i64> = ints.iter().flatten().filter(|v| *v > 0).take(1001).collect();
    if sample.is_empty() {
        return None;
    }
    let mid = sample.len() / 2;
    let (_, median, _) = sample.select_nth_unstable(mid);
    Some(EpochUnit::detect(*median))
}

/// Sort key for a schema: `ticker` then the first timestamp column (those present).
pub fn sort_columns(schema: &Schema) -> Vec<String> {
    let mut cols = vec![];
    if schema.index_of("ticker").is_ok() {
        cols.push("ticker".to_string());
    }
    if let Some(f) = schema.fields().iter().find(|f| Dataset::is_ts_column(f.name())) {
        cols.push(f.name().clone());
    }
    cols
}

/// Sort ascending, nulls last (the SQL default) — the engine declares the same order.
fn sort_batch(batch: &RecordBatch) -> Result<RecordBatch> {
    let schema = batch.schema();
    let keys: Vec<SortColumn> = sort_columns(&schema)
        .iter()
        .map(|c| SortColumn {
            values: batch.column(schema.index_of(c).unwrap()).clone(),
            options: Some(SortOptions { descending: false, nulls_first: false }),
        })
        .collect();
    if keys.is_empty() || batch.num_rows() == 0 {
        return Ok(batch.clone());
    }
    let idx = lexsort_to_indices(&keys, None)?;
    Ok(take_record_batch(batch, &idx)?)
}

/// Streams over written batches checking whether rows are in (ticker, ts)
/// ascending order (no NULL keys) — i.e. whether the file can be declared sorted.
struct SortCheck {
    key: Option<(usize, usize)>,
    last: Option<(String, i64)>,
    sorted: bool,
}

impl SortCheck {
    fn new(schema: &Schema) -> Self {
        let ts = schema.fields().iter().position(|f| Dataset::is_ts_column(f.name()));
        let key = schema.index_of("ticker").ok().zip(ts);
        Self { key, last: None, sorted: key.is_some() }
    }

    fn observe(&mut self, b: &RecordBatch) {
        let Some((ti, si)) = self.key else { return };
        if !self.sorted || b.num_rows() == 0 {
            return;
        }
        let (Some(t), Some(ts)) = (
            b.column(ti).as_any().downcast_ref::<StringArray>(),
            b.column(si).as_any().downcast_ref::<TimestampNanosecondArray>(),
        ) else {
            self.sorted = false;
            return;
        };
        if t.null_count() > 0 || ts.null_count() > 0 {
            self.sorted = false;
            return;
        }
        if let Some((lt, lts)) = &self.last {
            if (lt.as_str(), *lts) > (t.value(0), ts.value(0)) {
                self.sorted = false;
                return;
            }
        }
        for i in 1..b.num_rows() {
            if (t.value(i - 1), ts.value(i - 1)) > (t.value(i), ts.value(i)) {
                self.sorted = false;
                return;
            }
        }
        let n = b.num_rows() - 1;
        self.last = Some((t.value(n).to_string(), ts.value(n)));
    }
}

/// Writes batches into `part-NNNNN.parquet` files of at most `part_rows` rows.
struct PartWriter {
    dir: PathBuf,
    schema: SchemaRef,
    part_rows: usize,
    current: Option<ArrowWriter<File>>,
    rows_in_part: usize,
    files: Vec<PathBuf>,
    rows: u64,
}

impl PartWriter {
    fn new(dir: &Path, schema: SchemaRef, part_rows: usize) -> Self {
        Self {
            dir: dir.to_path_buf(),
            schema,
            part_rows: part_rows.max(1),
            current: None,
            rows_in_part: 0,
            files: vec![],
            rows: 0,
        }
    }

    fn props() -> Result<WriterProperties> {
        Ok(WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
            .set_max_row_group_row_count(Some(ROW_GROUP_ROWS))
            // Page-level min/max stats + page index: prune within row groups.
            .set_statistics_enabled(EnabledStatistics::Page)
            // Bloom filter on ticker: fast point lookups even in unsorted trades/quotes.
            .set_column_bloom_filter_enabled(ColumnPath::from("ticker"), true)
            .build())
    }

    fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        if self.current.is_none() {
            let path = self.dir.join(format!("part-{:05}.parquet", self.files.len()));
            let file =
                File::create(&path).with_context(|| format!("creating {}", path.display()))?;
            self.current =
                Some(ArrowWriter::try_new(file, self.schema.clone(), Some(Self::props()?))?);
            self.files.push(path);
            self.rows_in_part = 0;
        }
        self.current.as_mut().unwrap().write(batch)?;
        self.rows_in_part += batch.num_rows();
        self.rows += batch.num_rows() as u64;
        if self.rows_in_part >= self.part_rows {
            self.current.take().unwrap().close()?;
        }
        Ok(())
    }

    /// Close the open part. An empty input still yields one (empty) part so
    /// the day is recorded as present.
    fn finish(mut self) -> Result<(u64, Vec<PathBuf>)> {
        if let Some(w) = self.current.take() {
            w.close()?;
        }
        if self.files.is_empty() {
            let path = self.dir.join("part-00000.parquet");
            ArrowWriter::try_new(File::create(&path)?, self.schema.clone(), Some(Self::props()?))?
                .close()?;
            self.files.push(path);
        }
        // Durable before the staging dir is renamed into the lake.
        for f in &self.files {
            std::fs::OpenOptions::new().write(true).open(f)?.sync_all()?;
        }
        Ok((self.rows, self.files))
    }
}

#[derive(Debug, Clone, Default)]
pub struct ConvertStats {
    pub rows: u64,
    pub parquet_bytes: u64,
    /// Columns every file is sorted by (empty if unsorted).
    pub sorted_by: Vec<String>,
    /// CSV column types used (to store as the table's fixed types).
    pub columns: BTreeMap<String, String>,
    /// Part files written.
    pub files: Vec<PathBuf>,
}

#[derive(Debug, Clone, Copy)]
pub struct ConvertOptions {
    /// Parser threads for unsorted datasets.
    pub threads: usize,
    /// Max rows per Parquet part file.
    pub part_rows: usize,
}

impl Default for ConvertOptions {
    fn default() -> Self {
        Self { threads: 1, part_rows: 32 * 1024 * 1024 }
    }
}

/// Convert a CSV byte stream (already gunzipped, see [`maybe_gunzip`]) into
/// part files in `out_dir`, using `stored` as the table's fixed column types
/// (new columns get inferred types).
pub fn convert_reader(
    ds: &Dataset,
    input: impl Read + Send,
    out_dir: &Path,
    stored: &BTreeMap<String, String>,
    opts: ConvertOptions,
) -> Result<ConvertStats> {
    let mut resolve = |proposed: &BTreeMap<String, String>| {
        let mut t = proposed.clone();
        t.extend(stored.clone()); // stored types win
        Ok(t)
    };
    convert_reader_with(ds, input, out_dir, stored, &mut resolve, opts, None)
}

/// Column name -> type tag (`int64`, `float64`, `utf8`, `bool`).
pub type ColumnTypes = BTreeMap<String, String>;

/// Settles a table's column types: gets this file's proposals, returns the
/// final types (see [`convert_reader_with`]).
pub type TypeResolver<'a> = dyn FnMut(&ColumnTypes) -> Result<ColumnTypes> + 'a;

/// Like [`convert_reader`], but column types are settled by `resolve`: it
/// receives the types inferred from this file's sample (for columns not yet
/// stored) and returns the table's final types. Syncs run it under the lake
/// lock so concurrently converted files of a new table agree on every type.
/// `cancel` stops the conversion between chunks.
pub fn convert_reader_with(
    ds: &Dataset,
    input: impl Read + Send,
    out_dir: &Path,
    stored: &BTreeMap<String, String>,
    resolve: &mut TypeResolver<'_>,
    opts: ConvertOptions,
    cancel: Option<&AtomicBool>,
) -> Result<ConvertStats> {
    std::fs::create_dir_all(out_dir).with_context(|| format!("creating {}", out_dir.display()))?;
    let mut input = BufReader::with_capacity(1 << 20, input);
    let mut header_line = String::new();
    input.read_line(&mut header_line).context("reading CSV header")?;
    let cols = parse_header(&header_line)?;

    let mut sample = Vec::new();
    for _ in 0..SAMPLE_LINES {
        if sample.len() >= SAMPLE_BYTES || input.read_until(b'\n', &mut sample)? == 0 {
            break;
        }
    }
    let proposed = propose_types(ds, &cols, &header_line, &sample, stored)?;
    let types = resolve(&proposed)?;
    let read = build_schema(ds, &cols, &types);
    let norm = TsNormalizer::from_sample(&read, &sample)?;
    let out_schema = norm.out_schema.clone();
    let data = Cursor::new(sample).chain(input);
    let mut writer = PartWriter::new(out_dir, out_schema.clone(), opts.part_rows);
    let cancelled = || cancel.is_some_and(|c| c.load(Ordering::Relaxed));

    let sorted_by = if ds.sort {
        // Aggregates: small; sort the whole day in memory, one part file.
        writer.part_rows = usize::MAX;
        let mut buffered = vec![];
        for batch in csv_reader(&read, data)? {
            anyhow::ensure!(!cancelled(), "cancelled");
            buffered.push(norm.apply(batch?)?);
        }
        if !buffered.is_empty() {
            let all = concat_batches(&out_schema, &buffered)?;
            drop(buffered);
            let sorted = sort_batch(&all)?;
            drop(all);
            let mut off = 0;
            while off < sorted.num_rows() {
                let len = BATCH_ROWS.min(sorted.num_rows() - off);
                writer.write(&sorted.slice(off, len))?;
                off += len;
            }
        }
        sort_columns(&out_schema)
    } else {
        let sorted =
            parallel_convert(&read, &norm, data, &mut writer, opts.threads.max(1), cancel)?;
        if sorted {
            sort_columns(&out_schema)
        } else {
            vec![]
        }
    };
    anyhow::ensure!(!cancelled(), "cancelled");

    let (rows, files) = writer.finish()?;
    let mut parquet_bytes = 0;
    for f in &files {
        parquet_bytes += std::fs::metadata(f)?.len();
    }
    Ok(ConvertStats { rows, parquet_bytes, sorted_by, columns: column_tags(&read), files })
}

/// Chunk -> parallel parse -> ordered write. Returns whether the output is
/// sorted by (ticker, ts).
fn parallel_convert(
    read: &SchemaRef,
    norm: &TsNormalizer,
    mut data: impl Read,
    writer: &mut PartWriter,
    threads: usize,
    cancel: Option<&AtomicBool>,
) -> Result<bool> {
    let mut check = SortCheck::new(&norm.out_schema);
    let (work_tx, work_rx) = sync_channel::<(usize, Vec<u8>)>(threads * 2);
    let work_rx = Arc::new(Mutex::new(work_rx));
    let (res_tx, res_rx) = sync_channel::<(usize, Result<Vec<RecordBatch>>)>(threads * 2);

    std::thread::scope(|s| -> Result<()> {
        for _ in 0..threads {
            let (work_rx, res_tx) = (work_rx.clone(), res_tx.clone());
            s.spawn(move || loop {
                let msg = work_rx.lock().unwrap().recv();
                let Ok((seq, buf)) = msg else { break };
                // A panic in the parser becomes an error for this chunk, so the
                // writer reports it instead of waiting for a chunk that never comes.
                let parsed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    csv_reader(read, Cursor::new(buf))
                        .and_then(|r| r.map(|b| norm.apply(b?)).collect::<Result<Vec<_>>>())
                }))
                .unwrap_or_else(|_| Err(anyhow::anyhow!("CSV parser panicked")))
                .with_context(|| format!("parsing CSV chunk {seq}"));
                if res_tx.send((seq, parsed)).is_err() {
                    break;
                }
            });
        }
        drop(res_tx);
        // Only workers may hold the receiver: if they all stop (e.g. the writer
        // failed), the chunker's next send fails instead of blocking forever.
        drop(work_rx);

        let check = &mut check;
        let writer_thread = s.spawn(move || -> Result<()> {
            let mut next = 0usize;
            let mut pending: BTreeMap<usize, Result<Vec<RecordBatch>>> = BTreeMap::new();
            for (seq, parsed) in res_rx {
                pending.insert(seq, parsed);
                while let Some(parsed) = pending.remove(&next) {
                    for b in parsed? {
                        check.observe(&b);
                        writer.write(&b)?;
                    }
                    next += 1;
                }
            }
            anyhow::ensure!(pending.is_empty(), "internal error: missing CSV chunk {next}");
            Ok(())
        });

        // Chunker: cut the stream at line boundaries.
        let mut seq = 0usize;
        let mut carry: Vec<u8> = Vec::new();
        let read_result = (|| -> Result<()> {
            loop {
                if cancel.is_some_and(|c| c.load(Ordering::Relaxed)) {
                    anyhow::bail!("cancelled");
                }
                let mut buf = std::mem::take(&mut carry);
                let n = (&mut data).take(CHUNK_BYTES as u64).read_to_end(&mut buf)?;
                if n == 0 {
                    if !buf.is_empty() {
                        if !buf.ends_with(b"\n") {
                            buf.push(b'\n');
                        }
                        if work_tx.send((seq, buf)).is_err() {
                            return Ok(()); // writer failed; its error is reported below
                        }
                    }
                    return Ok(());
                }
                match buf.iter().rposition(|b| *b == b'\n') {
                    Some(p) => {
                        carry = buf.split_off(p + 1);
                        if work_tx.send((seq, buf)).is_err() {
                            return Ok(());
                        }
                        seq += 1;
                    }
                    None => carry = buf, // a line longer than a chunk: keep reading
                }
            }
        })();
        drop(work_tx);
        let written =
            writer_thread.join().map_err(|_| anyhow::anyhow!("writer thread panicked"))?;
        read_result.context("reading input")?;
        written?;
        Ok(())
    })?;
    Ok(check.sorted)
}

/// Convert a local CSV(.gz) file into a single Parquet file at `dest`
/// (convenience for tests and tools; syncs stream via [`convert_reader`]).
pub fn convert_file(
    ds: &Dataset,
    src: &Path,
    dest: &Path,
    stored: &BTreeMap<String, String>,
) -> Result<ConvertStats> {
    let parent = dest.parent().context("destination has no parent")?;
    std::fs::create_dir_all(parent)?;
    let staging = crate::lake::unique_tmp(dest);
    let opts = ConvertOptions { threads: 1, part_rows: usize::MAX };
    let result = convert_reader(ds, open_file(src)?, &staging, stored, opts).and_then(|mut st| {
        let part = st.files.first().context("no output")?.clone();
        crate::lake::replace_file(&part, dest)?;
        st.files = vec![dest.to_path_buf()];
        Ok(st)
    });
    let _ = std::fs::remove_dir_all(&staging);
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog;
    use datafusion::arrow::array::{StringArray, TimestampNanosecondArray};
    use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use flate2::write::GzEncoder;
    use std::io::Write;

    fn write_gz(path: &Path, body: &str) {
        let mut e = GzEncoder::new(File::create(path).unwrap(), flate2::Compression::fast());
        e.write_all(body.as_bytes()).unwrap();
        e.finish().unwrap();
    }

    fn read_back(p: &Path) -> RecordBatch {
        let r = ParquetRecordBatchReaderBuilder::try_new(File::open(p).unwrap())
            .unwrap()
            .build()
            .unwrap();
        let batches: Vec<_> = r.map(|b| b.unwrap()).collect();
        concat_batches(&batches[0].schema(), &batches).unwrap()
    }

    #[test]
    fn detects_units() {
        assert_eq!(EpochUnit::detect(1_730_419_200), EpochUnit::Seconds);
        assert_eq!(EpochUnit::detect(1_730_419_200_000), EpochUnit::Millis);
        assert_eq!(EpochUnit::detect(1_730_419_200_000_000_000), EpochUnit::Nanos);
    }

    #[test]
    fn converts_and_sorts_aggs() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("2025-01-02.csv.gz");
        write_gz(
            &src,
            "ticker,volume,open,close,high,low,window_start,transactions\n\
             MSFT,100,1,2,3,0.5,1735828800000000000,10\n\
             AAPL,200,1,2,3,0.5,1735828860000000000,20\n\
             AAPL,300,1,2,3,0.5,1735828800000000000,30\n",
        );
        let dest = dir.path().join("out").join("x.parquet");
        let ds = catalog::resolve("stocks_minute").unwrap();
        let stats = convert_file(&ds, &src, &dest, &Default::default()).unwrap();
        assert_eq!(stats.rows, 3);
        let b = read_back(&dest);
        let t = b.column_by_name("ticker").unwrap().as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(t.value(0), "AAPL");
        assert_eq!(t.value(2), "MSFT");
        let ts = b.column_by_name("window_start").unwrap();
        assert_eq!(ts.data_type(), &ts_type());
        let ts = ts.as_any().downcast_ref::<TimestampNanosecondArray>().unwrap();
        assert!(ts.value(0) < ts.value(1));
        assert!(!dest.with_extension("parquet.tmp").exists());
    }

    #[test]
    fn infers_unknown_schema_and_scales_seconds() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("f.csv.gz");
        write_gz(&src, "ticker,price,size,participant_timestamp\nX:BTCUSD,100.5,0.1,1735828800\n");
        let dest = dir.path().join("f.parquet");
        let ds = catalog::resolve("global_crypto/trades_v1").unwrap();
        convert_file(&ds, &src, &dest, &Default::default()).unwrap();
        let b = read_back(&dest);
        let ts = b.column_by_name("participant_timestamp").unwrap();
        let ts = ts.as_any().downcast_ref::<TimestampNanosecondArray>().unwrap();
        assert_eq!(ts.value(0), 1_735_828_800_000_000_000);
    }

    fn f64_col(b: &RecordBatch, name: &str) -> Vec<f64> {
        let c = cast(b.column_by_name(name).unwrap(), &DataType::Float64).unwrap();
        let c = c.as_any().downcast_ref::<datafusion::arrow::array::Float64Array>().unwrap();
        c.values().to_vec()
    }

    #[test]
    fn columns_are_matched_by_header_name() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("a.csv.gz");
        // open/close swapped vs the catalog order, plus an unknown extra column
        write_gz(
            &src,
            "ticker,volume,close,open,high,low,window_start,transactions,otc\n\
             AAPL,1,1.0,2.0,3,0.5,1735828800000000000,1,false\n",
        );
        let dest = dir.path().join("a.parquet");
        let ds = catalog::resolve("stocks_day").unwrap();
        let stats = convert_file(&ds, &src, &dest, &Default::default()).unwrap();
        let b = read_back(&dest);
        assert_eq!(f64_col(&b, "open"), [2.0]);
        assert_eq!(f64_col(&b, "close"), [1.0]);
        assert!(b.column_by_name("otc").is_some());
        assert!(stats.columns.contains_key("otc"));
    }

    #[test]
    fn inferred_numbers_are_widened_beyond_the_sample() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("t.csv.gz");
        let mut body = String::from("ticker,price,size,participant_timestamp\n");
        for _ in 0..20_000 {
            body.push_str("X:BTCUSD,100,1,1735828800000000000\n");
        }
        body.push_str("X:BTCUSD,100.5,1,1735828800000000000\n");
        write_gz(&src, &body);
        let dest = dir.path().join("t.parquet");
        let ds = catalog::resolve("global_crypto/trades_v1").unwrap();
        let stats = convert_file(&ds, &src, &dest, &Default::default()).unwrap();
        assert_eq!(stats.rows, 20_001);
        assert_eq!(stats.columns["price"], "float64");

        // stored types win over a later file's own inference (no drift)
        let src2 = dir.path().join("t2.csv.gz");
        write_gz(
            &src2,
            "ticker,price,size,participant_timestamp\nX:BTCUSD,,1,1735828800000000000\n",
        );
        let dest2 = dir.path().join("t2.parquet");
        convert_file(&ds, &src2, &dest2, &stats.columns).unwrap();
        let b = read_back(&dest2);
        assert_eq!(b.column_by_name("price").unwrap().data_type(), &DataType::Float64);
    }

    #[test]
    fn timestamp_unit_ignores_sentinels_and_overflow_is_null() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("q.csv.gz");
        write_gz(
            &src,
            "ticker,price,participant_timestamp\n\
             A,1,-1\nA,1,0\nA,1,1735828800000000000\nA,1,1735828800000000001\nA,1,1735828800000000002\n",
        );
        let dest = dir.path().join("q.parquet");
        let ds = catalog::resolve("global_crypto/trades_v1").unwrap();
        convert_file(&ds, &src, &dest, &Default::default()).unwrap();
        let b = read_back(&dest);
        let ts = b.column_by_name("participant_timestamp").unwrap();
        let ts = ts.as_any().downcast_ref::<TimestampNanosecondArray>().unwrap();
        assert_eq!(ts.value(2), 1_735_828_800_000_000_000); // ns kept as ns

        let src = dir.path().join("s.csv.gz");
        // seconds; one garbage value that overflows when scaled to ns
        write_gz(
            &src,
            "ticker,price,participant_timestamp\n\
             A,1,1735828800\nA,1,9223372036854775\nA,1,1735828801\nA,1,1735828802\n",
        );
        let dest = dir.path().join("s.parquet");
        convert_file(&ds, &src, &dest, &Default::default()).unwrap();
        let b = read_back(&dest);
        let ts = b.column_by_name("participant_timestamp").unwrap();
        let ts = ts.as_any().downcast_ref::<TimestampNanosecondArray>().unwrap();
        assert_eq!(ts.value(0), 1_735_828_800_000_000_000);
        assert!(ts.is_null(1), "overflowing value must be NULL, not saturated");
    }

    #[test]
    fn failed_conversion_leaves_no_temp_files() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("bad.csv.gz");
        write_gz(&src, "ticker,volume,open,close,high,low,window_start,transactions\nA,notanumber,1,1,1,1,1,1\n");
        let dest = dir.path().join("out").join("x.parquet");
        let ds = catalog::resolve("stocks_day").unwrap();
        assert!(convert_file(&ds, &src, &dest, &Default::default()).is_err());
        let left: Vec<_> = std::fs::read_dir(dir.path().join("out")).unwrap().collect();
        assert!(left.is_empty(), "{left:?}");
    }

    fn trades_csv(rows: usize, sorted: bool) -> String {
        let mut body = String::from("ticker,price,size,sip_timestamp\n");
        for i in 0..rows {
            // sorted: tickers grouped, time ascending; unsorted: interleaved
            let (t, ts) = if sorted {
                (i / (rows / 4).max(1), 1_735_828_800_000_000_000i64 + i as i64)
            } else {
                (i % 4, 1_735_828_800_000_000_000i64 + i as i64)
            };
            body.push_str(&format!("T{t},{}.25,{},{ts}\n", 100 + i % 7, i % 300));
        }
        body
    }

    fn read_dir_rows(dir: &Path) -> (usize, Vec<RecordBatch>) {
        let mut files: Vec<_> =
            std::fs::read_dir(dir).unwrap().flatten().map(|e| e.path()).collect();
        files.sort();
        let batches: Vec<RecordBatch> = files.iter().map(|f| read_back(f)).collect();
        (files.len(), batches)
    }

    #[test]
    fn parallel_streaming_keeps_order_splits_parts_and_detects_sortedness() {
        let ds = catalog::resolve("global_crypto/trades_v1").unwrap();
        for sorted in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let src = dir.path().join("t.csv.gz");
            let rows = 300_000; // ~10 MB of CSV -> several chunks across threads
            write_gz(&src, &trades_csv(rows, sorted));
            let out = dir.path().join("out");
            let opts = ConvertOptions { threads: 4, part_rows: 100_000 };
            let stats =
                convert_reader(&ds, open_file(&src).unwrap(), &out, &Default::default(), opts)
                    .unwrap();
            assert_eq!(stats.rows, rows as u64);
            assert!(stats.files.len() >= 3, "{} parts", stats.files.len());
            assert_eq!(!stats.sorted_by.is_empty(), sorted, "sortedness detection");
            // row order preserved exactly across chunks/threads/parts
            let (_, batches) = read_dir_rows(&out);
            let all = concat_batches(&batches[0].schema(), &batches).unwrap();
            let ts = all.column_by_name("sip_timestamp").unwrap();
            let ts = ts.as_any().downcast_ref::<TimestampNanosecondArray>().unwrap();
            for i in 1..ts.len() {
                assert!(ts.value(i) == ts.value(i - 1) + 1, "order broken at {i}");
            }
        }
    }

    #[test]
    fn streaming_edge_cases() {
        let ds = catalog::resolve("global_crypto/trades_v1").unwrap();
        let dir = tempfile::tempdir().unwrap();
        let opts = ConvertOptions { threads: 3, part_rows: 1000 };
        // no trailing newline, CRLF line endings
        let body =
            "ticker,price,sip_timestamp\r\nA,1.5,1735828800000000000\r\nB,2,1735828800000000001";
        let st = convert_reader(
            &ds,
            Cursor::new(body.as_bytes().to_vec()),
            &dir.path().join("a"),
            &Default::default(),
            opts,
        )
        .unwrap();
        assert_eq!(st.rows, 2);
        // header only -> one empty part, day still recorded
        let st = convert_reader(
            &ds,
            Cursor::new(b"ticker,price,sip_timestamp\n".to_vec()),
            &dir.path().join("b"),
            &Default::default(),
            opts,
        )
        .unwrap();
        assert_eq!((st.rows, st.files.len()), (0, 1));
        // empty input is an error, not a silent empty day
        assert!(convert_reader(
            &ds,
            Cursor::new(Vec::new()),
            &dir.path().join("c"),
            &Default::default(),
            opts
        )
        .is_err());
        // a parse error in a late chunk surfaces as an error
        let mut bad = trades_csv(200_000, true);
        bad.push_str("T9,notanumber,1,1735828800000000000\n");
        let r = convert_reader(
            &ds,
            Cursor::new(bad.into_bytes()),
            &dir.path().join("d"),
            &Default::default(),
            opts,
        );
        assert!(r.is_err());
    }

    /// Throughput benchmark (not run by default):
    /// `cargo test --release -p massive-core bench_parallel -- --ignored --nocapture`
    #[test]
    #[ignore]
    fn bench_parallel_parse() {
        let ds = catalog::resolve("global_crypto/trades_v1").unwrap();
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("big.csv.gz");
        let rows = 8_000_000;
        write_gz(&src, &trades_csv(rows, false));
        let mb = std::fs::metadata(&src).unwrap().len() as f64 / 1e6;
        for threads in [1, 2, 4] {
            let out = dir.path().join(format!("out{threads}"));
            let t = std::time::Instant::now();
            let opts = ConvertOptions { threads, part_rows: 4_000_000 };
            let st = convert_reader(&ds, open_file(&src).unwrap(), &out, &Default::default(), opts)
                .unwrap();
            let s = t.elapsed().as_secs_f64();
            println!(
                "threads={threads}: {rows} rows ({mb:.0} MB gz) in {s:.2}s = {:.1}M rows/s, {} parts",
                st.rows as f64 / s / 1e6,
                st.files.len()
            );
        }
    }

    #[test]
    fn error_in_an_early_chunk_returns_instead_of_hanging() {
        // Regression: if the writer stopped early, the chunker blocked forever
        // on a full work channel. Bad row right after the sample -> chunk 0.
        let mut body = String::from("ticker,price,size,sip_timestamp\n");
        for i in 0..(SAMPLE_LINES + 10) {
            body.push_str(&format!("A,1.5,1,{}\n", 1_735_828_800_000_000_000i64 + i as i64));
        }
        body.push_str("A,notanumber,1,1735828800000000000\n");
        for i in 0..1_500_000 {
            body.push_str(&format!("B,2.5,1,{}\n", 1_735_828_800_000_000_000i64 + i));
        }
        let (tx, rx) = std::sync::mpsc::channel();
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("o");
        std::thread::spawn(move || {
            let ds = catalog::resolve("global_crypto/trades_v1").unwrap();
            let opts = ConvertOptions { threads: 2, part_rows: usize::MAX };
            let r = convert_reader(
                &ds,
                Cursor::new(body.into_bytes()),
                &out,
                &Default::default(),
                opts,
            );
            let _ = tx.send(r.map(|_| ()).map_err(|e| format!("{e:#}")));
        });
        let r = rx.recv_timeout(std::time::Duration::from_secs(120)).expect("converter hung");
        assert!(r.unwrap_err().contains("notanumber"));
    }

    #[test]
    fn gzip_detected_even_with_one_byte_reads() {
        struct OneByte(Vec<u8>, usize);
        impl Read for OneByte {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                if self.1 >= self.0.len() || buf.is_empty() {
                    return Ok(0);
                }
                buf[0] = self.0[self.1];
                self.1 += 1;
                Ok(1)
            }
        }
        let mut e = GzEncoder::new(Vec::new(), flate2::Compression::fast());
        e.write_all(b"ticker,price\nA,1\n").unwrap();
        let gz = e.finish().unwrap();
        let mut text = String::new();
        maybe_gunzip(OneByte(gz, 0)).unwrap().read_to_string(&mut text).unwrap();
        assert_eq!(text, "ticker,price\nA,1\n");
    }

    #[test]
    fn cancel_flag_stops_conversion() {
        let ds = catalog::resolve("global_crypto/trades_v1").unwrap();
        let dir = tempfile::tempdir().unwrap();
        let cancel = AtomicBool::new(true);
        let mut resolve = |p: &BTreeMap<String, String>| Ok(p.clone());
        let r = convert_reader_with(
            &ds,
            Cursor::new(trades_csv(1000, true).into_bytes()),
            &dir.path().join("o"),
            &Default::default(),
            &mut resolve,
            ConvertOptions { threads: 2, part_rows: usize::MAX },
            Some(&cancel),
        );
        assert!(format!("{:#}", r.unwrap_err()).contains("cancelled"));
    }

    /// Sample rows of the flat file documentation. `correction` and prices are
    /// empty in the first rows, `conditions` starts as a single number.
    #[test]
    fn documented_trades_and_quotes_load() {
        use DataType::{Float64, Utf8};
        let dir = tempfile::tempdir().unwrap();
        for (table, csv, types) in [
            (
                "options_trades",
                "ticker,conditions,correction,exchange,price,sip_timestamp,size\n\
                 O:SPY230327P00390000,232,,312,11.82,1678715620948000000,1\n\
                 O:SPY230327P00390000,\"209,227\",1,325,11.07,1678716040304000000,15\n",
                vec![("conditions", Utf8), ("correction", Float64), ("price", Float64)],
            ),
            (
                "stocks_quotes",
                "Ticker,ask_exchange,ask_price,ask_size,bid_exchange,bid_price,bid_size,conditions,indicators,participant_timestamp,sequence_number,sip_timestamp,tape,trf_timestamp\n\
                 MSFT,19,0,0,19,0,0,19,,1679990340007888000,941,1679990340010084598,3,0\n\
                 MSFT,11,277.01,3,12,275.33,2,\"1,81\",604,1679990400018372096,3886,1679990400018726518,3,0\n",
                vec![("ticker", Utf8), ("ask_price", Float64), ("indicators", Utf8)],
            ),
            (
                "options_quotes",
                "ticker,ask_exchange,ask_price,ask_size,bid_exchange,bid_price,bid_size,sequence_number,sip_timestamp\n\
                 O:SPY241220P00720000,309,326.77,1,309,321.77,1,81779,1680010200067217664\n",
                vec![("bid_price", Float64), ("sequence_number", Float64)],
            ),
            (
                "us_futures_cme_quotes",
                "ticker,timestamp,sequence_number,report_sequence,ask_timestamp,ask_price,ask_size,bid_timestamp,bid_price,bid_size,exchange,session_end_date\n\
                 06EU6,1783983643808176661,23537600,359,1783983643808176661,0.000100000,1,1783874006509146837,,0,4,2026-07-14\n",
                vec![("bid_price", Float64), ("exchange", Float64)],
            ),
            (
                "us_futures_cme_trades",
                "ticker,timestamp,sequence_number,report_sequence,price,size,correction,exchange,session_end_date\n\
                 06EU6,1783987388611835091,23858396,368,0.000100000,1,0,4,2026-07-14\n",
                vec![("price", Float64), ("size", Float64), ("ticker", Utf8)],
            ),
        ] {
            let ds = crate::catalog::resolve(table).unwrap();
            let src = dir.path().join("in.csv");
            std::fs::write(&src, csv).unwrap();
            let out = dir.path().join(table).join("part.parquet");
            let stats = convert_file(&ds, &src, &out, &Default::default()).unwrap();
            assert_eq!(stats.rows as usize, csv.lines().count() - 1, "{table}");
            for (c, t) in types {
                assert_eq!(stats.columns[c], type_tag(&t), "{table}.{c}");
            }
        }
    }
}
