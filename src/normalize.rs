//! Pass 1: re-encoding the row groups that must change into staging files, with column
//! settings that mirror the inputs (`docs/spec.md`, "Re-encoding", "Memory and threads" and
//! "Verifying").
//!
//! Before anything is written, [`check_codecs`] refuses a re-encode whose codec level is
//! unknown, [`check_reencodable`] a schema the Arrow writer or the value hash can't handle, and
//! [`check_pages`] a page the memory budget can't decode.
//!
//! [`normalize`] then executes the plan's decode runs in order. For each, it opens the run's
//! inputs one at a time, in order, reads its row groups in order with the Arrow reader, in
//! batches sized in bytes ([`RunBudget`]), and hands them to a [`StagingWriter`], which encodes
//! columns in parallel into the run's staging file and hashes the values
//! ([`crate::value_hash`]). Where staged row groups begin is all that differs by kind:
//! - a codec change ([`DecodeKind::Recompress`]) begins one at each source row group, so the
//!   boundaries stay where they are, with the source's settings, and carries its bloom filters;
//! - resizing ([`DecodeKind::Resize`]) measures and compares the run's rows one by one, cuts
//!   them where [`resize`] says, and writes the slices between cuts, every row group with the
//!   settings [`resize_setup`] merges from the run's sources, trimmed to what its own sources
//!   all have.
//!
//! Once the staging file is written and fsynced, it is decoded again and hashed, and the two
//! hashes must match. What each run staged comes back as a [`StagedRun`]: the exact
//! [`StagedUnit`]s `write` re-plans with, and the file pass 2 copies them from.

pub mod encode;
pub mod resize;
pub mod settings;
pub mod spill;

use std::cmp::Ordering;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::time::Instant;

use arrow_array::RecordBatch;
use arrow_schema::ArrowError;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
};
use parquet::basic::Compression;
use parquet::bloom_filter::Sbbf;
use parquet::errors::ParquetError;
use parquet::file::metadata::{PageIndexPolicy, RowGroupMetaData};
use parquet::file::properties::{
    DEFAULT_BLOOM_FILTER_FPP, DEFAULT_DICTIONARY_PAGE_SIZE_LIMIT, DEFAULT_PAGE_SIZE,
    EnabledStatistics, WriterProperties, WriterVersion,
};

use crate::assemble::{SourceFile, created_by};
use crate::error::{Error, Result};
use crate::files::TempFiles;
use crate::footers::{Inputs, RowGroupId, RowGroupSummary, decoded_bytes};
use crate::limits::Limits;
use crate::options::{Options, format_size};
use crate::plan::{Classification, DecodeKind, DecodeRun, StagedUnit, page_bound};
use crate::signals::Stop;
use crate::value_hash::{ValueDigest, ValueHash};
use encode::{Bloom, ChunkTrim, StagingWriter};
use resize::{Cutter, Key, RowSizer, Scale, SortKeys};
use settings::{BloomProps, ChunkSettings, RowGroupSettings, codec_memory, output_codec};
use spill::SPILL_BUFFER;

/// What a decoded batch aims at, in bytes, when the budget holds it. Where pages end depends on
/// where the writer's input batches end (`findings.md`), so batches are cut by this constant and
/// the data, not by the budget: outputs are then the same whatever the memory limit, as long as
/// its budget holds a batch of this size.
pub const BATCH_MAX: u64 = 64 << 20;

/// Refuses (usage error, exit 2) a plan that re-encodes a chunk with no `--compression` whose
/// codec has a level (zstd, gzip, brotli) or can't be written (lzo, Hadoop lz4): a file doesn't
/// record the level, so the output's would be a guess. Only row-group resizing re-encodes
/// without `--compression`; a chunk whose codec has no level (uncompressed, snappy, lz4_raw) is
/// re-encoded with its own, and a resize run whose chunks of one column have different such
/// codecs is refused too, since its row groups mix them.
pub fn check_codecs(
    inputs: &Inputs,
    classification: &Classification,
    options: &Options,
) -> Result<()> {
    let requested = options.compression.map(|c| c.codec);
    for run in &classification.decode_runs {
        let first = inputs.row_group(run.row_groups[0]);
        for &id in &run.row_groups {
            let rg = inputs.row_group(id);
            for (c, chunk) in rg.chunks.iter().enumerate() {
                let theirs = first.chunks[c].codec;
                if requested.is_none() && chunk.codec != theirs {
                    return Err(Error::Usage(format!(
                        "input {} ({}), row group {}, is resized together with input {}, row                          group {}, and their column `{}` is compressed with {} in one and {} in                          the other: pass --compression with the codec to write",
                        id.input,
                        inputs.files[id.input].path.display(),
                        id.row_group,
                        run.row_groups[0].input,
                        run.row_groups[0].row_group,
                        inputs.file_level.schema.column(c).path().string(),
                        chunk.codec,
                        theirs,
                    )));
                }
                if let Err(codec) = output_codec(chunk.codec, requested) {
                    return Err(Error::Usage(format!(
                        "input {} ({}), row group {}, must be re-encoded to resize its row \
                         groups, and its column `{}` is compressed with {codec}, whose level a \
                         Parquet file doesn't record: pass --compression with the codec and \
                         level to write, e.g. --compression zstd(3)",
                        id.input,
                        inputs.files[id.input].path.display(),
                        id.row_group,
                        inputs.file_level.schema.column(c).path().string(),
                    )));
                }
            }
        }
    }
    Ok(())
}

/// Refuses (exit 3) a plan that decodes a page whose bound, times three, exceeds `budget`:
/// decoding holds a page whole, compressed and decompressed, and its Arrow copy (`docs/spec.md`,
/// "Memory and threads").
pub fn check_pages(inputs: &Inputs, classification: &Classification, budget: u64) -> Result<()> {
    for run in &classification.decode_runs {
        for &id in &run.row_groups {
            for (c, chunk) in inputs.row_group(id).chunks.iter().enumerate() {
                let need = u128::from(chunk.max_page) * 3;
                if need <= u128::from(budget) {
                    continue;
                }
                let how = if chunk.max_page_from_headers {
                    "its largest page, from its page headers"
                } else {
                    "the bound on its largest page, its total_uncompressed_size"
                };
                return Err(Error::Refused(format!(
                    "input {} ({}), row group {}, column `{}`: {how}, is {} uncompressed; \
                     decoding it takes about three times that, {}, more than the memory \
                     budget of {}. Raise --memory-limit (or the container's memory limit)",
                    id.input,
                    inputs.files[id.input].path.display(),
                    id.row_group,
                    inputs.file_level.schema.column(c).path().string(),
                    show(chunk.max_page),
                    show(u64::try_from(need).unwrap_or(u64::MAX)),
                    show(budget),
                )));
            }
        }
    }
    Ok(())
}

/// Refuses (exit 3) a plan that re-encodes inputs whose schema the Arrow writer or the value
/// hash can't handle: an `INT96` column (arrow-rs reads it as a timestamp, and can't write it
/// back), or an Arrow type the value hash doesn't cover, or a Parquet schema the Arrow writer
/// can't map the inputs' Arrow schema onto.
pub fn check_reencodable(inputs: &Inputs, classification: &Classification) -> Result<()> {
    if classification.decode_runs.is_empty() {
        return Ok(());
    }
    let fl = &inputs.file_level;
    let refuse = |why: String| {
        Error::Refused(format!(
            "row groups must be re-encoded, but the inputs can't be: {why}"
        ))
    };
    if let Some(c) = fl
        .schema
        .columns()
        .iter()
        .find(|c| c.physical_type() == parquet::basic::Type::INT96)
    {
        return Err(refuse(format!(
            "column `{}` is INT96, which the Parquet writer can't write",
            c.path().string()
        )));
    }
    let arrow = parquet::arrow::parquet_to_arrow_schema(&fl.schema, fl.key_value_metadata.as_ref())
        .map_err(|e| refuse(format!("their Arrow schema can't be read: {e}")))?;
    ValueHash::new(arrow.fields()).map_err(refuse)?;
    let nowhere = parquet::file::writer::SerializedFileWriter::new(
        std::io::sink(),
        fl.schema.root_schema_ptr(),
        std::sync::Arc::new(WriterProperties::new()),
    )
    .and_then(|w| {
        parquet::arrow::arrow_writer::ArrowRowGroupWriterFactory::try_new(
            &w,
            std::sync::Arc::new(arrow),
        )
    })
    .and_then(|f| f.create_column_writers(0));
    nowhere.map_err(|e| refuse(e.to_string()))?;
    Ok(())
}

fn show(bytes: u64) -> String {
    format!("{} ({bytes} bytes)", format_size(bytes))
}

/// The staging space a plan needs, estimated: every re-encoded row group's compressed size
/// (its uncompressed size when the output is uncompressed, since a codec can't shrink then),
/// plus the largest one again for the spill files that hold its pages until it is written.
pub fn staging_bytes(inputs: &Inputs, classification: &Classification, options: &Options) -> u64 {
    let uncompressed_out = options
        .compression
        .is_some_and(|c| c.codec.codec() == parquet::basic::CompressionCodec::UNCOMPRESSED);
    let mut total = 0u64;
    let mut largest = 0u64;
    for run in &classification.decode_runs {
        for &id in &run.row_groups {
            let rg = inputs.row_group(id);
            let bytes = if uncompressed_out {
                rg.uncompressed_bytes.max(rg.compressed_bytes)
            } else {
                rg.compressed_bytes
            };
            total = total.saturating_add(bytes);
            largest = largest.max(bytes);
        }
    }
    total.saturating_add(largest)
}

/// How a decode run spends the memory budget (`docs/spec.md`, "Memory and threads").
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunBudget {
    /// The largest page bound among the run's chunks: `P`.
    pub largest_page: u64,
    /// What each column writer holds for its row group: `H`.
    pub per_column: u64,
    /// What a decoded batch aims at, in bytes: `S`.
    pub batch_bytes: u64,
    /// The encoder threads: `T`.
    pub threads: usize,
    /// All the run is planned to hold: `5P + n·H + blooms + 2S + T × 2 × page limit`, at most
    /// the budget unless `5P + n·H + blooms` alone exceeds it.
    pub planned: u64,
}

/// What one encoding thread holds besides its column writers': the page it is cutting,
/// assembled, and its compressed copy.
const PER_THREAD: u64 = 2 * DEFAULT_PAGE_SIZE as u64;

/// How decode run `run` spends `limits`, with `blooms` the bytes its writers' bloom filters may
/// hold ([`ResizeSetup::bloom_memory`]):
/// - decoding holds `3P`, with `P` the run's largest page bound, and the encoder of the column
///   that page is in may hold the value again, encoded and compressed: `2P` more;
/// - each of the `n` leaf column writers holds, for its row group, a page being filled, a
///   dictionary, a spill buffer and its codec's state:
///   `H = page limit + dictionary page limit + spill buffer + codec memory`;
/// - what is left, `R = budget − 5P − n·H − blooms`, goes first to the batch, `S = min(BATCH_MAX, R /
///   4)`, which counts twice (the Arrow arrays, and the levels computed from them), and the
///   rest to threads, `2 × page limit` each: `T = clamp((R − 2S) / (2 × page limit), 1,
///   --threads or the CPU quota)`.
pub fn run_budget(
    inputs: &Inputs,
    run: &DecodeRun,
    options: &Options,
    limits: &Limits,
    blooms: u64,
) -> RunBudget {
    let requested = options.compression.map(|c| c.codec);
    let mut largest_page = 0u64;
    let mut codec = 0u64;
    for &id in &run.row_groups {
        let rg = inputs.row_group(id);
        largest_page = largest_page.max(page_bound(rg));
        for chunk in &rg.chunks {
            if let Ok(c) = output_codec(chunk.codec, requested) {
                codec = codec.max(codec_memory(c));
            }
        }
    }
    let leaves = inputs.file_level.schema.num_columns() as u64;
    let per_column = DEFAULT_PAGE_SIZE as u64
        + DEFAULT_DICTIONARY_PAGE_SIZE_LIMIT as u64
        + SPILL_BUFFER as u64
        + codec;
    let fixed = largest_page
        .saturating_mul(5)
        .saturating_add(leaves.saturating_mul(per_column))
        .saturating_add(blooms);
    let rest = limits.memory_budget.saturating_sub(fixed);
    let batch_bytes = (rest / 4).min(BATCH_MAX);
    let threads = usize::try_from((rest - 2 * batch_bytes) / PER_THREAD)
        .unwrap_or(usize::MAX)
        .clamp(1, limits.threads.max(1));
    let planned = fixed
        .saturating_add(2 * batch_bytes)
        .saturating_add(PER_THREAD.saturating_mul(threads as u64));
    RunBudget {
        largest_page,
        per_column,
        batch_bytes,
        threads,
        planned,
    }
}

/// Whether a chunk of `uncompressed` bytes, of codec `chunk_codec`, in row groups of `leaves` leaf
/// columns, must have its page headers read for its largest page, rather than be bounded by its
/// size (`docs/spec.md`, "Memory and threads"): when its size, times three, exceeds `budget`,
/// so the run could be refused for a page it doesn't have; or when a decode run whose largest
/// page bound is that size could not have a full batch ([`run_budget`]: `5P + n·H` leaves less
/// than `4 × BATCH_MAX`), though one with a small page could. A batch cut down for a bound the
/// pages don't reach would make outputs depend on the memory limit. `codec` is
/// `--compression`'s, or `None`.
pub fn reads_page_headers(
    uncompressed: u64,
    chunk_codec: parquet::basic::CompressionCodec,
    leaves: usize,
    codec: Option<crate::options::Codec>,
    budget: u64,
) -> bool {
    let size = u128::from(uncompressed);
    let budget = u128::from(budget);
    if size * 3 > budget {
        return true;
    }
    let codec_bytes = output_codec(chunk_codec, codec).map_or(0, codec_memory);
    let per_column = DEFAULT_PAGE_SIZE as u64
        + DEFAULT_DICTIONARY_PAGE_SIZE_LIMIT as u64
        + SPILL_BUFFER as u64
        + codec_bytes;
    let full_batch = u128::from(per_column) * leaves as u128 + 4 * u128::from(BATCH_MAX);
    full_batch < budget && size * 5 + full_batch > budget
}

/// How many rows of a row group of `rows` rows and `decoded` bytes decoded make a batch of
/// about `batch_bytes`: at least one, at most all of them.
pub fn rows_per_batch(rows: u64, decoded: u64, batch_bytes: u64) -> usize {
    let n = if decoded == 0 {
        u128::from(rows)
    } else {
        u128::from(rows) * u128::from(batch_bytes) / u128::from(decoded)
    };
    usize::try_from(n.clamp(1, u128::from(rows.max(1)))).unwrap_or(usize::MAX)
}

/// One decode run, staged.
#[derive(Debug, Clone)]
pub struct StagedRun {
    /// The staging file.
    pub path: PathBuf,
    /// Its row groups, in order: exact sizes, rows and bounds.
    pub units: Vec<StagedUnit>,
    /// The staging file as a source for pass 2.
    pub source: SourceFile,
}

/// A decode run staged, for progress.
#[derive(Debug, Clone, PartialEq)]
pub struct Staged<'a> {
    /// The run's 0-based index, and how many there are.
    pub run: usize,
    pub runs: usize,
    pub input: usize,
    /// Row groups re-encoded.
    pub row_groups: usize,
    pub path: &'a Path,
    /// The staging file's size.
    pub bytes: u64,
    /// The encoder threads, and the bytes a decoded batch aimed at ([`RunBudget`]).
    pub threads: usize,
    pub batch_bytes: u64,
    /// The memory the run was planned to hold ([`RunBudget::planned`]), and the most the
    /// process held resident while it ran ([`crate::limits::peak_rss`]), if that can be read.
    pub planned_memory: u64,
    pub peak_rss: Option<u64>,
    /// A resize run's aim per row group (its `total_byte_size` over the planned count), and
    /// the smallest and largest `total_byte_size` it wrote.
    pub resized: Option<(u64, u64, u64)>,
    pub seconds: f64,
}

impl std::fmt::Display for Staged<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "staged run {}/{} (input {}): {} row group(s) re-encoded, {} bytes, {} thread(s), \
             {:.2}s",
            self.run + 1,
            self.runs,
            self.input,
            self.row_groups,
            self.bytes,
            self.threads,
            self.seconds
        )?;
        if let Some((aim, min, max)) = self.resized {
            write!(
                f,
                "; resized, aiming at {aim}: {min} to {max} bytes uncompressed"
            )?;
        }
        write!(
            f,
            "; memory planned {} (batch {}), peak RSS ",
            self.planned_memory, self.batch_bytes
        )?;
        match self.peak_rss {
            Some(peak) => write!(f, "{peak}"),
            None => f.write_str("unknown"),
        }
    }
}

/// The staging file of decode run `run`, in `dir`.
pub fn staging_path(dir: &Path, run: usize) -> PathBuf {
    dir.join(format!(
        ".parquet-resize-{}-run{run:05}.staging.parquet",
        std::process::id()
    ))
}

/// Pass 1: stages every decode run of `classification`, in order, into `staging_dir`, and
/// returns what each staged. Every staging file is tracked in `temps`. Calls `progress` once
/// per run. Checks `stop` at every batch, and in every encoder at every page.
#[allow(clippy::too_many_arguments)]
pub fn normalize(
    inputs: &Inputs,
    classification: &Classification,
    options: &Options,
    staging_dir: &Path,
    limits: &Limits,
    temps: &mut TempFiles,
    stop: &Stop,
    progress: &mut dyn FnMut(&Staged),
) -> Result<Vec<StagedRun>> {
    let runs = classification.decode_runs.len();
    let mut staged = Vec::with_capacity(runs);
    for (r, run) in classification.decode_runs.iter().enumerate() {
        stop.check()?;
        let started = Instant::now();
        let setup = match run.kind {
            DecodeKind::Resize { .. } => Some(resize_setup(inputs, run, options)?),
            DecodeKind::Recompress => None,
        };
        let blooms = setup.as_ref().map_or(0, |s| s.bloom_memory);
        let budget = run_budget(inputs, run, options, limits, blooms);
        let measured = crate::limits::reset_peak_rss();
        let s = stage_run(
            inputs,
            r,
            run,
            setup.as_ref(),
            options,
            staging_dir,
            &budget,
            temps,
            stop,
        )?;
        progress(&Staged {
            run: r,
            runs,
            input: run.row_groups[0].input,
            row_groups: s.units.len(),
            path: &s.path,
            bytes: s.source.bytes,
            threads: budget.threads,
            batch_bytes: budget.batch_bytes,
            planned_memory: budget.planned,
            peak_rss: crate::limits::peak_rss().filter(|_| measured),
            resized: match run.kind {
                DecodeKind::Resize { row_groups: count } => {
                    let total: u64 = run
                        .row_groups
                        .iter()
                        .map(|&id| inputs.row_group(id).uncompressed_bytes)
                        .fold(0, u64::saturating_add);
                    let sizes = s.units.iter().map(|u| u.uncompressed_bytes);
                    Some((
                        total / count.max(1),
                        sizes.clone().min().unwrap_or(0),
                        sizes.max().unwrap_or(0),
                    ))
                }
                DecodeKind::Recompress => None,
            },
            seconds: started.elapsed().as_secs_f64(),
        });
        staged.push(s);
    }
    Ok(staged)
}

/// A Parquet error while reading `label`: an I/O error (exit 5), or a file that can't be
/// decoded (exit 3).
fn read_error(label: &str, path: &Path, what: &str, e: ParquetError) -> Error {
    match e {
        ParquetError::External(inner) => match inner.downcast::<std::io::Error>() {
            Ok(io) => Error::io(&format!("can't read {label}:"), path, *io),
            Err(other) => Error::Refused(format!("{label}: {what}: {other}")),
        },
        other => Error::Refused(format!("{label}: {what}: {other}")),
    }
}

fn arrow_read_error(label: &str, path: &Path, what: &str, e: ArrowError) -> Error {
    match e {
        ArrowError::ParquetError(msg) => Error::Refused(format!("{label}: {what}: {msg}")),
        ArrowError::IoError(msg, io) => {
            Error::io(&format!("can't read {label} ({msg}):"), path, io)
        }
        ArrowError::ExternalError(inner) => match inner.downcast::<ParquetError>() {
            Ok(p) => read_error(label, path, what, *p),
            Err(other) => Error::Refused(format!("{label}: {what}: {other}")),
        },
        other => Error::Refused(format!("{label}: {what}: {other}")),
    }
}

/// An input open for decoding: its file and footer, checked against its planning summary.
struct OpenInput {
    index: usize,
    file: File,
    metadata: ArrowReaderMetadata,
    label: String,
}

impl OpenInput {
    /// Opens input `i`, and refuses it (exit 3) if its size or row-group count is not what was
    /// planned.
    fn open(inputs: &Inputs, i: usize) -> Result<Self> {
        let input = &inputs.files[i];
        let label = format!("input {i} ({})", input.path.display());
        let file = File::open(&input.path).map_err(|e| Error::io("can't open", &input.path, e))?;
        let bytes = file
            .metadata()
            .map_err(|e| Error::io("can't stat", &input.path, e))?
            .len();
        if bytes != input.bytes {
            return Err(changed(
                &label,
                format!("it is {bytes} bytes, not {}", input.bytes),
            ));
        }
        let metadata = ArrowReaderMetadata::load(&file, ArrowReaderOptions::new())
            .map_err(|e| read_error(&label, &input.path, "its footer can't be read", e))?;
        if metadata.metadata().num_row_groups() != input.row_groups.len() {
            return Err(changed(
                &label,
                format!(
                    "it has {} row groups, not {}",
                    metadata.metadata().num_row_groups(),
                    input.row_groups.len()
                ),
            ));
        }
        Ok(OpenInput {
            index: i,
            file,
            metadata,
            label,
        })
    }

    /// Opens input `i` in `slot` unless it is open there already, closing the one that is.
    fn reuse<'a>(slot: &'a mut Option<OpenInput>, inputs: &Inputs, i: usize) -> Result<&'a Self> {
        if slot.as_ref().is_none_or(|o| o.index != i) {
            *slot = None;
            *slot = Some(OpenInput::open(inputs, i)?);
        }
        Ok(slot.as_ref().expect("just opened"))
    }

    /// The batches of its row group `id.row_group`, decoded in batches of about
    /// `batch_bytes`. Refuses it if the row group's rows are not those planned.
    fn batches(
        &self,
        inputs: &Inputs,
        id: RowGroupId,
        batch_bytes: u64,
    ) -> Result<impl Iterator<Item = Result<RecordBatch>> + use<>> {
        let summary = inputs.row_group(id);
        let path = &inputs.files[self.index].path;
        let rg = self.metadata.metadata().row_group(id.row_group);
        if u64::try_from(rg.num_rows()).ok() != Some(summary.rows) {
            return Err(changed(
                &self.label,
                format!(
                    "row group {} has {} rows, not {}",
                    id.row_group,
                    rg.num_rows(),
                    summary.rows
                ),
            ));
        }
        let batch = rows_per_batch(summary.rows, summary.decoded_bytes(), batch_bytes);
        let what = format!("row group {} can't be decoded", id.row_group);
        let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(
            self.file
                .try_clone()
                .map_err(|e| Error::io("can't open", path, e))?,
            self.metadata.clone(),
        )
        .with_row_groups(vec![id.row_group])
        .with_batch_size(batch)
        .build()
        .map_err(|e| read_error(&self.label, path, &what, e))?;
        let (label, path) = (self.label.clone(), path.clone());
        Ok(reader.map(move |b| b.map_err(|e| arrow_read_error(&label, &path, &what, e))))
    }
}

/// The error for an input that is not what was planned.
fn changed(label: &str, what: String) -> Error {
    Error::Refused(format!(
        "{label} has changed since its footer was read: {what}"
    ))
}

/// The writer version of row groups re-encoded from `sources`: data pages v2 only if every
/// source file's version is 2.
fn writer_version(inputs: &Inputs, sources: &[RowGroupId]) -> WriterVersion {
    if sources.iter().all(|id| inputs.files[id.input].version >= 2) {
        WriterVersion::PARQUET_2_0
    } else {
        WriterVersion::PARQUET_1_0
    }
}

/// The output codec of each of `rg`'s chunks.
fn codecs(rg: &RowGroupSummary, options: &Options) -> Result<Vec<Compression>> {
    let requested = options.compression.map(|c| c.codec);
    rg.chunks
        .iter()
        .map(|c| {
            output_codec(c.codec, requested).map_err(|codec| {
                Error::Usage(format!(
                    "a chunk compressed with {codec} must be re-encoded: pass --compression"
                ))
            })
        })
        .collect()
}

/// The settings a row group re-encoded one to one from `id` is written with: its source
/// chunks', with each chunk's output codec, and no bloom filter built (the source's is
/// carried).
fn recompress_settings(
    inputs: &Inputs,
    id: RowGroupId,
    options: &Options,
) -> Result<RowGroupSettings> {
    let rg = inputs.row_group(id);
    Ok(RowGroupSettings {
        columns: rg.chunks.iter().map(|c| c.settings).collect(),
        codecs: codecs(rg, options)?,
        blooms: vec![None; rg.chunks.len()],
        writer_version: writer_version(inputs, &[id]),
    })
}

/// The false-positive probability the writer folds a resized chunk's bloom filter to when its
/// size comes from its sources': low enough that only a filter its values fill very sparsely
/// is folded below that size (`docs/spec.md`, "Metadata").
pub const SOURCE_SIZED_FOLD_FPP: f64 = 1e-12;

/// What a resize run is written with, decided before any of its rows is.
#[derive(Debug, Clone)]
pub struct ResizeSetup {
    /// Every row group's settings: [`settings::merge`] of the run's source chunks per column,
    /// and the bloom filter the writer builds where any source chunk has one.
    pub settings: RowGroupSettings,
    /// Per source row group of the run, per column, its bloom filter's bitset bytes.
    pub bitsets: Vec<Vec<Option<u64>>>,
    /// Whether bloom filters are sized from the sources' (no `--bloom-fpp` or `--bloom-ndv`).
    pub from_sources: bool,
    /// What the writers' bloom filters may hold at once: each built filter, and a folded copy.
    pub bloom_memory: u64,
}

/// Decides how resize run `run` is written. Reads the header of every source chunk's bloom
/// filter, input by input in order, if any has one.
pub fn resize_setup(inputs: &Inputs, run: &DecodeRun, options: &Options) -> Result<ResizeSetup> {
    let rgs: Vec<&RowGroupSummary> = run
        .row_groups
        .iter()
        .map(|&id| inputs.row_group(id))
        .collect();
    let n = inputs.file_level.schema.num_columns();
    let columns: Vec<ChunkSettings> = (0..n)
        .map(|c| {
            settings::merge(
                &rgs.iter()
                    .map(|rg| rg.chunks[c].settings)
                    .collect::<Vec<_>>(),
            )
        })
        .collect();
    let mut bitsets = vec![vec![None; n]; rgs.len()];
    if columns.iter().any(|c| c.bloom_filter) {
        let mut open: Option<(usize, File, u64)> = None;
        for (k, &id) in run.row_groups.iter().enumerate() {
            let input = &inputs.files[id.input];
            if open.as_ref().is_none_or(|(i, _, _)| *i != id.input) {
                // One input open at a time.
                drop(open.take());
                let file =
                    File::open(&input.path).map_err(|e| Error::io("can't open", &input.path, e))?;
                open = Some((id.input, file, input.bytes));
            }
            let (_, file, len) = open.as_ref().expect("just opened");
            for (c, chunk) in rgs[k].chunks.iter().enumerate() {
                let Some(offset) = chunk.bloom_offset else {
                    continue;
                };
                let bytes = resize::bitset_bytes_at(file, offset, *len).map_err(|e| match e {
                    resize::BloomError::Io(e) => Error::io("can't read", &input.path, e),
                    resize::BloomError::Corrupt(why) => Error::Refused(format!(
                        "input {} ({}), row group {}, column `{}`: {why}",
                        id.input,
                        input.path.display(),
                        id.row_group,
                        inputs.file_level.schema.column(c).path().string()
                    )),
                })?;
                bitsets[k][c] = Some(bytes);
            }
        }
    }
    let from_sources = options.bloom.fpp.is_none() && options.bloom.ndv.is_none();
    let mut bloom_memory = 0u64;
    let blooms = columns
        .iter()
        .enumerate()
        .map(|(c, s)| {
            if !s.bloom_filter {
                return None;
            }
            let props = if from_sources {
                let total: u128 = bitsets.iter().filter_map(|b| b[c]).map(u128::from).sum();
                let cap = resize::bitset_bytes(total);
                BloomProps {
                    ndv: resize::ndv_for_bytes(cap, SOURCE_SIZED_FOLD_FPP),
                    fpp: SOURCE_SIZED_FOLD_FPP,
                }
            } else {
                let values: u64 = rgs.iter().map(|rg| rg.chunks[c].values).sum();
                BloomProps {
                    ndv: options.bloom.ndv.unwrap_or(values).max(1),
                    fpp: options.bloom.fpp.unwrap_or(DEFAULT_BLOOM_FILTER_FPP),
                }
            };
            let bytes = resize::ndv_fpp_bytes(props.ndv, props.fpp) as u64;
            bloom_memory = bloom_memory.saturating_add(bytes.saturating_mul(2));
            Some(props)
        })
        .collect();
    Ok(ResizeSetup {
        settings: RowGroupSettings {
            columns,
            codecs: codecs(rgs[0], options)?,
            blooms,
            writer_version: writer_version(inputs, &run.row_groups),
        },
        bitsets,
        from_sources,
        bloom_memory,
    })
}

/// Stages decode run `r` (`run`) into its staging file, and checks its values.
#[allow(clippy::too_many_arguments)]
fn stage_run(
    inputs: &Inputs,
    r: usize,
    run: &DecodeRun,
    setup: Option<&ResizeSetup>,
    options: &Options,
    staging_dir: &Path,
    budget: &RunBudget,
    temps: &mut TempFiles,
    stop: &Stop,
) -> Result<StagedRun> {
    let first = run.row_groups[0].input;
    let mut open = Some(OpenInput::open(inputs, first)?);
    let label = open.as_ref().expect("opened").label.clone();
    let arrow_schema = open.as_ref().expect("opened").metadata.schema().clone();

    let path = staging_path(staging_dir, r);
    let out = temps.create(&path)?;
    let properties = std::sync::Arc::new(
        WriterProperties::builder()
            .set_writer_version(inputs.file_level.writer_version())
            .set_created_by(created_by())
            // `ARROW:schema` among them, so the staging file decodes to the inputs' Arrow types.
            .set_key_value_metadata(inputs.file_level.key_value_metadata.clone())
            .set_sorting_columns(
                inputs
                    .order
                    .as_ref()
                    .filter(|_| !crate::test_hooks::fault("sorting-columns"))
                    .map(|o| o.sorting_columns()),
            )
            .build(),
    );
    let mut writer = StagingWriter::new(
        out,
        &path,
        inputs.file_level.schema.clone(),
        arrow_schema.clone(),
        properties,
        staging_dir,
        budget.threads,
        stop,
    )?;
    let mut staged = Staging {
        inputs,
        path: &path,
        units: Vec::new(),
    };
    match (run.kind, setup) {
        (DecodeKind::Recompress, _) => {
            for &id in &run.row_groups {
                stop.check()?;
                let input = OpenInput::reuse(&mut open, inputs, id.input)?;
                let settings = recompress_settings(inputs, id, options)?;
                writer.begin(&settings)?;
                for batch in input.batches(inputs, id, budget.batch_bytes)? {
                    stop.check()?;
                    writer.write(&batch?)?;
                }
                let rg = input.metadata.metadata().row_group(id.row_group);
                let trims = settings
                    .columns
                    .iter()
                    .enumerate()
                    .map(|(c, s)| {
                        let bloom = if s.bloom_filter {
                            match Sbbf::read_from_column_chunk(rg.column(c), &input.file) {
                                Ok(Some(f)) => Bloom::Carry(f),
                                Ok(None) => Bloom::None,
                                Err(e) => {
                                    return Err(Error::Refused(format!(
                                        "{}, row group {}, column `{}`: its bloom filter can't \
                                         be read: {e}",
                                        input.label,
                                        id.row_group,
                                        rg.column(c).column_path().string()
                                    )));
                                }
                            }
                        } else {
                            Bloom::None
                        };
                        Ok(ChunkTrim {
                            statistics: true,
                            column_index: s.statistics == EnabledStatistics::Page,
                            offset_index: s.offset_index,
                            bloom,
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                let offset_indexes = trims.iter().all(|t| t.offset_index);
                let written = writer.end(trims)?;
                staged.push(
                    vec![id],
                    inputs.row_group(id).rows,
                    &written,
                    false,
                    offset_indexes,
                )?;
            }
        }
        (DecodeKind::Resize { row_groups: count }, Some(setup)) => {
            stage_resized(
                inputs,
                run,
                count,
                setup,
                options,
                &arrow_schema,
                &mut open,
                &mut writer,
                &mut staged,
                budget,
                stop,
            )?;
        }
        (DecodeKind::Resize { .. }, None) => unreachable!("a resize run is set up first"),
    }
    drop(open);
    let units = staged.units;
    let (digest, bytes) = writer.finish()?;

    let hashed = hash_staging(&path, &label, budget.batch_bytes, stop)?;
    check_values(
        digest,
        hashed,
        &format!(
            "the values staged in {} from {label}, row groups {}",
            path.display(),
            describe_row_groups(&run.row_groups)
        ),
    )?;
    let all_offset_indexes = units.iter().all(|u| u.offset_indexes);
    let source = SourceFile {
        path: path.clone(),
        label: format!("staging file {} (of {label})", path.display()),
        bytes,
        row_groups: units.len(),
        page_index: if all_offset_indexes {
            PageIndexPolicy::Required
        } else {
            PageIndexPolicy::Optional
        },
    };
    Ok(StagedRun {
        path,
        units: units.into_iter().map(|u| u.unit).collect(),
        source,
    })
}

/// A resize run's rows, cut into row groups ([`resize`]): decoded input by input, one open at
/// a time, measured and compared row by row, and written in slices between the cuts.
#[allow(clippy::too_many_arguments)]
fn stage_resized(
    inputs: &Inputs,
    run: &DecodeRun,
    count: u64,
    setup: &ResizeSetup,
    options: &Options,
    arrow_schema: &arrow_schema::SchemaRef,
    open: &mut Option<OpenInput>,
    writer: &mut StagingWriter,
    staged: &mut Staging,
    budget: &RunBudget,
    stop: &Stop,
) -> Result<()> {
    let bounds = options
        .row_group_size
        .expect("a resize run is planned only with resizing on");
    let total: u64 = run
        .row_groups
        .iter()
        .map(|&id| inputs.row_group(id).uncompressed_bytes)
        .fold(0, u64::saturating_add);
    let sizer = RowSizer::new(arrow_schema.fields(), &inputs.file_level.schema)
        .map_err(|why| Error::Refused(format!("the inputs can't be resized: {why}")))?;
    let keys = inputs
        .order
        .as_ref()
        .map(|o| SortKeys::new(o.first(), arrow_schema.fields()))
        .transpose()
        .map_err(|why| Error::Refused(format!("the inputs can't be resized: {why}")))?;
    let mut cutter = Cutter::new(total, count, bounds.min, bounds.max);
    // The open row group's sources: positions in the run, and rows of each.
    let mut group: Vec<(usize, u64)> = Vec::new();
    // The first sort column's value in the row before.
    let mut previous: Option<Key<'static>> = None;
    let end = |writer: &mut StagingWriter,
               staged: &mut Staging,
               group: &mut Vec<(usize, u64)>,
               held: bool|
     -> Result<()> {
        let trims = resized_trims(inputs, run, setup, group);
        let offset_indexes = trims.iter().all(|t| t.offset_index);
        let written = writer.end(trims)?;
        let rows = group.iter().map(|&(_, r)| r).sum();
        let sources = group.iter().map(|&(k, _)| run.row_groups[k]).collect();
        group.clear();
        staged.push(sources, rows, &written, held, offset_indexes)
    };
    for (k, &id) in run.row_groups.iter().enumerate() {
        stop.check()?;
        let input = OpenInput::reuse(open, inputs, id.input)?;
        let summary = inputs.row_group(id);
        let mut scale = Scale::new(summary.uncompressed_bytes, summary.plain_bytes());
        for batch in input.batches(inputs, id, budget.batch_bytes)? {
            stop.check()?;
            let batch = batch?;
            let n = batch.num_rows();
            if n == 0 {
                continue;
            }
            let sizes = sizer.sizes(&batch);
            let column = keys.as_ref().map(|k| (k, k.column(&batch)));
            let mut start = 0;
            for (i, &size) in sizes.iter().enumerate() {
                let eligible = match &column {
                    None => true,
                    Some((k, col)) => {
                        let here = col.key(i);
                        let ord = if i > 0 {
                            Some(k.boundary(&col.key(i - 1), &here))
                        } else {
                            previous.as_ref().map(|p| k.boundary(p, &here))
                        };
                        match ord {
                            Some(Some(Ordering::Less)) => true,
                            Some(Some(Ordering::Equal))
                                if crate::test_hooks::fault("cut-in-ties") =>
                            {
                                true
                            }
                            Some(Some(Ordering::Greater)) => {
                                return Err(Error::Refused(format!(
                                    "{}, row group {}: sort column `{}` decreases between two \
                                     rows, so the rows are not in the declared order and can't \
                                     be resized in it; pass --no-sort-order, or the order they \
                                     are in with --sort-column",
                                    input.label,
                                    id.row_group,
                                    inputs
                                        .order
                                        .as_ref()
                                        .expect("keys need an order")
                                        .first()
                                        .path()
                                )));
                            }
                            _ => false,
                        }
                    }
                };
                if let Some(held) = cutter.row(scale.next(size), eligible) {
                    if i > start {
                        write_slice(writer, setup, &batch, start, i)?;
                        add_rows(&mut group, k, (i - start) as u64);
                    }
                    end(writer, staged, &mut group, held)?;
                    start = i;
                }
            }
            write_slice(writer, setup, &batch, start, n)?;
            add_rows(&mut group, k, (n - start) as u64);
            previous = column.map(|(_, col)| col.key(n - 1).into_owned());
        }
    }
    if !group.is_empty() {
        end(writer, staged, &mut group, cutter.held())?;
    }
    // Every boundary placed inside the run is a strict increase of the first sort column, as
    // the staged row groups' own statistics show.
    if let Some(order) = &inputs.order {
        let column = order.first();
        for (j, pair) in staged.units.windows(2).enumerate() {
            let (a, b) = (&pair[0].unit, &pair[1].unit);
            let (Some(x), Some(y)) = (&a.sort, &b.sort) else {
                continue;
            };
            if !column.strictly_before(x, y) {
                return Err(Error::Verification(format!(
                    "staging file {}: row groups {j} and {} are cut where sort column `{}` \
                     doesn't strictly increase: {} ends at {} and {} starts at {}",
                    staged.path.display(),
                    j + 1,
                    column.path(),
                    j,
                    column.render(column.last(x)),
                    j + 1,
                    column.render(column.first(y)),
                )));
            }
        }
    }
    Ok(())
}

/// Writes rows `start..end` of `batch` into the open row group, beginning one if none is.
fn write_slice(
    writer: &mut StagingWriter,
    setup: &ResizeSetup,
    batch: &RecordBatch,
    start: usize,
    end: usize,
) -> Result<()> {
    if start >= end {
        return Ok(());
    }
    if !writer.is_open() {
        writer.begin(&setup.settings)?;
    }
    writer.write(&batch.slice(start, end - start))
}

/// Adds `rows` rows of the run's source row group `k` to `group`.
fn add_rows(group: &mut Vec<(usize, u64)>, k: usize, rows: u64) {
    if rows == 0 {
        return;
    }
    match group.last_mut() {
        Some((last, r)) if *last == k => *r += rows,
        _ => group.push((k, rows)),
    }
}

/// What each chunk of a resized row group holding `group`'s rows keeps: a feature only if every
/// source chunk it holds rows of has it; a bloom filter sized from theirs ([`ResizeSetup`]).
fn resized_trims(
    inputs: &Inputs,
    run: &DecodeRun,
    setup: &ResizeSetup,
    group: &[(usize, u64)],
) -> Vec<ChunkTrim> {
    (0..setup.settings.columns.len())
        .map(|c| {
            let all = |f: &dyn Fn(&ChunkSettings) -> bool| {
                group
                    .iter()
                    .all(|&(k, _)| f(&inputs.row_group(run.row_groups[k]).chunks[c].settings))
            };
            let bloom = if setup.settings.blooms[c].is_some() && all(&|s| s.bloom_filter) {
                let max_bytes = setup.from_sources.then(|| {
                    let share: u128 = group
                        .iter()
                        .map(|&(k, rows)| {
                            let bitset = u128::from(setup.bitsets[k][c].unwrap_or(0));
                            let of = u128::from(inputs.row_group(run.row_groups[k]).rows.max(1));
                            bitset * u128::from(rows) / of
                        })
                        .sum();
                    resize::bitset_bytes(share)
                });
                Bloom::Built { max_bytes }
            } else {
                Bloom::None
            };
            ChunkTrim {
                statistics: all(&|s| s.statistics != EnabledStatistics::None),
                column_index: all(&|s| s.statistics == EnabledStatistics::Page),
                offset_index: all(&|s| s.offset_index),
                bloom,
            }
        })
        .collect()
}

/// The row groups a decode run has staged so far.
struct Staging<'a> {
    inputs: &'a Inputs,
    path: &'a Path,
    units: Vec<StagedRowGroup>,
}

/// A staged row group: the unit `write` plans with, and whether every chunk has an offset
/// index.
struct StagedRowGroup {
    unit: StagedUnit,
    offset_indexes: bool,
}

impl Staging<'_> {
    /// Records staged row group `written`, holding `rows` rows of `sources`, as a unit for
    /// re-planning; `tie_held` says whether a tie held it open, and `offset_indexes` whether
    /// every chunk kept its offset index. Fails verification if its rows aren't those, if it
    /// doesn't declare the order in force, or, with one, if its first sort column has no usable
    /// statistics.
    fn push(
        &mut self,
        sources: Vec<RowGroupId>,
        rows: u64,
        written: &RowGroupMetaData,
        tie_held: bool,
        offset_indexes: bool,
    ) -> Result<()> {
        let index = self.units.len();
        let fail = |what: String| {
            Error::Verification(format!(
                "staging file {}, row group {index} (from input {}, row group {}): {what}",
                self.path.display(),
                sources[0].input,
                sources[0].row_group
            ))
        };
        let written_rows = u64::try_from(written.num_rows()).unwrap_or(0);
        if written_rows != rows {
            return Err(fail(format!("has {written_rows} rows, not {rows}")));
        }
        let declared = self.inputs.order.as_ref().map(|o| o.sorting_columns());
        if written.sorting_columns() != declared.as_ref() {
            return Err(fail(format!(
                "declares sorting_columns {:?}, not {declared:?}",
                written.sorting_columns()
            )));
        }
        let sort = match &self.inputs.order {
            Some(order) => {
                let column = order.first();
                Some(
                    column
                        .bounds(written.column(column.leaf()).statistics())
                        .map_err(|p| fail(format!("sort column `{}` {p}", column.path())))?,
                )
            }
            None => None,
        };
        let max_page = sources
            .iter()
            .map(|&id| page_bound(self.inputs.row_group(id)))
            .max()
            .unwrap_or(0);
        self.units.push(StagedRowGroup {
            unit: StagedUnit {
                bytes: written
                    .columns()
                    .iter()
                    .map(|c| u64::try_from(c.compressed_size()).unwrap_or(0))
                    .sum(),
                uncompressed_bytes: u64::try_from(written.total_byte_size()).unwrap_or(0),
                rows,
                sources,
                sort,
                max_page,
                tie_held,
            },
            offset_indexes,
        });
        Ok(())
    }
}

/// Fails verification (exit 4) unless `staged`, the value hash of what was decoded from a
/// staging file, is `source`'s, the hash of what was decoded from the input. `what` names the
/// staged values.
pub fn check_values(source: ValueDigest, staged: ValueDigest, what: &str) -> Result<()> {
    if staged == source {
        return Ok(());
    }
    Err(Error::Verification(format!(
        "{what} don't hash to the input's: {} rows hash to {:016x}, against {} rows read from \
         the input hashing to {:016x}",
        staged.rows, staged.hash, source.rows, source.hash
    )))
}

fn describe_row_groups(ids: &[RowGroupId]) -> String {
    match (ids.first(), ids.last()) {
        (Some(a), Some(b)) if a == b => format!("{}", a.row_group),
        (Some(a), Some(b)) => format!("{}–{}", a.row_group, b.row_group),
        _ => String::new(),
    }
}

/// Decodes the staging file at `path` and hashes its values, as pass 1 hashed the input's.
fn hash_staging(path: &Path, of: &str, batch_bytes: u64, stop: &Stop) -> Result<ValueDigest> {
    let label = format!("staging file {} (of {of})", path.display());
    let file = File::open(path).map_err(|e| Error::io("can't reopen", path, e))?;
    let metadata = ArrowReaderMetadata::load(&file, ArrowReaderOptions::new())
        .map_err(|e| read_error(&label, path, "its footer can't be read", e))?;
    let mut hash = ValueHash::new(metadata.schema().fields()).map_err(Error::Refused)?;
    for (r, rg) in metadata.metadata().row_groups().iter().enumerate() {
        let decoded = rg
            .columns()
            .iter()
            .fold(0u64, |sum, c| sum.saturating_add(decoded_bytes(c)));
        let rows = u64::try_from(rg.num_rows()).unwrap_or(0);
        let what = format!("row group {r} can't be decoded");
        let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(
            file.try_clone()
                .map_err(|e| Error::io("can't reopen", path, e))?,
            metadata.clone(),
        )
        .with_row_groups(vec![r])
        .with_batch_size(rows_per_batch(rows, decoded, batch_bytes))
        .build()
        .map_err(|e| read_error(&label, path, &what, e))?;
        for batch in reader {
            stop.check()?;
            let batch = batch.map_err(|e| Error::Verification(format!("{label}: {what}: {e}")))?;
            hash.update(&batch);
        }
    }
    Ok(hash.digest())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Int64Array, RecordBatch};

    use super::*;

    fn digest(values: Vec<Option<i64>>) -> ValueDigest {
        let column: ArrayRef = Arc::new(Int64Array::from(values));
        let batch = RecordBatch::try_from_iter([("c", column)]).unwrap();
        let mut hash = ValueHash::new(batch.schema().fields()).unwrap();
        hash.update(&batch);
        hash.digest()
    }

    #[test]
    fn staged_values_must_hash_as_the_input_did() {
        let source = digest(vec![Some(1), None, Some(3)]);
        check_values(source, digest(vec![Some(1), None, Some(3)]), "x").unwrap();
        for different in [
            vec![Some(1), None, Some(4)],
            vec![Some(1), Some(3), None],
            vec![Some(3), None, Some(1)],
            vec![Some(1), None],
        ] {
            let err = check_values(source, digest(different), "the values staged").unwrap_err();
            assert_eq!(err.exit_code(), 4);
            assert!(
                err.to_string().contains("don't hash to the input's"),
                "{err}"
            );
        }
    }

    #[test]
    fn batches_are_at_least_a_row_and_at_most_the_row_group() {
        assert_eq!(rows_per_batch(1000, 1000, 100), 100);
        assert_eq!(rows_per_batch(1000, 10_000_000, 100), 1);
        assert_eq!(rows_per_batch(1000, 1000, 1 << 30), 1000);
        assert_eq!(rows_per_batch(1000, 0, 100), 1000);
        assert_eq!(rows_per_batch(0, 0, 100), 1);
    }
}
