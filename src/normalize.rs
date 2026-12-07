//! Pass 1: re-encoding the row groups that must change into staging files, with column
//! settings that mirror the inputs (`docs/spec.md`, "Re-encoding", "Memory and threads" and
//! "Verifying").
//!
//! Before anything is written, [`check_codecs`] refuses a re-encode whose codec level is
//! unknown, [`check_reencodable`] a schema the Arrow writer or the value hash can't handle, and
//! [`check_pages`] a page the memory budget can't decode.
//!
//! [`normalize`] then executes the plan's decode runs in order. For each, it opens the run's
//! input (one input at a time), reads its row groups in order with the Arrow reader, in batches
//! sized in bytes ([`RunBudget`]), and hands them to a [`StagingWriter`], which encodes columns
//! in parallel into the run's staging file and hashes the values ([`crate::value_hash`]). A
//! codec change ([`DecodeKind::Recompress`]) begins a staged row group at each source row
//! group, so the boundaries stay where they are; that, and the settings each staged row group
//! takes, are all that is specific to it. Once the staging file is written and fsynced, it is
//! decoded again and hashed, and the two hashes must match. What each run staged comes back as
//! a [`StagedRun`]: the exact [`StagedUnit`]s `write` re-plans with, and the file pass 2 copies
//! them from.

pub mod encode;
pub mod settings;
pub mod spill;

use std::fs::File;
use std::path::{Path, PathBuf};
use std::time::Instant;

use arrow_schema::ArrowError;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
};
use parquet::bloom_filter::Sbbf;
use parquet::errors::ParquetError;
use parquet::file::metadata::{PageIndexPolicy, RowGroupMetaData};
use parquet::file::properties::{
    DEFAULT_DICTIONARY_PAGE_SIZE_LIMIT, DEFAULT_PAGE_SIZE, WriterProperties, WriterVersion,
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
use encode::StagingWriter;
use settings::{RowGroupSettings, codec_memory, output_codec};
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
/// re-encoded with its own.
pub fn check_codecs(
    inputs: &Inputs,
    classification: &Classification,
    options: &Options,
) -> Result<()> {
    let requested = options.compression.map(|c| c.codec);
    for run in &classification.decode_runs {
        for &id in &run.row_groups {
            let rg = inputs.row_group(id);
            for (c, chunk) in rg.chunks.iter().enumerate() {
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
}

/// What one encoding thread holds besides its column writers': the page it is cutting,
/// assembled, and its compressed copy.
const PER_THREAD: u64 = 2 * DEFAULT_PAGE_SIZE as u64;

/// How decode run `run` spends `limits`:
/// - decoding holds `3P`, with `P` the run's largest page bound, and the encoder of the column
///   that page is in may hold the value again, encoded and compressed: `2P` more;
/// - each of the `n` leaf column writers holds, for its row group, a page being filled, a
///   dictionary, a spill buffer and its codec's state:
///   `H = page limit + dictionary page limit + spill buffer + codec memory`;
/// - what is left, `R = budget − 5P − n·H`, goes first to the batch, `S = min(BATCH_MAX, R /
///   4)`, which counts twice (the Arrow arrays, and the levels computed from them), and the
///   rest to threads, `2 × page limit` each: `T = clamp((R − 2S) / (2 × page limit), 1,
///   --threads or the CPU quota)`.
pub fn run_budget(
    inputs: &Inputs,
    run: &DecodeRun,
    options: &Options,
    limits: &Limits,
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
        .saturating_add(leaves.saturating_mul(per_column));
    let rest = limits.memory_budget.saturating_sub(fixed);
    let batch_bytes = (rest / 4).min(BATCH_MAX);
    let threads = usize::try_from((rest - 2 * batch_bytes) / PER_THREAD)
        .unwrap_or(usize::MAX)
        .clamp(1, limits.threads.max(1));
    RunBudget {
        largest_page,
        per_column,
        batch_bytes,
        threads,
    }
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
        )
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
        let budget = run_budget(inputs, run, options, limits);
        let s = stage_run(inputs, r, run, options, staging_dir, &budget, temps, stop)?;
        progress(&Staged {
            run: r,
            runs,
            input: run.row_groups[0].input,
            row_groups: s.units.len(),
            path: &s.path,
            bytes: s.source.bytes,
            threads: budget.threads,
            batch_bytes: budget.batch_bytes,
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

/// The settings staged row group `rg` (of an input written with file-metadata `version`) is
/// written with: its chunks', with each chunk's output codec.
fn row_group_settings(
    rg: &RowGroupSummary,
    version: i32,
    options: &Options,
) -> Result<RowGroupSettings> {
    let requested = options.compression.map(|c| c.codec);
    let codecs = rg
        .chunks
        .iter()
        .map(|c| {
            output_codec(c.codec, requested).map_err(|codec| {
                Error::Usage(format!(
                    "a chunk compressed with {codec} must be re-encoded: pass --compression"
                ))
            })
        })
        .collect::<Result<_>>()?;
    Ok(RowGroupSettings {
        columns: rg.chunks.iter().map(|c| c.settings).collect(),
        codecs,
        writer_version: if version >= 2 {
            WriterVersion::PARQUET_2_0
        } else {
            WriterVersion::PARQUET_1_0
        },
    })
}

/// Stages decode run `r` (`run`) into its staging file, and checks its values.
#[allow(clippy::too_many_arguments)]
fn stage_run(
    inputs: &Inputs,
    r: usize,
    run: &DecodeRun,
    options: &Options,
    staging_dir: &Path,
    budget: &RunBudget,
    temps: &mut TempFiles,
    stop: &Stop,
) -> Result<StagedRun> {
    let DecodeKind::Recompress = run.kind else {
        return Err(Error::NotImplemented("row-group resizing (pass 1)"));
    };
    let i = run.row_groups[0].input;
    let input = &inputs.files[i];
    let label = format!("input {i} ({})", input.path.display());
    let changed = |what: String| {
        Error::Refused(format!(
            "{label} has changed since its footer was read: {what}"
        ))
    };
    let file = File::open(&input.path).map_err(|e| Error::io("can't open", &input.path, e))?;
    let bytes = file
        .metadata()
        .map_err(|e| Error::io("can't stat", &input.path, e))?
        .len();
    if bytes != input.bytes {
        return Err(changed(format!("it is {bytes} bytes, not {}", input.bytes)));
    }
    let metadata = ArrowReaderMetadata::load(&file, ArrowReaderOptions::new())
        .map_err(|e| read_error(&label, &input.path, "its footer can't be read", e))?;
    if metadata.metadata().num_row_groups() != input.row_groups.len() {
        return Err(changed(format!(
            "it has {} row groups, not {}",
            metadata.metadata().num_row_groups(),
            input.row_groups.len()
        )));
    }

    let path = staging_path(staging_dir, r);
    let out = temps.create(&path)?;
    let properties = std::sync::Arc::new(
        WriterProperties::builder()
            .set_writer_version(inputs.file_level.writer_version())
            .set_created_by(created_by())
            // `ARROW:schema` among them, so the staging file decodes to the inputs' Arrow types.
            .set_key_value_metadata(inputs.file_level.key_value_metadata.clone())
            .set_sorting_columns(inputs.order.as_ref().map(|o| o.sorting_columns()))
            .build(),
    );
    let mut writer = StagingWriter::new(
        out,
        &path,
        inputs.file_level.schema.clone(),
        metadata.schema().clone(),
        properties,
        staging_dir,
        budget.threads,
        stop,
    )?;
    let mut units = Vec::with_capacity(run.row_groups.len());
    let mut all_offset_indexes = true;
    for &id in &run.row_groups {
        stop.check()?;
        let summary = inputs.row_group(id);
        let rg = metadata.metadata().row_group(id.row_group);
        if u64::try_from(rg.num_rows()).ok() != Some(summary.rows) {
            return Err(changed(format!(
                "row group {} has {} rows, not {}",
                id.row_group,
                rg.num_rows(),
                summary.rows
            )));
        }
        let settings = row_group_settings(summary, input.version, options)?;
        all_offset_indexes &= settings.columns.iter().all(|c| c.offset_index);
        let blooms = settings
            .columns
            .iter()
            .map(|c| c.bloom_filter)
            .collect::<Vec<_>>();
        writer.begin(settings)?;
        let batch = rows_per_batch(summary.rows, summary.decoded_bytes(), budget.batch_bytes);
        let what = format!("row group {} can't be decoded", id.row_group);
        let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(
            file.try_clone()
                .map_err(|e| Error::io("can't open", &input.path, e))?,
            metadata.clone(),
        )
        .with_row_groups(vec![id.row_group])
        .with_batch_size(batch)
        .build()
        .map_err(|e| read_error(&label, &input.path, &what, e))?;
        for batch in reader {
            stop.check()?;
            let batch = batch.map_err(|e| arrow_read_error(&label, &input.path, &what, e))?;
            writer.write(&batch)?;
        }
        let bloom_filters = blooms
            .iter()
            .enumerate()
            .map(|(c, &has)| {
                if !has {
                    return Ok(None);
                }
                Sbbf::read_from_column_chunk(rg.column(c), &file).map_err(|e| {
                    Error::Refused(format!(
                        "{label}, row group {}, column `{}`: its bloom filter can't be read: {e}",
                        id.row_group,
                        rg.column(c).column_path().string()
                    ))
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let written = writer.end(bloom_filters)?;
        units.push(staged_unit(inputs, id, summary, &written, &path)?);
    }
    let (digest, bytes) = writer.finish()?;
    drop(file);

    let staged = hash_staging(&path, &label, budget.batch_bytes, stop)?;
    check_values(
        digest,
        staged,
        &format!(
            "the values staged in {} from {label}, row groups {}",
            path.display(),
            describe_row_groups(&run.row_groups)
        ),
    )?;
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
        units,
        source,
    })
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

/// What staged row group `written` (re-encoded one to one from `source`, row group `id`) is, as
/// a unit for re-planning. Fails verification if its rows aren't its source's, or, with an
/// order in force, if its first sort column has no usable statistics.
fn staged_unit(
    inputs: &Inputs,
    id: RowGroupId,
    source: &RowGroupSummary,
    written: &RowGroupMetaData,
    path: &Path,
) -> Result<StagedUnit> {
    let fail = |what: String| {
        Error::Verification(format!(
            "staging file {}, the row group from input {}, row group {}: {what}",
            path.display(),
            id.input,
            id.row_group
        ))
    };
    let rows = u64::try_from(written.num_rows()).unwrap_or(0);
    if rows != source.rows {
        return Err(fail(format!("has {rows} rows, not {}", source.rows)));
    }
    let sort = match &inputs.order {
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
    Ok(StagedUnit {
        bytes: written
            .columns()
            .iter()
            .map(|c| u64::try_from(c.compressed_size()).unwrap_or(0))
            .sum(),
        uncompressed_bytes: u64::try_from(written.total_byte_size()).unwrap_or(0),
        rows,
        sources: vec![id],
        sort,
        max_page: page_bound(source),
    })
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
