//! Pass 2: writing each output by copying column chunks byte for byte from the inputs or from
//! staging, with the inputs' metadata carried over (`docs/spec.md`, "Writing" and "Metadata").
//!
//! **Sources.** A unit of the plan is copied from a row group of a [`SourceFile`]: an input
//! ([`UnitSource::Copy`]) or, once pass 1 has run, a staging file ([`UnitSource::Staged`]: row
//! group `index` of decode run `run`'s file). [`Sources`] maps units to files; pass 1 adds the
//! staging files with [`Sources::set_staging`]. A [`Reader`] keeps at most one source open,
//! with its footer and page index, and reopens when the next unit is in another file, so
//! inputs are read in order and one at a time.
//!
//! **Copying.** Each chunk goes through `SerializedRowGroupWriter::append_column` with a
//! `ColumnCloseResult` built from the source footer (statistics and size statistics in the
//! metadata, column index, offset index, bloom filter), as arrow-rs's `parquet-concat` does.
//! `append_column` streams the chunk from the reader's `get_read` through `io::copy`; the
//! reader passed is a [`HashingChunks`], whose `get_read` hands out a [`HashingRead`] over a
//! fixed buffer, so each chunk is hashed as it is copied and never held whole
//! (`findings.md`).
//!
//! **Metadata.** [`OutputMetadata`] is what every rewritten output's footer carries: the
//! inputs' key-value metadata (with the inputs' writers recorded under
//! [`SOURCE_CREATED_BY_KEY`]), `sorting_columns` for the order in force, the writer version,
//! and this tool's `created_by`. The writer is a plain `SerializedFileWriter`, which adds no
//! key-value entry of its own (`ARROW:schema` is copied, never regenerated).
//!
//! What was copied is returned as a [`WrittenOutput`], which [`crate::verify`] checks the
//! output against.

use std::fs::File;
use std::io::{self, BufReader, BufWriter, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use parquet::basic::ColumnOrder;
use parquet::bloom_filter::Sbbf;
use parquet::column::writer::ColumnCloseResult;
use parquet::errors::ParquetError;
use parquet::file::metadata::{
    ColumnChunkMetaData, KeyValue, PageIndexPolicy, ParquetMetaData, ParquetMetaDataOptions,
    ParquetMetaDataReader, SortingColumn,
};
use parquet::file::page_index::column_index::ColumnIndexMetaData;
use parquet::file::page_index::offset_index::OffsetIndexMetaData;
use parquet::file::properties::{WriterProperties, WriterPropertiesPtr, WriterVersion};
use parquet::file::reader::{ChunkReader, Length};
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::types::SchemaDescriptor;

use crate::error::{Error, Result};
use crate::footers::Inputs;
use crate::hash::{COPY_BUFFER, Digest, Hasher, HashingRead};
use crate::plan::{PlanUnit, UnitSource};
use crate::signals::Stop;

/// The key-value entry recording the inputs' writers: a JSON array of the distinct
/// `created_by` strings, in order of first appearance.
pub const SOURCE_CREATED_BY_KEY: &str = "parquet-resize.source_created_by";

/// The `created_by` every rewritten output carries: `parquet-resize version <version>`, in the
/// `<application> version <version>` form readers parse.
pub fn created_by() -> String {
    format!("{CREATED_BY_PREFIX}{}", env!("CARGO_PKG_VERSION"))
}

/// What every rewritten output's file metadata carries (`docs/spec.md`, "Metadata").
#[derive(Debug, Clone, PartialEq)]
pub struct OutputMetadata {
    pub created_by: String,
    /// The first input's entries, in its order, with [`SOURCE_CREATED_BY_KEY`] set to
    /// [`source_writers`].
    pub key_value_metadata: Option<Vec<KeyValue>>,
    pub writer_version: WriterVersion,
    /// The order in force, on every row group; `None` with none.
    pub sorting_columns: Option<Vec<SortingColumn>>,
    /// The inputs' column orders, which are the ones the writer derives from the schema.
    pub column_orders: Vec<ColumnOrder>,
}

impl OutputMetadata {
    /// The metadata outputs of `inputs` carry. Refuses the inputs if their column orders are
    /// not the ones arrow-rs writes: it derives every output's column orders from the schema,
    /// and can't be told otherwise (`findings.md`).
    pub fn new(inputs: &Inputs) -> Result<Self> {
        let fl = &inputs.file_level;
        let written: Vec<ColumnOrder> = fl
            .schema
            .columns()
            .iter()
            .map(|c| {
                ColumnOrder::column_order_for_type(
                    c.logical_type_ref(),
                    c.converted_type(),
                    c.physical_type(),
                )
            })
            .collect();
        match &fl.column_orders {
            Some(orders) if *orders == written => {}
            Some(orders) => {
                let (i, (theirs, ours)) = orders
                    .iter()
                    .zip(&written)
                    .enumerate()
                    .find(|(_, (a, b))| a != b)
                    .unwrap_or((0, (&ColumnOrder::UNDEFINED, &written[0])));
                return Err(Error::Refused(format!(
                    "the inputs declare column order {theirs} for column `{}`, but the Parquet \
                     writer would declare {ours}, so its statistics would be read in another \
                     order; such inputs can't be rewritten",
                    fl.schema.column(i).path().string()
                )));
            }
            None => {
                return Err(Error::Refused(
                    "the inputs declare no column orders, but the Parquet writer declares them \
                     for every column, so their statistics would be read in an order they may \
                     not follow; such inputs can't be rewritten"
                        .into(),
                ));
            }
        }
        Ok(OutputMetadata {
            created_by: created_by(),
            key_value_metadata: key_values(
                fl.key_value_metadata.as_deref(),
                &source_writers(inputs),
            ),
            writer_version: fl.writer_version(),
            sorting_columns: inputs.order.as_ref().map(|o| o.sorting_columns()),
            column_orders: written,
        })
    }

    /// The writer properties that make the writer stamp this metadata.
    pub fn properties(&self) -> WriterPropertiesPtr {
        Arc::new(
            WriterProperties::builder()
                .set_writer_version(self.writer_version)
                .set_created_by(self.created_by.clone())
                .set_key_value_metadata(self.key_value_metadata.clone())
                .set_sorting_columns(self.sorting_columns.clone())
                .build(),
        )
    }
}

/// The writers the outputs of `inputs` record under [`SOURCE_CREATED_BY_KEY`], distinct and in
/// order: each input's recorded writers (an input that is this tool's output lists those of
/// its own sources), then its `created_by`, unless that is this tool, whose sources are the
/// ones recorded. A rerun over this tool's outputs therefore records the same writers again.
pub fn source_writers(inputs: &Inputs) -> Vec<String> {
    let mut writers: Vec<String> = Vec::new();
    for f in &inputs.files {
        let own = f
            .created_by
            .as_deref()
            .filter(|c| !c.starts_with(CREATED_BY_PREFIX));
        for w in f.source_created_by.iter().map(String::as_str).chain(own) {
            if !writers.iter().any(|x| x == w) {
                writers.push(w.to_owned());
            }
        }
    }
    writers
}

/// The start of this tool's `created_by`, whatever its version.
const CREATED_BY_PREFIX: &str = "parquet-resize version ";

/// The first input's key-value entries with [`SOURCE_CREATED_BY_KEY`] set to `writers` (a JSON
/// array): the entry replaces an existing one in place, or is added last. With no writer to
/// record, the entries are as they were.
pub fn key_values(existing: Option<&[KeyValue]>, writers: &[String]) -> Option<Vec<KeyValue>> {
    if writers.is_empty() {
        return existing.map(<[KeyValue]>::to_vec);
    }
    let entry = KeyValue::new(
        SOURCE_CREATED_BY_KEY.to_owned(),
        serde_json::to_string(writers).expect("strings serialize"),
    );
    let mut out: Vec<KeyValue> = existing.unwrap_or_default().to_vec();
    match out.iter_mut().find(|kv| kv.key == SOURCE_CREATED_BY_KEY) {
        Some(kv) => *kv = entry,
        None => out.push(entry),
    }
    Some(out)
}

/// A file row groups are copied from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SourceId {
    /// Input `.0`.
    Input(usize),
    /// The staging file of decode run `.0`.
    Staging(usize),
}

/// A file to copy from, as it was when planned.
#[derive(Debug, Clone, PartialEq)]
pub struct SourceFile {
    pub path: PathBuf,
    /// How messages name it, e.g. `input 3 (path)`.
    pub label: String,
    /// Its size when planned; reopening it finds the same size, or it changed since.
    pub bytes: u64,
    /// Its row groups when planned, empty ones included.
    pub row_groups: usize,
    /// How its page index is read: `Required` when every chunk has an offset index, so one
    /// that has gone missing fails the read; `Optional` otherwise.
    pub page_index: PageIndexPolicy,
}

/// Where each unit's row group is copied from.
#[derive(Debug, Clone)]
pub struct Sources {
    inputs: Vec<SourceFile>,
    /// Per decode run, its staging file once pass 1 has written it.
    staging: Vec<Option<SourceFile>>,
}

impl Sources {
    /// The inputs as sources, and no staging files yet (one slot per decode run of
    /// `decode_runs`).
    pub fn new(inputs: &Inputs, decode_runs: usize) -> Self {
        let inputs = inputs
            .files
            .iter()
            .enumerate()
            .map(|(i, f)| SourceFile {
                path: f.path.clone(),
                label: format!("input {i} ({})", f.path.display()),
                bytes: f.bytes,
                row_groups: f.row_groups.len(),
                page_index: if f
                    .row_groups
                    .iter()
                    .flat_map(|rg| &rg.chunks)
                    .all(|c| c.data_pages.is_some())
                {
                    PageIndexPolicy::Required
                } else {
                    PageIndexPolicy::Optional
                },
            })
            .collect();
        Sources {
            inputs,
            staging: vec![None; decode_runs],
        }
    }

    /// Records decode run `run`'s staging file: its row group `k` is the run's staged unit
    /// `k`.
    pub fn set_staging(&mut self, run: usize, file: SourceFile) {
        self.staging[run] = Some(file);
    }

    /// The file and row group `unit` is copied from.
    pub fn locate(&self, unit: &PlanUnit) -> Result<(SourceId, usize)> {
        match unit.source {
            UnitSource::Copy(id) => Ok((SourceId::Input(id.input), id.row_group)),
            UnitSource::Staged { run, index } => match self.staging.get(run) {
                Some(Some(_)) => Ok((SourceId::Staging(run), index)),
                _ => Err(Error::Verification(format!(
                    "decode run {run} has no staging file to copy its row group {index} from"
                ))),
            },
        }
    }

    /// The file `id` names.
    pub fn file(&self, id: SourceId) -> &SourceFile {
        match id {
            SourceId::Input(i) => &self.inputs[i],
            SourceId::Staging(r) => self.staging[r]
                .as_ref()
                .expect("a staging source is located only once set"),
        }
    }
}

/// What footers are read with when chunks are copied and checked: everything, the page
/// encoding statistics in full (by default the reader keeps only the data pages' encodings, as a
/// mask, and `append_column` carries only the full form over; `findings.md`).
pub fn full_metadata() -> ParquetMetaDataOptions {
    ParquetMetaDataOptions::new().with_encoding_stats_as_mask(false)
}

/// An open source: the file, and its footer with its page index.
#[derive(Debug)]
pub struct OpenSource {
    pub id: SourceId,
    pub file: File,
    pub metadata: ParquetMetaData,
}

/// Keeps at most one source open.
#[derive(Debug, Default)]
pub struct Reader {
    open: Option<OpenSource>,
}

impl Reader {
    pub fn new() -> Self {
        Reader::default()
    }

    /// Source `id`, opened and its footer read unless it is the one already open, which is
    /// closed first.
    pub fn open(&mut self, sources: &Sources, id: SourceId) -> Result<&OpenSource> {
        if self.open.as_ref().is_some_and(|o| o.id == id) {
            return Ok(self.open.as_ref().unwrap());
        }
        self.open = None;
        let source = sources.file(id);
        let file =
            File::open(&source.path).map_err(|e| Error::io("can't open", &source.path, e))?;
        let bytes = file
            .metadata()
            .map_err(|e| Error::io("can't stat", &source.path, e))?
            .len();
        let changed = |what: String| {
            Error::Refused(format!(
                "{} has changed since its footer was read: {what}",
                source.label
            ))
        };
        if bytes != source.bytes {
            return Err(changed(format!(
                "it is {bytes} bytes, not {}",
                source.bytes
            )));
        }
        let metadata = ParquetMetaDataReader::new()
            .with_page_index_policy(source.page_index)
            .with_metadata_options(Some(full_metadata()))
            .parse_and_finish(&file)
            .map_err(|e| {
                Error::Refused(format!(
                    "{}: its footer or page index can't be read: {e}",
                    source.label
                ))
            })?;
        if metadata.num_row_groups() != source.row_groups {
            return Err(changed(format!(
                "it has {} row groups, not {}",
                metadata.num_row_groups(),
                source.row_groups
            )));
        }
        Ok(self.open.insert(OpenSource { id, file, metadata }))
    }

    /// Closes the open source, if any.
    pub fn close(&mut self) {
        self.open = None;
    }
}

/// A [`ChunkReader`] over a source file whose `get_read` hashes what it reads: each call starts
/// a new hash, so after `append_column` [`HashingChunks::digest`] is the copied chunk's.
/// `get_bytes` (bloom filters) is not hashed.
pub struct HashingChunks<'a> {
    file: &'a File,
    hasher: Arc<Mutex<Hasher>>,
    stop: Stop,
}

impl<'a> HashingChunks<'a> {
    pub fn new(file: &'a File, stop: Stop) -> Self {
        HashingChunks {
            file,
            hasher: Arc::new(Mutex::new(Hasher::new())),
            stop,
        }
    }

    /// The digest of what the last `get_read` reader has read.
    pub fn digest(&self) -> Digest {
        self.hasher.lock().expect("never poisoned").digest()
    }
}

impl Length for HashingChunks<'_> {
    fn len(&self) -> u64 {
        Length::len(self.file)
    }
}

impl ChunkReader for HashingChunks<'_> {
    type T = HashingRead<BufReader<File>>;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        *self.hasher.lock().expect("never poisoned") = Hasher::new();
        let mut file = self.file.try_clone()?;
        file.seek(SeekFrom::Start(start))?;
        Ok(HashingRead::new(
            BufReader::with_capacity(COPY_BUFFER, file),
            Arc::clone(&self.hasher),
            self.stop.clone(),
        ))
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        ChunkReader::get_bytes(self.file, start, length)
    }
}

/// A chunk as copied: what the output's chunk must match.
#[derive(Debug, Clone)]
pub struct CopiedChunk {
    /// The source chunk's metadata, at the source's offsets.
    pub source: ColumnChunkMetaData,
    pub column_index: Option<ColumnIndexMetaData>,
    pub offset_index: Option<OffsetIndexMetaData>,
    /// Whether the source chunk has a bloom filter, which was copied.
    pub bloom_filter: bool,
    /// The digest of the chunk's bytes, taken as they were copied.
    pub digest: Digest,
}

/// A row group as copied.
#[derive(Debug, Clone)]
pub struct CopiedRowGroup {
    pub source: SourceId,
    /// Its index in the source.
    pub row_group: usize,
    pub rows: u64,
    pub chunks: Vec<CopiedChunk>,
}

/// One output as written, before verification.
#[derive(Debug, Clone)]
pub struct WrittenOutput {
    pub row_groups: Vec<CopiedRowGroup>,
    /// The file's size.
    pub bytes: u64,
}

/// A Parquet error while writing `path`, as an I/O error (exit 5).
pub(crate) fn write_error(path: &Path, what: &str, e: ParquetError) -> Error {
    let error = match e {
        ParquetError::External(inner) => match inner.downcast::<io::Error>() {
            Ok(io) => *io,
            Err(other) => io::Error::other(other),
        },
        other => io::Error::other(other),
    };
    Error::io(what, path, error)
}

/// Writes `units` into `file` (at `path`, a temp name), copying each from its source, and
/// flushes it. The caller fsyncs and verifies it. Checks `stop` before every chunk, and within
/// each copy.
#[allow(clippy::too_many_arguments)]
pub fn assemble(
    file: &File,
    path: &Path,
    units: &[PlanUnit],
    sources: &Sources,
    reader: &mut Reader,
    schema: &SchemaDescriptor,
    properties: WriterPropertiesPtr,
    stop: &Stop,
) -> Result<WrittenOutput> {
    let out = BufWriter::with_capacity(COPY_BUFFER, file);
    let mut writer = SerializedFileWriter::new(out, schema.root_schema_ptr(), properties)
        .map_err(|e| write_error(path, "can't start writing", e))?;
    let mut row_groups = Vec::with_capacity(units.len());
    for unit in units {
        stop.check()?;
        let (id, r) = sources.locate(unit)?;
        let source = reader.open(sources, id)?;
        let label = &sources.file(id).label;
        let rg = source.metadata.row_group(r);
        if u64::try_from(rg.num_rows()).ok() != Some(unit.rows) {
            return Err(Error::Refused(format!(
                "{label}, row group {r}: has {} rows, not the {} planned; it has changed since \
                 its footer was read",
                rg.num_rows(),
                unit.rows
            )));
        }
        let page_index = source.metadata.page_index();
        let mut rg_out = writer
            .next_row_group()
            .map_err(|e| write_error(path, "can't write", e))?;
        let mut chunks = Vec::with_capacity(rg.num_columns());
        for (c, column) in rg.columns().iter().enumerate() {
            stop.check()?;
            let bloom_filter = Sbbf::read_from_column_chunk(column, &source.file).map_err(|e| {
                Error::Refused(format!(
                    "{label}, row group {r}, column `{}`: its bloom filter can't be read: {e}",
                    column.column_path().string()
                ))
            })?;
            let has_bloom_filter = bloom_filter.is_some();
            let column_index = page_index.and_then(|p| p.column_index(r, c)).cloned();
            let offset_index = page_index.and_then(|p| p.offset_index(r, c)).cloned();
            let close = ColumnCloseResult {
                bytes_written: u64::try_from(column.compressed_size()).unwrap_or(0),
                rows_written: unit.rows,
                metadata: column.clone(),
                bloom_filter,
                column_index: column_index.clone(),
                offset_index: offset_index.clone(),
            };
            let chunks_reader = HashingChunks::new(&source.file, stop.clone());
            rg_out.append_column(&chunks_reader, close).map_err(|e| {
                stop.explain(write_error(
                    path,
                    &format!(
                        "can't copy {label}, row group {r}, column `{}`, to",
                        column.column_path().string()
                    ),
                    e,
                ))
            })?;
            chunks.push(CopiedChunk {
                source: column.clone(),
                column_index,
                offset_index,
                bloom_filter: has_bloom_filter,
                digest: chunks_reader.digest(),
            });
        }
        rg_out
            .close()
            .map_err(|e| write_error(path, "can't write", e))?;
        row_groups.push(CopiedRowGroup {
            source: id,
            row_group: r,
            rows: unit.rows,
            chunks,
        });
    }
    stop.check()?;
    writer
        .finish()
        .map_err(|e| write_error(path, "can't write the footer of", e))?;
    drop(writer);
    let bytes = file
        .metadata()
        .map_err(|e| Error::io("can't stat", path, e))?
        .len();
    Ok(WrittenOutput { row_groups, bytes })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kv(key: &str, value: &str) -> KeyValue {
        KeyValue::new(key.to_owned(), value.to_owned())
    }

    fn strings(list: &[&str]) -> Vec<String> {
        list.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn the_record_is_added_last() {
        let existing = vec![kv("ARROW:schema", "x"), kv("b", "y")];
        let out = key_values(Some(&existing), &strings(&["w1", "w2"])).unwrap();
        assert_eq!(out[..2], existing[..]);
        assert_eq!(out[2].key, SOURCE_CREATED_BY_KEY);
        assert_eq!(out[2].value.as_deref(), Some(r#"["w1","w2"]"#));
    }

    #[test]
    fn an_existing_record_is_replaced_in_place() {
        let existing = vec![
            kv(SOURCE_CREATED_BY_KEY, r#"["w0"]"#),
            kv("ARROW:schema", "x"),
        ];
        let out = key_values(Some(&existing), &strings(&["w0", "w1"])).unwrap();
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].key, SOURCE_CREATED_BY_KEY);
        assert_eq!(out[0].value.as_deref(), Some(r#"["w0","w1"]"#));
        assert_eq!(out[1], existing[1]);
    }

    #[test]
    fn nothing_to_record_leaves_the_entries_alone() {
        assert_eq!(key_values(None, &[]), None);
        let existing = vec![kv("a", "1")];
        assert_eq!(key_values(Some(&existing), &[]), Some(existing.clone()));
    }
}
