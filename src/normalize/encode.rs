//! Encoding decoded batches into a staging file (`docs/spec.md`, "Re-encoding", "Memory and
//! threads"): a [`StagingWriter`] writes row groups one at a time, each begun with its writer
//! settings ([`RowGroupSettings`]), fed batches in row order, and ended with what each chunk
//! keeps of what the writer built ([`ChunkTrim`]). Where row groups begin and end is the
//! caller's: one per source row group for a codec change, where the run's rows are cut for
//! resizing ([`super::resize`]).
//!
//! **Columns in parallel.** Each batch's leaf columns are encoded by `ArrowColumnWriter`s, one
//! per leaf, and its top-level columns are added to the value hash ([`ValueHash`]); those are
//! independent tasks, which up to `threads` scoped threads take in turn. Each column's writer
//! sees its values in the same order whatever the thread count, so the bytes written don't
//! depend on it. Closing a row group's writers (compressing their last pages) is parallel too;
//! appending the chunks to the staging file is sequential, in column order.
//!
//! **Writers.** Column writers come from an `ArrowRowGroupWriterFactory` built over a file
//! writer that writes nowhere (`io::sink`), with the row group's properties: the factory takes
//! its properties from the file writer it is given, and the staging file's own writer only
//! appends finished chunks. Finished pages go to a [`SpillFactory`] store.

use std::fs::File;
use std::io::{self, BufWriter};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use parquet::arrow::arrow_writer::{
    ArrowColumnChunk, ArrowColumnWriter, ArrowLeafColumn, ArrowRowGroupWriterFactory,
    compute_leaves,
};
use parquet::bloom_filter::Sbbf;
use parquet::errors::ParquetError;
use parquet::file::metadata::RowGroupMetaDataPtr;
use parquet::file::properties::WriterPropertiesPtr;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::types::SchemaDescPtr;

use super::settings::RowGroupSettings;
use super::spill::SpillFactory;
use crate::assemble::write_error;
use crate::error::{Error, Result};
use crate::signals::Stop;
use crate::value_hash::{ValueDigest, ValueHash};

/// Writes one decode run's row groups into its staging file, hashing the values it is given.
pub struct StagingWriter {
    path: PathBuf,
    file: File,
    writer: SerializedFileWriter<BufWriter<File>>,
    schema: SchemaDescPtr,
    arrow_schema: SchemaRef,
    spill: Arc<SpillFactory>,
    /// The factory for the settings it was built with, kept while row groups share them.
    factory: Option<(RowGroupSettings, ArrowRowGroupWriterFactory)>,
    open: Option<OpenRowGroup>,
    row_groups: usize,
    hash: ValueHash,
    threads: usize,
    stop: Stop,
}

struct OpenRowGroup {
    writers: Vec<ArrowColumnWriter>,
}

/// What one chunk of a row group being ended keeps of what its writer built, and the bloom
/// filter it carries.
#[derive(Debug, Clone)]
pub struct ChunkTrim {
    /// Its statistics (dropped when a source chunk had none).
    pub statistics: bool,
    /// Its column index.
    pub column_index: bool,
    /// Its offset index.
    pub offset_index: bool,
    pub bloom: Bloom,
}

/// The bloom filter a chunk carries.
#[derive(Debug, Clone)]
pub enum Bloom {
    /// None.
    None,
    /// This one: its source's, carried as is.
    Carry(Sbbf),
    /// The one its writer built, folded to at most `max_bytes` if given.
    Built { max_bytes: Option<usize> },
}

impl StagingWriter {
    /// A writer into `file` (at `path`, created for it), whose footer carries `properties`'
    /// file-level metadata. `arrow_schema` is the decoded batches' schema; `threads` the
    /// encoders; spill files go in `spill_dir`.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        file: File,
        path: &Path,
        schema: SchemaDescPtr,
        arrow_schema: SchemaRef,
        properties: WriterPropertiesPtr,
        spill_dir: &Path,
        threads: usize,
        stop: &Stop,
    ) -> Result<Self> {
        let hash = ValueHash::new(arrow_schema.fields()).map_err(Error::Refused)?;
        let out = file
            .try_clone()
            .map_err(|e| Error::io("can't open", path, e))?;
        let writer = SerializedFileWriter::new(
            BufWriter::with_capacity(crate::hash::COPY_BUFFER, out),
            schema.root_schema_ptr(),
            properties,
        )
        .map_err(|e| write_error(path, "can't start writing", e))?;
        Ok(StagingWriter {
            path: path.to_owned(),
            file,
            writer,
            schema,
            arrow_schema,
            spill: Arc::new(SpillFactory::new(spill_dir.to_owned(), stop.clone())),
            factory: None,
            open: None,
            row_groups: 0,
            hash,
            threads: threads.max(1),
            stop: stop.clone(),
        })
    }

    /// Fails as writing the staging file failed, or as stopped.
    fn fail(&self, what: &str, e: ParquetError) -> Error {
        self.stop.explain(write_error(&self.path, what, e))
    }

    /// Begins a row group written with `settings`.
    pub fn begin(&mut self, settings: &RowGroupSettings) -> Result<()> {
        assert!(self.open.is_none(), "the previous row group is ended first");
        if self.factory.as_ref().is_none_or(|(s, _)| s != settings) {
            let properties = settings.properties(&self.schema);
            let nowhere =
                SerializedFileWriter::new(io::sink(), self.schema.root_schema_ptr(), properties)
                    .map_err(|e| self.fail("can't start writing", e))?;
            let factory = ArrowRowGroupWriterFactory::try_new(&nowhere, self.arrow_schema.clone())
                .map_err(|e| {
                    Error::Refused(format!(
                        "the inputs' Arrow schema can't be written to their Parquet schema: {e}"
                    ))
                })?
                .with_page_store_factory(self.spill.clone());
            self.factory = Some((settings.clone(), factory));
        }
        let (_, factory) = self.factory.as_ref().expect("just set");
        let writers = factory
            .create_column_writers(self.row_groups)
            .map_err(|e| self.fail("can't encode", e))?;
        self.open = Some(OpenRowGroup { writers });
        Ok(())
    }

    /// Whether a row group is begun and not yet ended.
    pub fn is_open(&self) -> bool {
        self.open.is_some()
    }

    /// Encodes `batch` into the open row group, and adds it to the value hash.
    pub fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        let open = self.open.as_mut().expect("a row group is begun first");
        let mut leaves: Vec<ArrowLeafColumn> = Vec::with_capacity(open.writers.len());
        for (field, column) in self.arrow_schema.fields().iter().zip(batch.columns()) {
            leaves.extend(compute_leaves(field, column).map_err(|e| {
                Error::Refused(format!("column `{}` can't be encoded: {e}", field.name()))
            })?);
        }
        let encoders: Vec<Mutex<(&mut ArrowColumnWriter, &ArrowLeafColumn)>> = open
            .writers
            .iter_mut()
            .zip(&leaves)
            .map(Mutex::new)
            .collect();
        let hashes: Vec<_> = self.hash.columns.iter_mut().map(Mutex::new).collect();
        let n = encoders.len();
        let result = run_tasks(self.threads, n + hashes.len(), |t| {
            if t < n {
                let mut guard = encoders[t].lock().expect("never poisoned");
                let (writer, leaf) = &mut *guard;
                writer.write(leaf)
            } else {
                hashes[t - n]
                    .lock()
                    .expect("never poisoned")
                    .update(batch.column(t - n));
                Ok(())
            }
        });
        drop(encoders);
        drop(hashes);
        result.map_err(|e| self.fail("can't encode into", e))?;
        self.hash.add_rows(batch.num_rows());
        crate::test_hooks::pause("pass1", &self.stop);
        Ok(())
    }

    /// Ends the open row group: closes its column writers, and appends their chunks to the
    /// staging file, each trimmed by `trims[c]`. Returns the row group's metadata.
    pub fn end(&mut self, trims: Vec<ChunkTrim>) -> Result<RowGroupMetaDataPtr> {
        let open = self.open.take().expect("a row group is begun first");
        let n = open.writers.len();
        let slots: Vec<Mutex<Option<ArrowColumnWriter>>> = open
            .writers
            .into_iter()
            .map(|w| Mutex::new(Some(w)))
            .collect();
        let closed: Vec<Mutex<Option<ArrowColumnChunk>>> =
            (0..n).map(|_| Mutex::new(None)).collect();
        run_tasks(self.threads, n, |t| {
            let writer = slots[t].lock().expect("never poisoned").take();
            let chunk = writer.expect("closed once").close()?;
            *closed[t].lock().expect("never poisoned") = Some(chunk);
            Ok(())
        })
        .map_err(|e| self.fail("can't encode into", e))?;

        let mut rg = self
            .writer
            .next_row_group()
            .map_err(|e| self.stop.explain(write_error(&self.path, "can't write", e)))?;
        for (chunk, trim) in closed.into_iter().zip(trims) {
            self.stop.check()?;
            let mut chunk = chunk.into_inner().expect("never poisoned").expect("closed");
            let close = chunk.close_mut();
            close.bloom_filter = match trim.bloom {
                Bloom::None => None,
                Bloom::Carry(source) => Some(source),
                Bloom::Built { max_bytes } => {
                    close.bloom_filter.take().map(|built| match max_bytes {
                        Some(max) if built.num_blocks() * BLOCK > max => fold(&built, max),
                        _ => built,
                    })
                }
            };
            if !trim.statistics && close.metadata.statistics().is_some() {
                close.metadata = close
                    .metadata
                    .clone()
                    .into_builder()
                    .clear_statistics()
                    .build()
                    .map_err(|e| {
                        self.stop
                            .explain(write_error(&self.path, "can't encode into", e))
                    })?;
            }
            if !trim.column_index || !trim.statistics {
                close.column_index = None;
            }
            if !trim.offset_index {
                close.offset_index = None;
            }
            chunk
                .append_to_row_group(&mut rg)
                .map_err(|e| self.stop.explain(write_error(&self.path, "can't write", e)))?;
        }
        let metadata = rg
            .close()
            .map_err(|e| self.stop.explain(write_error(&self.path, "can't write", e)))?;
        self.row_groups += 1;
        Ok(metadata)
    }

    /// Writes the footer, flushes and fsyncs the file, and returns the digest of every value
    /// written and the file's size.
    pub fn finish(mut self) -> Result<(ValueDigest, u64)> {
        assert!(self.open.is_none(), "the last row group is ended first");
        self.stop.check()?;
        // `finish` writes the footer and flushes the buffer through to the file.
        self.writer
            .finish()
            .map_err(|e| write_error(&self.path, "can't write the footer of", e))?;
        self.file
            .sync_all()
            .map_err(|e| Error::io("can't fsync", &self.path, e))?;
        let bytes = self
            .file
            .metadata()
            .map_err(|e| Error::io("can't stat", &self.path, e))?
            .len();
        Ok((self.hash.digest(), bytes))
    }
}

/// The bytes of one block of a bloom filter's bitset.
const BLOCK: usize = 32;

/// `filter` folded to `bytes`, a power of two below its size: each block of the result is the
/// OR of the blocks of `filter` that map to it, which is what inserting its values into a filter
/// of that size gives (`Sbbf::union`).
fn fold(filter: &Sbbf, bytes: usize) -> Sbbf {
    let mut out = Sbbf::new_with_num_of_bytes(bytes);
    out.union(filter)
        .expect("a power-of-two filter folds into a smaller power of two");
    out
}

/// Runs tasks `0..n` on up to `threads` scoped threads, each taking the next task in turn, and
/// returns the first error any task returned (the others stop taking tasks once one fails).
/// With one thread, or one task, they run on the calling thread, in order.
pub fn run_tasks<E: Send>(
    threads: usize,
    n: usize,
    task: impl Fn(usize) -> std::result::Result<(), E> + Sync,
) -> std::result::Result<(), E> {
    if threads <= 1 || n <= 1 {
        return (0..n).try_for_each(task);
    }
    let next = AtomicUsize::new(0);
    let failed: Mutex<Option<E>> = Mutex::new(None);
    std::thread::scope(|s| {
        for _ in 0..threads.min(n) {
            s.spawn(|| {
                loop {
                    let t = next.fetch_add(1, Ordering::Relaxed);
                    if t >= n || failed.lock().expect("never poisoned").is_some() {
                        break;
                    }
                    if let Err(e) = task(t) {
                        failed.lock().expect("never poisoned").get_or_insert(e);
                        break;
                    }
                }
            });
        }
    });
    match failed.into_inner().expect("never poisoned") {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tasks_all_run_and_the_first_failure_is_returned() {
        for threads in [1, 4] {
            let done: Vec<Mutex<bool>> = (0..50).map(|_| Mutex::new(false)).collect();
            run_tasks::<()>(threads, 50, |t| {
                *done[t].lock().unwrap() = true;
                Ok(())
            })
            .unwrap();
            assert!(done.iter().all(|d| *d.lock().unwrap()));
            let r = run_tasks(threads, 50, |t| if t == 7 { Err(t) } else { Ok(()) });
            assert_eq!(r, Err(7));
        }
    }
}
