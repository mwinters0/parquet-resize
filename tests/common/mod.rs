//! Test fixtures: Parquet files built with the `parquet` crate's Arrow writer, row group by row
//! group, so each test chooses exactly what its inputs hold. Nothing is committed as a binary.
//!
//! [`FileBuilder`] writes one file from Arrow batches, one batch per row group (an empty batch
//! is an empty row group), with the writer settings a test needs: `sorting_columns`, codec,
//! statistics, page index, bloom filters, key-value metadata, writer version. [`events`]
//! builds batches of a general-purpose table with a timestamp, an id, a `string_view` body (so
//! `ARROW:schema` matters), a list and a struct; [`events_nulls`] the same with nulls in the
//! nullable columns but the timestamp. [`Fixture`] owns a temporary directory to put
//! files in. [`tamper`] edits a written file's bytes for the cases no writer produces.
//! [`Running`] runs the built binary, with its test hooks, and reads its stderr as it comes.

#![allow(dead_code)]

use std::fs::File;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use arrow_array::builder::{ListBuilder, StringBuilder};
use arrow_array::{
    ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray, StringViewArray, StructArray,
    TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef, TimeUnit};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_writer::{ArrowWriterOptions, compute_leaves};
use parquet::basic::Compression;
use parquet::file::metadata::{KeyValue, SortingColumn};
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
use parquet::schema::types::ColumnPath;
use tempfile::TempDir;

/// The built binary.
pub const BIN: &str = env!("CARGO_BIN_EXE_parquet-resize");
/// The variable the binary's test hooks are read from (`src/test_hooks.rs`).
pub const HOOKS: &str = "PARQUET_RESIZE_TEST_HOOKS";
/// The longest a run of the binary in the tests may take.
pub const DEADLINE: Duration = Duration::from_secs(60);

/// A running binary whose stderr is read line by line as it comes.
pub struct Running {
    child: Child,
    lines: mpsc::Receiver<String>,
    stderr: Vec<String>,
}

impl Running {
    pub fn spawn(args: &[String], hooks: &str) -> Self {
        let mut child = Command::new(BIN)
            .args(args)
            .env(HOOKS, hooks)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("run parquet-resize");
        let err = child.stderr.take().unwrap();
        let (tx, lines) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(err).lines() {
                let Ok(line) = line else { break };
                if tx.send(line).is_err() {
                    break;
                }
            }
        });
        Running {
            child,
            lines,
            stderr: Vec::new(),
        }
    }

    /// Waits for a line of stderr containing `text`.
    pub fn wait_for(&mut self, text: &str) {
        let started = Instant::now();
        while started.elapsed() < DEADLINE {
            match self.lines.recv_timeout(Duration::from_millis(100)) {
                Ok(line) => {
                    let found = line.contains(text);
                    self.stderr.push(line);
                    if found {
                        return;
                    }
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }
        }
        let _ = self.child.kill();
        panic!("no {text:?} on stderr: {:#?}", self.stderr);
    }

    pub fn signal(&self, name: &str) {
        let status = Command::new("kill")
            .args(["-s", name, &self.child.id().to_string()])
            .status()
            .expect("run kill");
        assert!(status.success(), "kill -s {name} failed");
    }

    /// Waits for the process to exit, and returns its status and all of its stderr.
    pub fn finish(mut self) -> (ExitStatus, String) {
        let started = Instant::now();
        let status = loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                break status;
            }
            if started.elapsed() > DEADLINE {
                let _ = self.child.kill();
                panic!("the run didn't exit: {:#?}", self.stderr);
            }
            std::thread::sleep(Duration::from_millis(10));
        };
        // The reader thread ends with the pipe.
        self.stderr.extend(self.lines.iter());
        (status, self.stderr.join("\n"))
    }
}

/// A temporary directory for a test's files.
pub struct Fixture {
    dir: TempDir,
}

impl Fixture {
    pub fn new() -> Self {
        Fixture {
            dir: tempfile::tempdir().expect("create a temp dir"),
        }
    }

    /// The directory.
    pub fn dir(&self) -> &Path {
        self.dir.path()
    }

    /// A path for `name` in the directory.
    pub fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    /// Writes `builder` to `name` in the directory, returning its path.
    pub fn write(&self, name: &str, builder: FileBuilder) -> PathBuf {
        builder.write(&self.path(name))
    }
}

/// Builds one Parquet file, row group by row group.
pub struct FileBuilder {
    schema: SchemaRef,
    row_groups: Vec<RecordBatch>,
    props: Option<parquet::file::properties::WriterPropertiesBuilder>,
    key_values: Vec<KeyValue>,
    skip_arrow_schema: bool,
}

impl FileBuilder {
    /// A file with `schema` and no row groups yet. The writer's defaults apply: no compression,
    /// page-level statistics, a column and offset index, no bloom filters.
    pub fn new(schema: SchemaRef) -> Self {
        FileBuilder {
            schema,
            row_groups: Vec::new(),
            props: Some(WriterProperties::builder()),
            key_values: Vec::new(),
            skip_arrow_schema: false,
        }
    }

    /// Appends a row group holding `batch`'s rows (none, for an empty row group).
    pub fn row_group(mut self, batch: RecordBatch) -> Self {
        assert_eq!(
            batch.schema(),
            self.schema,
            "a row group with another schema"
        );
        self.row_groups.push(batch);
        self
    }

    /// Appends one row group per batch.
    pub fn row_groups(self, batches: impl IntoIterator<Item = RecordBatch>) -> Self {
        batches.into_iter().fold(self, Self::row_group)
    }

    /// Appends a row group with no rows.
    pub fn empty_row_group(self) -> Self {
        let empty = RecordBatch::new_empty(self.schema.clone());
        self.row_group(empty)
    }

    /// Changes the writer properties.
    pub fn props(
        mut self,
        f: impl FnOnce(
            parquet::file::properties::WriterPropertiesBuilder,
        ) -> parquet::file::properties::WriterPropertiesBuilder,
    ) -> Self {
        self.props = Some(f(self.props.take().unwrap()));
        self
    }

    /// Declares `sorting_columns` on every row group.
    pub fn sorting(self, columns: Vec<SortingColumn>) -> Self {
        self.props(|p| p.set_sorting_columns(Some(columns)))
    }

    /// Compresses every chunk with `compression`.
    pub fn compression(self, compression: Compression) -> Self {
        self.props(|p| p.set_compression(compression))
    }

    /// Writes no statistics for the leaf column at dotted `path`.
    pub fn no_statistics(self, path: &str) -> Self {
        let path = column_path(path);
        self.props(|p| p.set_column_statistics_enabled(path, EnabledStatistics::None))
    }

    /// Truncates min/max statistics (and column-index values) to `len` bytes.
    pub fn truncate_statistics(self, len: usize) -> Self {
        self.props(|p| {
            p.set_statistics_truncate_length(Some(len))
                .set_column_index_truncate_length(Some(len))
        })
    }

    /// Writes a page index (column and offset index), or not.
    pub fn page_index(self, on: bool) -> Self {
        self.props(|p| {
            if on {
                p.set_statistics_enabled(EnabledStatistics::Page)
                    .set_offset_index_disabled(false)
            } else {
                p.set_statistics_enabled(EnabledStatistics::Chunk)
                    .set_offset_index_disabled(true)
            }
        })
    }

    /// Writes a bloom filter for the leaf column at dotted `path`.
    pub fn bloom_filter(self, path: &str) -> Self {
        let path = column_path(path);
        self.props(|p| p.set_column_bloom_filter_enabled(path, true))
    }

    /// Writes the leaf column at dotted `path` without a dictionary, in `encoding`.
    pub fn encoding(self, path: &str, encoding: parquet::basic::Encoding) -> Self {
        let path = column_path(path);
        self.props(|p| {
            p.set_column_dictionary_enabled(path.clone(), false)
                .set_column_encoding(path, encoding)
        })
    }

    /// Writes with `version` (the file metadata's version and the data page format).
    pub fn writer_version(self, version: WriterVersion) -> Self {
        self.props(|p| p.set_writer_version(version))
    }

    /// Adds a key-value metadata entry.
    pub fn key_value(mut self, key: &str, value: &str) -> Self {
        self.key_values
            .push(KeyValue::new(key.to_owned(), value.to_owned()));
        self
    }

    /// Writes no `ARROW:schema` entry.
    pub fn skip_arrow_schema(mut self) -> Self {
        self.skip_arrow_schema = true;
        self
    }

    /// Writes the file to `path`, returning it.
    pub fn write(self, path: &Path) -> PathBuf {
        let file = File::create(path).expect("create a fixture file");
        self.write_to(file);
        path.to_owned()
    }

    /// Writes the file to memory.
    pub fn into_bytes(self) -> Vec<u8> {
        let mut out = Vec::new();
        self.write_to(&mut out);
        out
    }

    fn write_to<W: Write + Send>(mut self, out: W) {
        let mut props = self.props.take().unwrap();
        if !self.key_values.is_empty() {
            props = props.set_key_value_metadata(Some(std::mem::take(&mut self.key_values)));
        }
        let options = ArrowWriterOptions::new()
            .with_properties(props.build())
            .with_skip_arrow_metadata(self.skip_arrow_schema);
        let writer = ArrowWriter::try_new_with_options(out, self.schema.clone(), options)
            .expect("create the writer");
        // One row group per batch, empty ones included: the plain `ArrowWriter::write` skips
        // empty batches and cuts row groups by its own limits.
        let (mut file_writer, factory) = writer.into_serialized_writer().unwrap();
        for (i, batch) in self.row_groups.iter().enumerate() {
            let mut writers = factory.create_column_writers(i).unwrap();
            let mut leaves = writers.iter_mut();
            for (field, column) in self.schema.fields().iter().zip(batch.columns()) {
                for leaf in compute_leaves(field, column).unwrap() {
                    leaves.next().unwrap().write(&leaf).unwrap();
                }
            }
            let mut row_group = file_writer.next_row_group().unwrap();
            for writer in writers {
                writer
                    .close()
                    .unwrap()
                    .append_to_row_group(&mut row_group)
                    .unwrap();
            }
            row_group.close().unwrap();
        }
        file_writer.close().expect("finish the file");
    }
}

fn column_path(dotted: &str) -> ColumnPath {
    ColumnPath::new(dotted.split('.').map(str::to_owned).collect())
}

/// Ascending `sorting_columns` on leaf columns `leaves`, nulls last.
pub fn ascending(leaves: &[i32]) -> Vec<SortingColumn> {
    leaves
        .iter()
        .map(|&column_idx| SortingColumn {
            column_idx,
            descending: false,
            nulls_first: false,
        })
        .collect()
}

/// Descending `sorting_columns` on leaf columns `leaves`, nulls first.
pub fn descending(leaves: &[i32]) -> Vec<SortingColumn> {
    leaves
        .iter()
        .map(|&column_idx| SortingColumn {
            column_idx,
            descending: true,
            nulls_first: true,
        })
        .collect()
}

/// Leaf indices of the [`events`] table.
pub mod leaf {
    pub const TS: i32 = 0;
    pub const ID: i32 = 1;
    pub const BODY: i32 = 2;
    pub const TAGS: i32 = 3;
    pub const SOURCE: i32 = 4;
    pub const SIZE: i32 = 5;
}

/// The schema of the [`events`] table. Leaf columns, in order: `ts` (timestamp in
/// microseconds, no zone, nullable), `id` (int64), `body` (`string_view`, nullable),
/// `tags.list.element` (list of strings), `meta.source` and `meta.size` (a struct of a string
/// and an int32).
pub fn events_schema() -> SchemaRef {
    let tags_item = Field::new("element", DataType::Utf8, true);
    let meta = Fields::from(vec![
        Field::new("source", DataType::Utf8, true),
        Field::new("size", DataType::Int32, true),
    ]);
    Arc::new(Schema::new(vec![
        Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
        Field::new("id", DataType::Int64, false),
        Field::new("body", DataType::Utf8View, true),
        Field::new("tags", DataType::List(Arc::new(tags_item)), true),
        Field::new("meta", DataType::Struct(meta), true),
    ]))
}

/// A batch of the [`events`] table with one row per timestamp, ids counting up from
/// `first_id`.
pub fn events(ts: &[i64], first_id: i64) -> RecordBatch {
    events_opt(&ts.iter().copied().map(Some).collect::<Vec<_>>(), first_id)
}

/// Like [`events`], with nulls where `ts` has `None`.
pub fn events_opt(ts: &[Option<i64>], first_id: i64) -> RecordBatch {
    events_with(ts, first_id, false)
}

/// Like [`events`], with nulls in the other nullable columns: `body` where the id is a multiple
/// of 3, `tags` of 4, and `meta` of 5.
pub fn events_nulls(ts: &[i64], first_id: i64) -> RecordBatch {
    events_with(
        &ts.iter().copied().map(Some).collect::<Vec<_>>(),
        first_id,
        true,
    )
}

fn events_with(ts: &[Option<i64>], first_id: i64, nulls: bool) -> RecordBatch {
    let n = ts.len();
    let ids: Vec<i64> = (first_id..first_id + n as i64).collect();
    let null_at = |i: i64, every: i64| nulls && i % every == 0;
    let body: StringViewArray = ids
        .iter()
        .map(|&i| (!null_at(i, 3)).then(|| format!("message body {i}")))
        .collect();
    let mut tags = ListBuilder::new(StringBuilder::new()).with_field(Arc::new(Field::new(
        "element",
        DataType::Utf8,
        true,
    )));
    for &i in &ids {
        if null_at(i, 4) {
            tags.append(false);
            continue;
        }
        tags.values().append_value(format!("tag{}", i % 3));
        tags.values().append_value("all");
        tags.append(true);
    }
    let meta_nulls = nulls.then(|| {
        arrow_buffer::NullBuffer::from(ids.iter().map(|&i| !null_at(i, 5)).collect::<Vec<_>>())
    });
    let meta = StructArray::new(
        match events_schema().field(4).data_type() {
            DataType::Struct(f) => f.clone(),
            _ => unreachable!(),
        },
        vec![
            Arc::new(StringArray::from_iter_values(
                ids.iter().map(|i| format!("source{}", i % 2)),
            )) as ArrayRef,
            Arc::new(Int32Array::from_iter_values(ids.iter().map(|i| *i as i32))),
        ],
        meta_nulls,
    );
    RecordBatch::try_new(
        events_schema(),
        vec![
            Arc::new(TimestampMicrosecondArray::from(ts.to_vec())),
            Arc::new(Int64Array::from(ids)),
            Arc::new(body),
            Arc::new(tags.finish()),
            Arc::new(meta),
        ],
    )
    .unwrap()
}

/// `batch` (of the [`events`] table) with its `body` column replaced by `bodies`.
pub fn with_bodies(batch: &RecordBatch, bodies: Vec<Option<String>>) -> RecordBatch {
    let mut columns = batch.columns().to_vec();
    columns[2] = Arc::new(StringViewArray::from(bodies));
    RecordBatch::try_new(batch.schema(), columns).unwrap()
}

/// A builder for the [`events`] table.
pub fn events_file() -> FileBuilder {
    FileBuilder::new(events_schema())
}

/// Edits of written files, for cases no writer produces.
pub mod tamper {
    use std::path::Path;

    /// The serialized `FileMetaData` of `bytes`, and where it starts.
    fn footer(bytes: &[u8]) -> (usize, usize) {
        let n = bytes.len();
        let len = u32::from_le_bytes(bytes[n - 8..n - 4].try_into().unwrap()) as usize;
        (n - 8 - len, len)
    }

    /// Replaces the trailing magic with `PARE`, as an encrypted footer has.
    pub fn encrypted_footer_magic(path: &Path) {
        let mut bytes = std::fs::read(path).unwrap();
        let n = bytes.len();
        bytes[n - 4..].copy_from_slice(b"PARE");
        std::fs::write(path, bytes).unwrap();
    }

    /// Adds an `encryption_algorithm` (field 8, `AES_GCM_V1 {}`) to the footer, as a file in
    /// plaintext-footer mode has. The field uses the long-form header, so it is valid after any
    /// last field.
    pub fn plaintext_footer_encryption(path: &Path) {
        let bytes = std::fs::read(path).unwrap();
        let (start, len) = footer(&bytes);
        let mut metadata = bytes[start..start + len].to_vec();
        assert_eq!(
            metadata.pop(),
            Some(0),
            "FileMetaData ends with a stop field"
        );
        // field 8 (struct, long form), union field 1 (struct): {} ; end union ; end FileMetaData
        metadata.extend([0x0c, 0x10, 0x1c, 0x00, 0x00, 0x00]);
        let mut out = bytes[..start].to_vec();
        out.extend(&metadata);
        out.extend((metadata.len() as u32).to_le_bytes());
        out.extend(b"PAR1");
        std::fs::write(path, out).unwrap();
    }

    /// Removes the footer's column orders (`FileMetaData` field 7), as a writer that declares
    /// none leaves it. arrow-rs writes them last, as a list of `TYPE_DEFINED_ORDER`s.
    pub fn drop_column_orders(path: &Path, leaves: usize) {
        let bytes = std::fs::read(path).unwrap();
        let (start, len) = footer(&bytes);
        let metadata = &bytes[start..start + len];
        let mut orders = vec![0x19, ((leaves as u8) << 4) | 0x0c];
        for _ in 0..leaves {
            orders.extend([0x1c, 0x00, 0x00]);
        }
        orders.push(0x00);
        assert!(
            metadata.ends_with(&orders),
            "the column orders are the footer's last field"
        );
        let mut kept = metadata[..len - orders.len()].to_vec();
        kept.push(0x00);
        let mut out = bytes[..start].to_vec();
        out.extend(&kept);
        out.extend((kept.len() as u32).to_le_bytes());
        out.extend(b"PAR1");
        std::fs::write(path, out).unwrap();
    }
}
