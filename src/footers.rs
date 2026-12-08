//! Reading the inputs' footers and page indexes, and the checks made on them before planning
//! (`docs/spec.md`, "Inputs", "Declared sort order", and "Memory and threads" on footers).
//!
//! Inputs are read in the order given, one file open at a time. Each footer is checked against
//! the first input's (schema, key-value metadata, column orders), checked for encryption, and
//! reduced to an [`InputFile`]: the sizes and codecs planning needs, and the first sort
//! column's bounds per row group. The full footer is dropped; later stages read it again when
//! they copy from that input.
//!
//! With an order in force, every non-empty row group must have usable statistics on every sort
//! column, with no nulls or NaNs, and the row groups must be in order on the first sort column
//! within and across inputs (ties allowed). Empty row groups and empty files are skipped by
//! these checks.
//!
//! **Page bounds.** Each chunk's largest page is bounded by its `total_uncompressed_size`.
//! Given a memory budget, [`read_inputs_bounding_pages`] reads the page headers of every chunk
//! that bound is too loose for ([`crate::normalize::reads_page_headers`]: times three it
//! exceeds the budget, or it could cut its decode run's batch), while its input is open
//! ([`crate::pages`]), and bounds it by its largest page instead (`docs/spec.md`, "Memory and
//! threads").

mod encryption;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::File;
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};

use parquet::basic::{ColumnOrder, CompressionCodec};
use parquet::file::metadata::{
    ColumnChunkMetaData, KeyValue, PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader,
    RowGroupMetaData, SortingColumn,
};
use parquet::file::properties::WriterVersion;
use parquet::schema::types::{SchemaDescPtr, SchemaDescriptor};

use crate::assemble::SOURCE_CREATED_BY_KEY;
use crate::error::{Error, Result};
use crate::normalize::settings::ChunkSettings;
use crate::options::SortRequest;
use crate::sort::{Bounds, OrderInForce, OrderSource, SortColumn, StatsProblem};

const MAGIC: &[u8; 4] = b"PAR1";
const MAGIC_ENCRYPTED: &[u8; 4] = b"PARE";

/// Every input, summarised, with what outputs must carry and the order in force.
#[derive(Debug, Clone)]
pub struct Inputs {
    /// The inputs, in the order given.
    pub files: Vec<InputFile>,
    /// What every input shares, and outputs carry.
    pub file_level: FileLevel,
    /// The order in force, if any.
    pub order: Option<OrderInForce>,
}

/// One input file, summarised for planning.
#[derive(Debug, Clone, PartialEq)]
pub struct InputFile {
    pub path: PathBuf,
    /// The file's size on disk.
    pub bytes: u64,
    /// The footer's size: the serialized `FileMetaData` plus the 8-byte length and magic. The
    /// page index is stored outside it.
    pub footer_bytes: u64,
    /// Rows, from the file metadata.
    pub rows: u64,
    /// The file metadata's `version` (1 or 2).
    pub version: i32,
    /// The writer that wrote it.
    pub created_by: Option<String>,
    /// The writers its [`SOURCE_CREATED_BY_KEY`] entry lists, if it is this tool's output (a
    /// JSON array of strings; a value that isn't one counts as a single writer).
    pub source_created_by: Vec<String>,
    /// Whether any chunk has an offset index.
    pub has_offset_index: bool,
    /// Whether any chunk has a column index.
    pub has_column_index: bool,
    /// Every row group, including empty ones, in file order.
    pub row_groups: Vec<RowGroupSummary>,
}

impl InputFile {
    /// Whether the file has no rows.
    pub fn is_empty(&self) -> bool {
        self.row_groups.iter().all(RowGroupSummary::is_empty)
    }
}

/// One row group, summarised for planning.
#[derive(Debug, Clone, PartialEq)]
pub struct RowGroupSummary {
    pub rows: u64,
    /// Σ of its chunks' `total_compressed_size`: what it adds to a file.
    pub compressed_bytes: u64,
    /// Its `total_byte_size`: what a reader's memory pays for it.
    pub uncompressed_bytes: u64,
    /// One per leaf column, in schema order.
    pub chunks: Vec<ChunkSummary>,
    /// The first sort column's bounds, when an order is in force and the row group has rows.
    pub first_sort: Option<Bounds>,
}

impl RowGroupSummary {
    /// Whether the row group has no rows.
    pub fn is_empty(&self) -> bool {
        self.rows == 0
    }

    /// An estimate of its size decoded into Arrow arrays: the sum of its chunks'
    /// [`decoded_bytes`].
    pub fn decoded_bytes(&self) -> u64 {
        self.chunks
            .iter()
            .fold(0u64, |sum, c| sum.saturating_add(c.decoded_bytes))
    }

    /// Its rows' plain size, estimated from its footer: one byte per row plus its chunks'
    /// [`plain_bytes`]. Resizing measures each row in the same units from its values, and
    /// scales the row group's rows by its `total_byte_size` over this (`docs/spec.md`,
    /// "Re-encoding").
    pub fn plain_bytes(&self) -> u64 {
        self.chunks
            .iter()
            .fold(self.rows, |sum, c| sum.saturating_add(c.plain_bytes))
    }
}

/// The size of `column`'s values in Parquet's plain encoding, estimated from its metadata: its
/// non-null values (`num_values` less the statistics' null count, or all of them without one)
/// times their physical width (1 for a boolean), or for byte arrays their unencoded bytes from
/// the size statistics plus 4 bytes of length each; a byte-array chunk without size statistics
/// counts its `total_uncompressed_size` instead.
pub fn plain_bytes(column: &ColumnChunkMetaData) -> u64 {
    use parquet::basic::Type;
    let values = u64::try_from(column.num_values()).unwrap_or(0);
    let nulls = column
        .statistics()
        .and_then(|s| s.null_count_opt())
        .unwrap_or(0);
    let non_null = values.saturating_sub(nulls);
    match column.column_type() {
        Type::BYTE_ARRAY => match column
            .unencoded_byte_array_data_bytes()
            .and_then(|b| u64::try_from(b).ok())
        {
            Some(bytes) => bytes.saturating_add(non_null.saturating_mul(4)),
            None => u64::try_from(column.uncompressed_size()).unwrap_or(0),
        },
        t => non_null.saturating_mul(plain_width(t, column.column_descr().type_length())),
    }
}

/// Whether [`plain_bytes`] bounds `column`'s values' plain size from above: it counts a
/// fixed-width type's values (all of them, without a null count) at their width, and a byte
/// array's from its size statistics, but a byte array without them by its encoded size.
pub fn plain_bytes_bound(column: &ColumnChunkMetaData) -> bool {
    column.column_type() != parquet::basic::Type::BYTE_ARRAY
        || column.unencoded_byte_array_data_bytes().is_some()
}

/// A fixed-width physical type's width in Parquet's plain encoding, a boolean counted as one
/// byte (`type_length` is a fixed-length byte array's).
pub fn plain_width(t: parquet::basic::Type, type_length: i32) -> u64 {
    use parquet::basic::Type;
    match t {
        Type::BOOLEAN => 1,
        Type::INT32 | Type::FLOAT => 4,
        Type::INT64 | Type::DOUBLE => 8,
        Type::INT96 => 12,
        Type::FIXED_LEN_BYTE_ARRAY => u64::try_from(type_length).unwrap_or(0),
        Type::BYTE_ARRAY => 4,
    }
}

/// An estimate of `column`'s size decoded into Arrow arrays: its values times their width (16
/// bytes for a byte array's offset or view, the type's width otherwise), plus the bytes of its
/// byte-array values where size statistics give them, and at least its
/// `total_uncompressed_size`. A dictionary-encoded byte-array chunk without size statistics is
/// underestimated: its values are materialized when decoded.
pub fn decoded_bytes(column: &ColumnChunkMetaData) -> u64 {
    use parquet::basic::Type;
    let values = u64::try_from(column.num_values()).unwrap_or(0);
    let width: u64 = match column.column_type() {
        Type::BOOLEAN => 1,
        Type::INT32 | Type::FLOAT => 4,
        Type::INT64 | Type::DOUBLE => 8,
        Type::INT96 => 12,
        Type::FIXED_LEN_BYTE_ARRAY => {
            u64::try_from(column.column_descr().type_length()).unwrap_or(0)
        }
        Type::BYTE_ARRAY => 16,
    };
    let unencoded = column
        .unencoded_byte_array_data_bytes()
        .and_then(|b| u64::try_from(b).ok())
        .unwrap_or(0);
    let uncompressed = u64::try_from(column.uncompressed_size()).unwrap_or(0);
    values
        .saturating_mul(width)
        .saturating_add(unencoded)
        .max(uncompressed)
}

/// One column chunk, summarised.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkSummary {
    /// The codec (a file does not record its level).
    pub codec: CompressionCodec,
    /// `total_compressed_size`.
    pub compressed_bytes: u64,
    /// `total_uncompressed_size`.
    pub uncompressed_bytes: u64,
    /// Data pages, from the offset index, if the chunk has one.
    pub data_pages: Option<usize>,
    /// The largest data page's compressed size with its header, from the offset index.
    pub largest_page_bytes: Option<u64>,
    /// An upper bound on its largest page's uncompressed size: `total_uncompressed_size`, or,
    /// when its page headers were read, the largest `uncompressed_page_size` among them.
    pub max_page: u64,
    /// Whether `max_page` comes from the chunk's page headers.
    pub max_page_from_headers: bool,
    /// An estimate of its size decoded into Arrow arrays ([`decoded_bytes`]).
    pub decoded_bytes: u64,
    /// `num_values`: its leaf values, nulls included.
    pub values: u64,
    /// An estimate of its values' size in the plain encoding ([`plain_bytes`]).
    pub plain_bytes: u64,
    /// Whether `plain_bytes` is an upper bound on its values' plain size: always for a
    /// fixed-width type, and for a byte array when the chunk has size statistics
    /// ([`plain_bytes_bound`]).
    pub plain_bytes_bound: bool,
    /// Where its bloom filter starts, if it has one.
    pub bloom_offset: Option<u64>,
    /// How it was written, as far as its metadata shows.
    pub settings: ChunkSettings,
}

/// What every input shares, and outputs carry (`docs/spec.md`, "Metadata").
#[derive(Debug, Clone)]
pub struct FileLevel {
    /// The schema (identical across inputs).
    pub schema: SchemaDescPtr,
    /// Key-value metadata, as the first input has it. The others hold the same entries, but for
    /// [`SOURCE_CREATED_BY_KEY`], which each input may have or not, with any value.
    pub key_value_metadata: Option<Vec<KeyValue>>,
    /// Column orders (identical across inputs).
    pub column_orders: Option<Vec<ColumnOrder>>,
    /// The lowest file-metadata version among the inputs.
    pub version: i32,
}

impl FileLevel {
    /// The outputs' writer version: `PARQUET_2_0` only if every input's is.
    pub fn writer_version(&self) -> WriterVersion {
        if self.version >= 2 {
            WriterVersion::PARQUET_2_0
        } else {
            WriterVersion::PARQUET_1_0
        }
    }

    /// The column order of leaf `i` (legacy, if the inputs declare none).
    pub fn column_order(&self, i: usize) -> ColumnOrder {
        self.column_orders
            .as_ref()
            .and_then(|orders| orders.get(i).copied())
            .unwrap_or(ColumnOrder::UNDEFINED)
    }
}

/// A row group's position: input, then row group within it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RowGroupId {
    pub input: usize,
    pub row_group: usize,
}

impl Inputs {
    /// The row group at `id`.
    pub fn row_group(&self, id: RowGroupId) -> &RowGroupSummary {
        &self.files[id.input].row_groups[id.row_group]
    }

    /// Every row group, empty ones included, in data order.
    pub fn row_groups(&self) -> impl Iterator<Item = (RowGroupId, &RowGroupSummary)> {
        self.files.iter().enumerate().flat_map(|(input, f)| {
            f.row_groups
                .iter()
                .enumerate()
                .map(move |(row_group, rg)| (RowGroupId { input, row_group }, rg))
        })
    }

    /// Every row group with rows, in data order.
    pub fn non_empty_row_groups(&self) -> impl Iterator<Item = (RowGroupId, &RowGroupSummary)> {
        self.row_groups().filter(|(_, rg)| !rg.is_empty())
    }

    /// Whether every input is empty.
    pub fn is_empty(&self) -> bool {
        self.files.iter().all(InputFile::is_empty)
    }

    /// Whether an output may end after row group `a` and the next begin with row group `b`,
    /// where `b` follows `a` in data order, possibly in another input, and both have rows.
    /// With no order in force, any boundary is eligible. With one, the first sort column must
    /// strictly increase (in its declared direction) from `a` to `b`. A boundary next to an
    /// empty row group is never eligible under an order: an empty row group has no bounds, so
    /// the planner works across them.
    pub fn cut_eligible(&self, a: RowGroupId, b: RowGroupId) -> bool {
        let Some(order) = &self.order else {
            return true;
        };
        match (&self.row_group(a).first_sort, &self.row_group(b).first_sort) {
            (Some(x), Some(y)) => order.first().strictly_before(x, y),
            _ => false,
        }
    }
}

/// Reads and checks every input's footer, in the order given, one file at a time. Each chunk's
/// page bound is its `total_uncompressed_size`.
pub fn read_inputs(paths: &[PathBuf], request: &SortRequest) -> Result<Inputs> {
    read_inputs_with(paths, request, None)
}

/// [`read_inputs`], and the page headers of every chunk whose `total_uncompressed_size` is too
/// loose a bound under `budget`, re-encoding with `codec` (`--compression`'s, if given), to
/// bound its pages by the largest instead ([`crate::normalize::reads_page_headers`];
/// `docs/spec.md`, "Memory and threads").
pub fn read_inputs_bounding_pages(
    paths: &[PathBuf],
    request: &SortRequest,
    budget: u64,
    codec: Option<crate::options::Codec>,
) -> Result<Inputs> {
    read_inputs_with(paths, request, Some((budget, codec)))
}

fn read_inputs_with(
    paths: &[PathBuf],
    request: &SortRequest,
    budget: Option<(u64, Option<crate::options::Codec>)>,
) -> Result<Inputs> {
    let mut collector = Collector::new(request);
    for (index, path) in paths.iter().enumerate() {
        let footer = read_footer(index, path)?;
        collector.add(index, path, footer, budget)?;
    }
    collector.finish()
}

/// `input N (path)`, for messages.
fn label(index: usize, path: &Path) -> String {
    format!("input {index} ({})", path.display())
}

/// A footer as read, before it is summarised, with its file still open.
struct Footer {
    file: File,
    metadata: ParquetMetaData,
    file_bytes: u64,
    footer_bytes: u64,
    file_id: (u64, u64),
}

/// Reads one input's footer and page index, refusing what isn't plaintext Parquet.
fn read_footer(index: usize, path: &Path) -> Result<Footer> {
    let name = label(index, path);
    let io = |what: &str| {
        let name = name.clone();
        let what = what.to_owned();
        move |error| Error::Io {
            context: format!("{name}: {what}"),
            error,
        }
    };
    let refuse = |why: String| Error::Refused(format!("{name}: {why}"));

    let file = File::open(path).map_err(io("can't open"))?;
    let meta = file.metadata().map_err(io("can't stat"))?;
    if !meta.is_file() {
        return Err(refuse("is not a regular file".into()));
    }
    let len = meta.len();
    if len < 12 {
        return Err(refuse(format!(
            "is {len} bytes, too small to be a Parquet file"
        )));
    }
    let mut head = [0u8; 4];
    let mut tail = [0u8; 8];
    file.read_exact_at(&mut head, 0).map_err(io("can't read"))?;
    file.read_exact_at(&mut tail, len - 8)
        .map_err(io("can't read"))?;
    if &tail[4..] == MAGIC_ENCRYPTED || &head == MAGIC_ENCRYPTED {
        return Err(refuse(
            "is encrypted (its footer is encrypted); encrypted inputs are not supported".into(),
        ));
    }
    if &tail[4..] != MAGIC || &head != MAGIC {
        return Err(refuse(
            "is not a Parquet file (no `PAR1` magic at its start and end)".into(),
        ));
    }
    let metadata_len = u64::from(u32::from_le_bytes(tail[..4].try_into().unwrap()));
    if metadata_len + 12 > len {
        return Err(refuse(format!(
            "has a footer length ({metadata_len}) larger than the file ({len} bytes)"
        )));
    }
    let mut buf = vec![0u8; metadata_len as usize];
    file.read_exact_at(&mut buf, len - 8 - metadata_len)
        .map_err(io("can't read the footer"))?;

    match encryption::find(&buf) {
        Ok(None) => {}
        Ok(Some(encryption::Encryption::File)) => {
            return Err(refuse(
                "is encrypted (plaintext-footer mode: its footer names an encryption algorithm); \
                 encrypted inputs are not supported"
                    .into(),
            ));
        }
        Ok(Some(encryption::Encryption::Column { row_group, column })) => {
            return Err(refuse(format!(
                "is encrypted (row group {row_group}, column {column} has encrypted metadata); \
                 encrypted inputs are not supported"
            )));
        }
        Err(why) => return Err(refuse(format!("has a corrupt footer: {why}"))),
    }

    let metadata = ParquetMetaDataReader::decode_metadata(&buf)
        .map_err(|e| refuse(format!("has a footer that can't be read: {e}")))?;
    drop(buf);
    let mut reader = ParquetMetaDataReader::new_with_metadata(metadata)
        .with_page_index_policy(PageIndexPolicy::Optional);
    reader
        .read_page_indexes(&file)
        .map_err(|e| refuse(format!("has a page index that can't be read: {e}")))?;
    let metadata = reader
        .finish()
        .map_err(|e| refuse(format!("has a footer that can't be read: {e}")))?;
    Ok(Footer {
        file,
        metadata,
        file_bytes: len,
        footer_bytes: metadata_len + 8,
        file_id: (meta.dev(), meta.ino()),
    })
}

/// The first input's file-level metadata, which every other input must match.
struct Reference {
    index: usize,
    path: PathBuf,
    file_level: FileLevel,
}

/// The order being determined, while inputs are read.
enum OrderState {
    /// No order is in force, whatever the inputs declare (`--no-sort-order`).
    Unordered,
    /// The order is the inputs' declared one. `first` is the first non-empty row group's
    /// `sorting_columns` (`None` until one has been read, and inner `None` if it declares none),
    /// and `order` that declaration resolved.
    Declared {
        first: Option<(Option<Vec<SortingColumn>>, RowGroupId)>,
        order: Option<OrderInForce>,
    },
    /// `--sort-column`, resolved against the first input's schema once it has been read.
    Override(Option<OrderInForce>),
}

impl OrderState {
    fn order(&self) -> Option<&OrderInForce> {
        match self {
            OrderState::Unordered => None,
            OrderState::Declared { order, .. } | OrderState::Override(order) => order.as_ref(),
        }
    }
}

struct Collector<'a> {
    request: &'a SortRequest,
    reference: Option<Reference>,
    files: Vec<InputFile>,
    seen: HashMap<(u64, u64), usize>,
    state: OrderState,
    /// The last non-empty row group so far, with its first-sort-column bounds when an order is
    /// in force.
    previous: Option<(RowGroupId, Bounds)>,
    min_version: i32,
}

impl<'a> Collector<'a> {
    fn new(request: &'a SortRequest) -> Self {
        let state = match request {
            SortRequest::Declared => OrderState::Declared {
                first: None,
                order: None,
            },
            SortRequest::Columns(_) => OrderState::Override(None),
            SortRequest::Unordered => OrderState::Unordered,
        };
        Collector {
            request,
            reference: None,
            files: Vec::new(),
            seen: HashMap::new(),
            state,
            previous: None,
            min_version: i32::MAX,
        }
    }

    fn add(
        &mut self,
        index: usize,
        path: &Path,
        footer: Footer,
        budget: Option<(u64, Option<crate::options::Codec>)>,
    ) -> Result<()> {
        let name = label(index, path);
        if let Some(&earlier) = self.seen.get(&footer.file_id) {
            return Err(Error::Refused(format!(
                "{name} is the same file as {}; its rows would be written twice",
                label(earlier, &self.files[earlier].path)
            )));
        }
        self.seen.insert(footer.file_id, index);

        let md = &footer.metadata;
        let fm = md.file_metadata();
        match &self.reference {
            None => {
                self.reference = Some(Reference {
                    index,
                    path: path.to_owned(),
                    file_level: FileLevel {
                        schema: fm.schema_descr_ptr(),
                        key_value_metadata: fm.key_value_metadata().cloned(),
                        column_orders: fm.column_orders().cloned(),
                        version: fm.version(),
                    },
                });
                if let SortRequest::Columns(columns) = self.request {
                    let file_level = &self.reference.as_ref().unwrap().file_level;
                    let order = resolve_override(columns, file_level)?;
                    self.state = OrderState::Override(Some(order));
                }
            }
            Some(reference) => check_file_level(&name, md, reference)?,
        }
        self.min_version = self.min_version.min(fm.version());

        let refuse_negative = |what: &str, v: i64| {
            u64::try_from(v)
                .map_err(|_| Error::Refused(format!("{name}: has a negative {what} ({v})")))
        };
        let rows = refuse_negative("row count", fm.num_rows())?;
        let page_index = md.page_index();
        let mut row_groups = Vec::with_capacity(md.num_row_groups());
        for (r, rg) in md.row_groups().iter().enumerate() {
            let id = RowGroupId {
                input: index,
                row_group: r,
            };
            let rg_name = || format!("{name}, row group {r}");
            let mut chunks = Vec::with_capacity(rg.num_columns());
            let mut compressed_bytes = 0u64;
            for (c, col) in rg.columns().iter().enumerate() {
                let compressed = refuse_negative("compressed size", col.compressed_size())?;
                compressed_bytes = compressed_bytes.saturating_add(compressed);
                let offsets = page_index.and_then(|p| p.offset_index(r, c));
                let column_index = page_index.and_then(|p| p.column_index(r, c)).is_some();
                let uncompressed = refuse_negative("uncompressed size", col.uncompressed_size())?;
                let mut max_page = uncompressed;
                let mut max_page_from_headers = false;
                if budget.is_some_and(|(b, codec)| {
                    crate::normalize::reads_page_headers(
                        uncompressed,
                        col.compression_codec(),
                        rg.num_columns(),
                        codec,
                        b,
                    )
                }) {
                    let at = || format!("{}, column `{}`", rg_name(), col.column_path().string());
                    let walk =
                        crate::pages::largest_page(&footer.file, col).map_err(|e| match e {
                            crate::pages::PageError::Io(error) => Error::Io {
                                context: format!("{}: can't read its page headers", at()),
                                error,
                            },
                            crate::pages::PageError::Corrupt(why) => {
                                Error::Refused(format!("{}: {why}", at()))
                            }
                        })?;
                    max_page = walk.largest;
                    max_page_from_headers = true;
                }
                chunks.push(ChunkSummary {
                    codec: col.compression_codec(),
                    compressed_bytes: compressed,
                    uncompressed_bytes: uncompressed,
                    max_page,
                    max_page_from_headers,
                    decoded_bytes: decoded_bytes(col),
                    values: refuse_negative("value count", col.num_values())?,
                    plain_bytes: plain_bytes(col),
                    plain_bytes_bound: plain_bytes_bound(col),
                    bloom_offset: col
                        .bloom_filter_offset()
                        .and_then(|o| u64::try_from(o).ok()),
                    settings: ChunkSettings::infer(col, column_index, offsets.is_some()),
                    data_pages: offsets.map(|o| o.page_locations().len()),
                    largest_page_bytes: offsets.map(|o| {
                        o.page_locations()
                            .iter()
                            .map(|p| u64::try_from(p.compressed_page_size).unwrap_or(0))
                            .max()
                            .unwrap_or(0)
                    }),
                });
            }
            let mut summary = RowGroupSummary {
                rows: refuse_negative("row count", rg.num_rows())?,
                compressed_bytes,
                uncompressed_bytes: refuse_negative("total_byte_size", rg.total_byte_size())?,
                chunks,
                first_sort: None,
            };
            if !summary.is_empty() {
                self.declare(id, &rg_name(), rg)?;
                summary.first_sort = self.check_order(id, &rg_name(), rg)?;
            }
            row_groups.push(summary);
        }

        let page_index = md.page_index();
        self.files.push(InputFile {
            path: path.to_owned(),
            bytes: footer.file_bytes,
            footer_bytes: footer.footer_bytes,
            rows,
            version: fm.version(),
            created_by: fm.created_by().map(str::to_owned),
            source_created_by: source_created_by(fm.key_value_metadata().map(Vec::as_slice)),
            has_offset_index: page_index.is_some_and(|p| p.has_offset_indexes()),
            has_column_index: page_index.is_some_and(|p| p.has_column_indexes()),
            row_groups,
        });
        Ok(())
    }

    /// Records a non-empty row group's declared `sorting_columns`, when the order is the
    /// declared one: the first sets it, and every later one must agree.
    fn declare(&mut self, id: RowGroupId, rg_name: &str, rg: &RowGroupMetaData) -> Result<()> {
        let OrderState::Declared { first, order } = &mut self.state else {
            return Ok(());
        };
        let declared = rg.sorting_columns().filter(|c| !c.is_empty()).cloned();
        match first {
            None => {
                if let Some(columns) = &declared {
                    let file_level = &self.reference.as_ref().unwrap().file_level;
                    *order = Some(resolve_declared(columns, file_level, rg_name)?);
                }
                *first = Some((declared, id));
            }
            Some((expected, at)) if *expected != declared => {
                let at = format!(
                    "{}, row group {}",
                    label(at.input, &self.files[at.input].path),
                    at.row_group
                );
                let schema = &self.reference.as_ref().unwrap().file_level.schema;
                return Err(Error::Refused(format!(
                    "the inputs' row groups declare different sort orders: {rg_name} declares {}, \
                     but {at} declares {}. Pass --sort-column to state the order to keep, or \
                     --no-sort-order to keep none",
                    describe_sorting(declared.as_deref(), schema),
                    describe_sorting(expected.as_deref(), schema),
                )));
            }
            Some(_) => {}
        }
        Ok(())
    }

    /// Checks a non-empty row group's sort-column statistics and its order after the previous
    /// one, returning its first-sort-column bounds. Nothing to check with no order in force.
    fn check_order(
        &mut self,
        id: RowGroupId,
        rg_name: &str,
        rg: &RowGroupMetaData,
    ) -> Result<Option<Bounds>> {
        let Some(order) = self.state.order() else {
            return Ok(None);
        };
        let mut first = None;
        for column in order.columns() {
            let stats = rg.column(column.leaf()).statistics();
            let bounds = column.bounds(stats).map_err(|problem| {
                Error::Refused(format!(
                    "{rg_name}, sort column `{}` {problem}. {}",
                    column.path(),
                    advice(&problem)
                ))
            })?;
            first.get_or_insert(bounds);
        }
        let bounds = first.expect("an order has at least one column");
        let column = order.first();
        if let Some((prev_id, prev)) = &self.previous
            && !column.in_order(prev, &bounds)
        {
            let prev_name = if prev_id.input == id.input {
                format!("row group {}", prev_id.row_group)
            } else {
                format!(
                    "{}, row group {}",
                    label(prev_id.input, &self.files[prev_id.input].path),
                    prev_id.row_group
                )
            };
            let (start, end) = if column.descending() {
                ("maximum", "minimum")
            } else {
                ("minimum", "maximum")
            };
            // An inexact (truncated) bound can only refuse an order the exact values satisfy,
            // never accept one they break; say so when it may be the cause.
            let exact = if column.descending() {
                prev.min_exact && bounds.max_exact
            } else {
                prev.max_exact && bounds.min_exact
            };
            return Err(Error::Refused(format!(
                "{rg_name} is out of order on sort column `{}`{}: its {start} {} comes before \
                 the {end} {} of {prev_name}.{} The inputs must be given in data order",
                column.path(),
                if column.descending() {
                    " (descending)"
                } else {
                    ""
                },
                column.render(column.first(&bounds)),
                column.render(column.last(prev)),
                if exact {
                    ""
                } else {
                    " (These statistics are not exact, e.g. truncated, which can hide a tie.)"
                },
            )));
        }
        self.previous = Some((id, bounds.clone()));
        Ok(Some(bounds))
    }

    fn finish(self) -> Result<Inputs> {
        let Some(reference) = self.reference else {
            return Err(Error::Usage("no inputs given".into()));
        };
        let mut file_level = reference.file_level;
        file_level.version = self.min_version;
        let order = match self.state {
            OrderState::Unordered => None,
            OrderState::Declared { order, .. } | OrderState::Override(order) => order,
        };
        Ok(Inputs {
            files: self.files,
            file_level,
            order,
        })
    }
}

/// What to do about a sort column's statistics problem.
fn advice(problem: &StatsProblem) -> &'static str {
    match problem {
        StatsProblem::Nulls(_) | StatsProblem::Nans(_) | StatsProblem::NanBound => {
            "A sort order can't be kept over a column with nulls or NaNs: run with \
             --no-sort-order to keep none, or choose other columns with --sort-column"
        }
        _ => {
            "The order can't be checked or kept without usable statistics: run with \
             --no-sort-order to keep none, or choose other columns with --sort-column"
        }
    }
}

/// Resolves `--sort-column` against the schema. Unknown or unusable columns are usage errors.
fn resolve_override(
    columns: &[crate::options::SortColumnRequest],
    file_level: &FileLevel,
) -> Result<OrderInForce> {
    let schema = &file_level.schema;
    let resolved = columns
        .iter()
        .map(|c| {
            let leaf = (0..schema.num_columns())
                .find(|&i| schema.column(i).path().string() == c.path)
                .ok_or_else(|| {
                    Error::Usage(format!(
                        "--sort-column `{}` is not a leaf column of the inputs; they have: {}",
                        c.path,
                        leaf_paths(schema)
                    ))
                })?;
            SortColumn::new(
                schema,
                file_level.column_order(leaf),
                leaf,
                c.descending,
                c.descending,
            )
            .map_err(|why| Error::Usage(format!("--sort-column `{}`: {why}", c.path)))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(OrderInForce::new(resolved, OrderSource::Override))
}

/// Resolves a row group's declared `sorting_columns`. Unusable columns refuse the run.
fn resolve_declared(
    columns: &[SortingColumn],
    file_level: &FileLevel,
    rg_name: &str,
) -> Result<OrderInForce> {
    let schema = &file_level.schema;
    let resolved = columns
        .iter()
        .map(|c| {
            let leaf = usize::try_from(c.column_idx)
                .ok()
                .filter(|&i| i < schema.num_columns())
                .ok_or_else(|| {
                    Error::Refused(format!(
                        "{rg_name} declares sort column index {}, but the schema has {} leaf \
                         columns",
                        c.column_idx,
                        schema.num_columns()
                    ))
                })?;
            SortColumn::new(
                schema,
                file_level.column_order(leaf),
                leaf,
                c.descending,
                c.nulls_first,
            )
            .map_err(|why| {
                Error::Refused(format!(
                    "{rg_name} declares a sort order on {why}. Run with --no-sort-order to keep \
                     none, or choose other columns with --sort-column"
                ))
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(OrderInForce::new(resolved, OrderSource::Declared))
}

fn leaf_paths(schema: &SchemaDescriptor) -> String {
    (0..schema.num_columns())
        .map(|i| format!("`{}`", schema.column(i).path().string()))
        .collect::<Vec<_>>()
        .join(", ")
}

fn describe_sorting(columns: Option<&[SortingColumn]>, schema: &SchemaDescriptor) -> String {
    let Some(columns) = columns else {
        return "no sort order".into();
    };
    let names: Vec<String> = columns
        .iter()
        .map(|c| {
            let name = usize::try_from(c.column_idx)
                .ok()
                .filter(|&i| i < schema.num_columns())
                .map(|i| schema.column(i).path().string())
                .unwrap_or_else(|| format!("#{}", c.column_idx));
            format!(
                "{name}{}{}",
                if c.descending { " DESC" } else { "" },
                if c.nulls_first { " NULLS FIRST" } else { "" }
            )
        })
        .collect();
    format!("({})", names.join(", "))
}

/// Refuses an input whose file-level metadata differs from the first input's.
fn check_file_level(name: &str, md: &ParquetMetaData, reference: &Reference) -> Result<()> {
    let fm = md.file_metadata();
    let expected = &reference.file_level;
    let first = label(reference.index, &reference.path);
    if fm.schema_descr() != expected.schema.as_ref() {
        return Err(Error::Refused(format!(
            "{name} has a different schema from {first}: {}. Inputs must have identical schemas",
            schema_difference(fm.schema_descr(), &expected.schema)
        )));
    }
    if let Some(diff) = key_value_difference(
        fm.key_value_metadata().map(Vec::as_slice),
        expected.key_value_metadata.as_deref(),
    ) {
        return Err(Error::Refused(format!(
            "{name}'s key-value metadata differs from {first}'s: {diff}. Inputs must agree on \
             every entry"
        )));
    }
    if fm.column_orders() != expected.column_orders.as_ref() {
        let detail = match (fm.column_orders(), &expected.column_orders) {
            (Some(_), None) => "it declares column orders and the other doesn't".to_owned(),
            (None, Some(_)) => "it declares no column orders and the other does".to_owned(),
            (Some(a), Some(b)) => a
                .iter()
                .zip(b)
                .enumerate()
                .find(|(_, (x, y))| x != y)
                .map(|(i, (x, y))| {
                    format!(
                        "column `{}` is {x}, not {y}",
                        expected.schema.column(i).path().string()
                    )
                })
                .unwrap_or_else(|| "they have different lengths".to_owned()),
            (None, None) => unreachable!(),
        };
        return Err(Error::Refused(format!(
            "{name}'s column orders differ from {first}'s: {detail}"
        )));
    }
    Ok(())
}

/// The first difference between two schemas, in words.
fn schema_difference(a: &SchemaDescriptor, b: &SchemaDescriptor) -> String {
    if a.num_columns() != b.num_columns() {
        return format!(
            "it has {} leaf columns, not {} ({} against {})",
            a.num_columns(),
            b.num_columns(),
            leaf_paths(a),
            leaf_paths(b)
        );
    }
    for i in 0..a.num_columns() {
        let (x, y) = (a.column(i), b.column(i));
        let describe = |d: &parquet::schema::types::ColumnDescriptor| {
            format!(
                "`{}` {:?} {}{} (definition level {}, repetition level {})",
                d.path().string(),
                d.self_type().get_basic_info().repetition(),
                d.physical_type(),
                d.logical_type_ref()
                    .map(|l| format!(" {l:?}"))
                    .unwrap_or_default(),
                d.max_def_level(),
                d.max_rep_level()
            )
        };
        if x != y {
            return format!("leaf column {i} is {}, not {}", describe(&x), describe(&y));
        }
    }
    "they differ outside the leaf columns (a group's name, repetition or type, or a field id)"
        .into()
}

/// The writers a [`SOURCE_CREATED_BY_KEY`] entry in `kv` lists: none without one.
fn source_created_by(kv: Option<&[KeyValue]>) -> Vec<String> {
    let Some(value) = kv
        .unwrap_or_default()
        .iter()
        .find(|e| e.key == SOURCE_CREATED_BY_KEY)
        .and_then(|e| e.value.as_deref())
    else {
        return Vec::new();
    };
    serde_json::from_str(value).unwrap_or_else(|_| vec![value.to_owned()])
}

/// The first difference between two sets of key-value metadata, or `None` if they hold the
/// same entries (in any order). [`SOURCE_CREATED_BY_KEY`] is not compared: it differs between
/// this tool's outputs and the files it kept, and outputs merge it.
fn key_value_difference(a: Option<&[KeyValue]>, b: Option<&[KeyValue]>) -> Option<String> {
    fn entries(kv: Option<&[KeyValue]>) -> BTreeMap<&str, Vec<Option<&str>>> {
        let mut map: BTreeMap<&str, Vec<Option<&str>>> = BTreeMap::new();
        for e in kv
            .unwrap_or_default()
            .iter()
            .filter(|e| e.key != SOURCE_CREATED_BY_KEY)
        {
            map.entry(e.key.as_str())
                .or_default()
                .push(e.value.as_deref());
        }
        for values in map.values_mut() {
            values.sort();
        }
        map
    }
    let (a, b) = (entries(a), entries(b));
    let keys: BTreeSet<&str> = a.keys().chain(b.keys()).copied().collect();
    keys.into_iter()
        .find_map(|key| match (a.get(key), b.get(key)) {
            (Some(_), None) => Some(format!("it has entry `{key}`, which the other lacks")),
            (None, Some(_)) => Some(format!("it lacks entry `{key}`")),
            (Some(x), Some(y)) if x != y => Some(format!("entry `{key}` has a different value")),
            _ => None,
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kv(pairs: &[(&str, &str)]) -> Vec<KeyValue> {
        pairs
            .iter()
            .map(|(k, v)| KeyValue::new(k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn key_value_metadata_compares_as_a_set() {
        let a = kv(&[("x", "1"), ("y", "2")]);
        let b = kv(&[("y", "2"), ("x", "1")]);
        assert_eq!(key_value_difference(Some(&a), Some(&b)), None);
        assert_eq!(key_value_difference(None, Some(&[])), None);
        let c = kv(&[("x", "1"), ("y", "3")]);
        assert_eq!(
            key_value_difference(Some(&a), Some(&c)).unwrap(),
            "entry `y` has a different value"
        );
        let d = kv(&[("x", "1")]);
        assert!(
            key_value_difference(Some(&a), Some(&d))
                .unwrap()
                .contains("it has entry `y`")
        );
        assert!(
            key_value_difference(Some(&d), Some(&a))
                .unwrap()
                .contains("lacks entry `y`")
        );
        // The tool's own record of source writers is not compared.
        let mut e = a.clone();
        e.push(KeyValue::new(
            SOURCE_CREATED_BY_KEY.into(),
            r#"["w"]"#.to_owned(),
        ));
        assert_eq!(key_value_difference(Some(&a), Some(&e)), None);
    }

    #[test]
    fn recorded_writers_parse_from_their_entry() {
        assert!(source_created_by(None).is_empty());
        let kv = vec![KeyValue::new(
            SOURCE_CREATED_BY_KEY.into(),
            r#"["a","b"]"#.to_owned(),
        )];
        assert_eq!(source_created_by(Some(&kv)), ["a", "b"]);
        let kv = vec![KeyValue::new(
            SOURCE_CREATED_BY_KEY.into(),
            "plain".to_owned(),
        )];
        assert_eq!(source_created_by(Some(&kv)), ["plain"]);
    }
}
