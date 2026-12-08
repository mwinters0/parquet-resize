//! Writer settings that mirror the inputs (`docs/spec.md`, "Settings mirror the inputs"): what
//! each source chunk's metadata shows of how it was written, and the `WriterProperties` that
//! write a re-encoded row group the same way, with the output codec.

use std::sync::Arc;

use parquet::basic::{Compression, CompressionCodec, Encoding, PageType, Type as PhysicalType};
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::properties::{
    DEFAULT_DATA_PAGE_ROW_COUNT_LIMIT, DEFAULT_DICTIONARY_PAGE_SIZE_LIMIT, DEFAULT_PAGE_SIZE,
    DEFAULT_WRITE_BATCH_SIZE, EnabledStatistics, WriterProperties, WriterVersion,
};
use parquet::schema::types::SchemaDescriptor;

use crate::options::Codec;

/// How one source chunk was written, as far as its metadata shows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkSettings {
    /// Whether it is dictionary-encoded: it has a dictionary page, or dictionary-encoded data
    /// pages. The writer falls back from a full dictionary by itself, as the source's did.
    pub dictionary: bool,
    /// The encoding of its data pages that aren't dictionary-encoded, when its metadata names
    /// exactly one the writer can write for its type; `None` leaves the writer's default for
    /// the writer version.
    pub encoding: Option<Encoding>,
    /// `Page` with a column index, `Chunk` with chunk statistics only, `None` without either.
    pub statistics: EnabledStatistics,
    /// Whether it has an offset index.
    pub offset_index: bool,
    /// Whether it has a bloom filter.
    pub bloom_filter: bool,
}

impl ChunkSettings {
    /// The settings `column` was written with. `column_index` and `offset_index` say whether
    /// the file's page index has them for this chunk.
    pub fn infer(column: &ColumnChunkMetaData, column_index: bool, offset_index: bool) -> Self {
        let is_dict =
            |e: &Encoding| matches!(e, Encoding::PLAIN_DICTIONARY | Encoding::RLE_DICTIONARY);
        // The data pages' encodings, from the page encoding statistics where there are any.
        let data_pages: Option<Vec<Encoding>> = column
            .page_encoding_stats_mask()
            .map(|mask| mask.encodings().collect())
            .or_else(|| {
                column.page_encoding_stats().map(|stats| {
                    stats
                        .iter()
                        .filter(|s| {
                            matches!(s.page_type, PageType::DATA_PAGE | PageType::DATA_PAGE_V2)
                        })
                        .map(|s| s.encoding)
                        .collect()
                })
            });
        let has_dictionary_page = column.dictionary_page_offset().is_some();
        let (dictionary, mut values): (bool, Vec<Encoding>) = match data_pages {
            Some(data) => (
                has_dictionary_page || data.iter().any(is_dict),
                data.into_iter().filter(|e| !is_dict(e)).collect(),
            ),
            None => {
                // Every encoding the chunk uses: the levels' (RLE, BIT_PACKED) and, with a
                // dictionary, the dictionary page's (PLAIN) are not the data pages'.
                let all: Vec<Encoding> = column.encodings().collect();
                let dictionary = has_dictionary_page || all.iter().any(is_dict);
                // BIT_PACKED is deprecated, but old files name it for their levels.
                #[allow(deprecated)]
                let levels = [Encoding::RLE, Encoding::BIT_PACKED];
                let values = all
                    .into_iter()
                    .filter(|e| {
                        !is_dict(e) && !levels.contains(e) && !(dictionary && *e == Encoding::PLAIN)
                    })
                    .collect();
                (dictionary, values)
            }
        };
        values.dedup();
        let physical = column.column_descr().physical_type();
        let encoding = match values.as_slice() {
            [e] if writable(*e, physical) => Some(*e),
            _ => None,
        };
        let statistics = if column_index {
            EnabledStatistics::Page
        } else if column.statistics().is_some() {
            EnabledStatistics::Chunk
        } else {
            EnabledStatistics::None
        };
        ChunkSettings {
            dictionary,
            encoding,
            statistics,
            offset_index,
            bloom_filter: column.bloom_filter_offset().is_some(),
        }
    }
}

/// Whether arrow-rs's writer can write data pages of `physical` in `encoding`, as the fallback
/// from a dictionary or on their own.
fn writable(encoding: Encoding, physical: PhysicalType) -> bool {
    use PhysicalType as T;
    match encoding {
        Encoding::PLAIN => true,
        Encoding::RLE => physical == T::BOOLEAN,
        Encoding::DELTA_BINARY_PACKED => matches!(physical, T::INT32 | T::INT64),
        Encoding::DELTA_LENGTH_BYTE_ARRAY => physical == T::BYTE_ARRAY,
        Encoding::DELTA_BYTE_ARRAY => matches!(physical, T::BYTE_ARRAY | T::FIXED_LEN_BYTE_ARRAY),
        Encoding::BYTE_STREAM_SPLIT => matches!(
            physical,
            T::FLOAT | T::DOUBLE | T::INT32 | T::INT64 | T::FIXED_LEN_BYTE_ARRAY
        ),
        _ => false,
    }
}

/// The codec a re-encoded chunk is written with: `--compression` when given; without it, the
/// chunk's own codec if that has no level a file would have to record (uncompressed, snappy,
/// lz4_raw). `Err` gives the chunk's codec when it has a level (zstd, gzip, brotli) or can't be
/// written (lzo, Hadoop lz4): then `--compression` is required.
pub fn output_codec(
    chunk: CompressionCodec,
    requested: Option<Codec>,
) -> Result<Compression, CompressionCodec> {
    if let Some(codec) = requested {
        return Ok(codec.compression());
    }
    match chunk {
        CompressionCodec::UNCOMPRESSED => Ok(Compression::UNCOMPRESSED),
        CompressionCodec::SNAPPY => Ok(Compression::SNAPPY),
        CompressionCodec::LZ4_RAW => Ok(Compression::LZ4_RAW),
        other => Err(other),
    }
}

/// How a re-encoded row group is written: per column, its settings, codec and bloom filter,
/// and the data page version.
#[derive(Debug, Clone, PartialEq)]
pub struct RowGroupSettings {
    pub columns: Vec<ChunkSettings>,
    pub codecs: Vec<Compression>,
    /// Per column, the bloom filter the writer builds, if it builds one: only for resized row
    /// groups (a chunk re-encoded one to one carries its source's).
    pub blooms: Vec<Option<BloomProps>>,
    /// `PARQUET_2_0` (data pages v2, and v2's default fallback encodings) when the source
    /// files' version is 2.
    pub writer_version: WriterVersion,
}

/// A bloom filter the writer builds: arrow-rs sizes it for `ndv` distinct values at false
/// positive probability `fpp`, and when the chunk is written folds it while its estimated
/// probability stays within `fpp`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BloomProps {
    pub ndv: u64,
    pub fpp: f64,
}

impl RowGroupSettings {
    /// The properties column writers are created with: these settings per column, everything
    /// else at arrow-rs's defaults (page and dictionary page size limits, the page row-count
    /// limit, statistics truncation). The offset index is always built; the chunks whose
    /// sources had none drop it.
    pub fn properties(&self, schema: &SchemaDescriptor) -> Arc<WriterProperties> {
        let mut b = WriterProperties::builder()
            .set_writer_version(self.writer_version)
            .set_offset_index_disabled(false)
            .set_bloom_filter_enabled(false);
        for (i, ((s, codec), bloom)) in self
            .columns
            .iter()
            .zip(&self.codecs)
            .zip(&self.blooms)
            .enumerate()
        {
            let path = schema.column(i).path().clone();
            b = b
                .set_column_dictionary_enabled(path.clone(), s.dictionary)
                .set_column_statistics_enabled(path.clone(), s.statistics)
                .set_column_compression(path.clone(), *codec);
            if let Some(bloom) = bloom {
                b = b
                    .set_column_bloom_filter_enabled(path.clone(), true)
                    .set_column_bloom_filter_fpp(path.clone(), bloom.fpp)
                    .set_column_bloom_filter_max_ndv(path.clone(), bloom.ndv);
            }
            if let Some(e) = s.encoding {
                b = b.set_column_encoding(path, e);
            }
        }
        Arc::new(b.build())
    }
}

/// How informative a statistics level is: none, chunk, page.
pub fn statistics_rank(s: EnabledStatistics) -> u8 {
    match s {
        EnabledStatistics::None => 0,
        EnabledStatistics::Chunk => 1,
        EnabledStatistics::Page => 2,
    }
}

/// The settings a resized chunk is written with, from the settings of every source chunk of its
/// column in the decode run (`docs/spec.md`, "Metadata"). Dictionary encoding and the data page
/// encoding are fixed before any row is written, so they hold for the whole run: a dictionary
/// only if every source chunk has one, an encoding only if every source chunk names the same
/// one. The others are computed as generously as any row group of the run may keep them (the
/// highest statistics level, an offset index and a bloom filter if any source chunk has one),
/// and each row group drops what not all of its own sources have when it is ended.
pub fn merge(sources: &[ChunkSettings]) -> ChunkSettings {
    let first = sources.first().copied().expect("a run has row groups");
    ChunkSettings {
        dictionary: sources.iter().all(|s| s.dictionary),
        encoding: first
            .encoding
            .filter(|e| sources.iter().all(|s| s.encoding == Some(*e))),
        statistics: sources
            .iter()
            .map(|s| s.statistics)
            .max_by_key(|s| statistics_rank(*s))
            .unwrap_or(EnabledStatistics::None),
        offset_index: sources.iter().any(|s| s.offset_index),
        bloom_filter: sources.iter().any(|s| s.bloom_filter),
    }
}

/// What bounds the pages one leaf column's writer compresses in a decode run
/// ([`ColumnPages::largest`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ColumnPages {
    /// The column's physical type, and a fixed-length byte array's width.
    pub physical: PhysicalType,
    pub type_length: i32,
    /// Its bit widths for definition and repetition levels.
    pub def_bits: u32,
    pub rep_bits: u32,
    /// Whether its pages are data pages v1, which compress the levels with the values.
    pub v1: bool,
    /// The largest page among the run's chunks of the column, or a bound on it
    /// ([`crate::normalize::RunPages`]): no value is larger, since a value lies within one page
    /// of its source.
    pub page_bound: u64,
    /// The most values (levels) of the column one output row group can hold: a source row
    /// group's for a codec change, the run's for a resize run.
    pub values: u64,
    /// An upper bound on those values' size in the plain encoding, where the footers give one
    /// ([`crate::footers::ChunkSummary::plain_bytes_bound`]).
    pub plain_bytes: Option<u64>,
    /// Whether its data pages may be `DELTA_BYTE_ARRAY`.
    pub delta_byte_array: bool,
}

/// arrow-rs's data page and dictionary page size limits, at their defaults
/// ([`RowGroupSettings::properties`] sets neither).
const PAGE_LIMIT: u64 = DEFAULT_PAGE_SIZE as u64;
const DICTIONARY_LIMIT: u64 = DEFAULT_DICTIONARY_PAGE_SIZE_LIMIT as u64;

/// The most values a data page of a column without repetition holds: arrow-rs ends a page
/// once it reaches the row-count limit, checked after each mini-batch, and a mini-batch is at
/// most the larger of `write_batch_size` and that limit (`findings.md`).
const ROWS_PER_PAGE: u64 = 2 * DEFAULT_DATA_PAGE_ROW_COUNT_LIMIT as u64;

/// The longest mini-batch arrow-rs writes without measuring its values, in values.
const MINI_BATCH: u64 = if DEFAULT_WRITE_BATCH_SIZE > DEFAULT_DATA_PAGE_ROW_COUNT_LIMIT {
    DEFAULT_WRITE_BATCH_SIZE as u64
} else {
    DEFAULT_DATA_PAGE_ROW_COUNT_LIMIT as u64
};

impl ColumnPages {
    /// An upper bound on the largest page, as zstd sees it (`docs/spec.md`, "Memory and
    /// threads"; `findings.md`, "How large a page arrow-rs compresses"): the smaller of
    /// - what arrow-rs's limits allow: it checks a page against its limit after each
    ///   mini-batch, so a page is under the larger limit `M` plus one mini-batch, plus a
    ///   `DELTA_BYTE_ARRAY` page's first value, which it exempts from the limit. A mini-batch
    ///   of a fixed-width type whose longest unsplit mini-batch fits both limits is that long;
    ///   otherwise arrow-rs splits it to fit the limit by the values' sizes, into windows of at
    ///   most twice the values that fit, so at most `2 × (M + v)` with `v` the largest value;
    /// - what the row group holds: a page holds no more than the column's values in its row
    ///   group, encoded. No encoding the writer may use takes more than 9/8 of the plain size
    ///   and a few bytes, but for `DELTA_BYTE_ARRAY`, which may add 9 bytes a value of prefix
    ///   and suffix lengths;
    ///
    /// plus, in data pages v1, the page's levels, which are compressed with its values. Levels
    /// take at most `1 + bit width` bytes per 8 values (arrow-rs's
    /// `RleEncoder::max_buffer_size`), and a page of a column without repetition holds at most
    /// 39,999 values.
    pub fn largest(&self) -> u64 {
        let limit = PAGE_LIMIT.max(DICTIONARY_LIMIT);
        let width = crate::footers::plain_width(self.physical, self.type_length);
        let fixed = !matches!(self.physical, PhysicalType::BYTE_ARRAY);
        let value = if fixed { width } else { self.page_bound };
        let mini_batch =
            if fixed && MINI_BATCH.saturating_mul(width) <= PAGE_LIMIT.min(DICTIONARY_LIMIT) {
                MINI_BATCH * width
            } else {
                limit.saturating_add(value).saturating_mul(2)
            };
        let by_limits = limit.saturating_add(mini_batch).saturating_add(value);
        let page_values = if self.rep_bits == 0 {
            self.values.min(ROWS_PER_PAGE)
        } else {
            self.values
        };
        let levels = |values: u64| -> u64 {
            if !self.v1 {
                return 0;
            }
            [self.def_bits, self.rep_bits]
                .into_iter()
                .filter(|&bits| bits > 0)
                .map(|bits| 4 + values.div_ceil(8).saturating_mul(1 + u64::from(bits)))
                .fold(0, u64::saturating_add)
        };
        let by_limits = by_limits.saturating_add(levels(page_values));
        let by_values = self.plain_bytes.map(|plain| {
            let delta = if self.delta_byte_array {
                self.values.saturating_mul(9)
            } else {
                0
            };
            (plain / 8 * 9 + 9)
                .saturating_add(delta)
                .saturating_add(1 << 10)
                .saturating_add(levels(page_values))
        });
        by_values.map_or(by_limits, |b| b.min(by_limits))
    }
}

/// The memory one column writer's codec holds, in bytes, when the largest page it compresses is
/// `largest_page` bytes, for the decode run budget (`docs/spec.md`, "Memory and threads").
///
/// The zstd codec keeps one bulk context for the writer's life (`findings.md`, "zstd's
/// memory"). zstd sizes a context for the source it compresses, grows it when a source needs
/// more, and keeps it, so the term is the largest [`zstd_context_bytes`] for any source of at
/// most `largest_page` bytes. That isn't always the largest source's: zstd's parameters for
/// sources up to 16, 128 and 256 KiB are their own, and can need more than the next larger
/// source's. For brotli it is a round figure above its ring buffer and hashers at its default
/// 4 MiB window, unmeasured; for the others, a round figure above what their compressors
/// allocate.
pub fn codec_memory(codec: Compression, largest_page: u64) -> u64 {
    const MIB: u64 = 1 << 20;
    match codec {
        Compression::ZSTD(level) => {
            let level = level.compression_level();
            [16 << 10, 128 << 10, 256 << 10]
                .into_iter()
                .filter(|&tier| tier < largest_page)
                .chain([largest_page])
                .map(|src| zstd_context_bytes(level, src))
                .max()
                .unwrap_or(0)
        }
        Compression::BROTLI(_) => 64 * MIB,
        _ => MIB,
    }
}

/// The bytes zstd's `ZSTD_sizeof_CCtx` gives for a context that has compressed one source of
/// `src` bytes in one call at `level`, as arrow-rs's codec does a page (`ZSTD_compress2`, with
/// no dictionary and one thread).
///
/// This repeats zstd's own computation (`zstd-sys-2.2.0+zstd.1.6.0`, `lib/compress/`):
/// `ZSTD_getCParams_internal` picks the level's parameters for the source's size class
/// (`clevels.h`), `ZSTD_adjustCParams_internal` shrinks the window to the source and the hash
/// and chain tables to the window, and `ZSTD_estimateCCtxSize_usingCCtxParams_internal` sizes
/// the workspace: the tables, the optimal parser's state (`btopt` and up), the row match
/// finder's tags (`greedy` to `lazy2` with a window over 16 KiB), long-distance matching's
/// table (where zstd turns it on by itself: `btopt` and up with a 128 MiB window), and the
/// sequence store for one block. What every context holds whatever its parameters is measured
/// once instead, from the smallest context zstd makes (`zstd::fixed`). zstd-safe doesn't
/// expose `ZSTD_estimateCCtxSize_usingCParams` and the crate forbids `unsafe`; measuring each
/// context would allocate and clear its tables, up to hundreds of MiB at level 22, outside the
/// budget. The unit tests compare this with contexts zstd sizes itself, at every level, so a
/// zstd that computes otherwise fails them.
pub fn zstd_context_bytes(level: i32, src: u64) -> u64 {
    zstd::context_bytes(level, src)
}

mod zstd {
    //! A port of the parts of zstd's `lib/compress/zstd_compress.c` that size a compression
    //! context, for a single-threaded `ZSTD_compress2` with default advanced parameters.

    use std::sync::OnceLock;

    /// `ZSTD_strategy`.
    const FAST: u8 = 1;
    const BTLAZY2: u8 = 6;
    const BTOPT: u8 = 7;
    const BTULTRA: u8 = 8;

    /// `ZSTD_defaultCParameters` (`clevels.h`): per size class (over 256 KiB, up to 256 KiB, up
    /// to 128 KiB, up to 16 KiB) and level (0 is the base for negative levels), windowLog,
    /// chainLog, hashLog, minMatch and strategy. searchLog and targetLength don't size the
    /// context (searchLog caps a row hash log only above 28 bits).
    type Params = (u32, u32, u32, u32, u8);
    const PARAMS: [[Params; 23]; 4] = [
        [
            (19, 12, 13, 6, 1),
            (19, 13, 14, 7, 1),
            (20, 15, 16, 6, 1),
            (21, 16, 17, 5, 2),
            (21, 18, 18, 5, 2),
            (21, 18, 19, 5, 3),
            (21, 18, 19, 5, 4),
            (21, 19, 20, 5, 4),
            (21, 19, 20, 5, 5),
            (22, 20, 21, 5, 5),
            (22, 21, 22, 5, 5),
            (22, 21, 22, 5, 5),
            (22, 22, 23, 5, 5),
            (22, 22, 22, 5, 6),
            (22, 22, 23, 5, 6),
            (22, 23, 23, 5, 6),
            (22, 22, 22, 5, 7),
            (23, 23, 22, 4, 7),
            (23, 23, 22, 3, 8),
            (23, 24, 22, 3, 9),
            (25, 25, 23, 3, 9),
            (26, 26, 24, 3, 9),
            (27, 27, 25, 3, 9),
        ],
        [
            (18, 12, 13, 5, 1),
            (18, 13, 14, 6, 1),
            (18, 14, 14, 5, 2),
            (18, 16, 16, 4, 2),
            (18, 16, 17, 5, 3),
            (18, 17, 18, 5, 3),
            (18, 18, 19, 5, 4),
            (18, 18, 19, 4, 4),
            (18, 18, 19, 4, 5),
            (18, 18, 19, 4, 5),
            (18, 18, 19, 4, 5),
            (18, 18, 19, 4, 6),
            (18, 19, 19, 4, 6),
            (18, 18, 19, 4, 7),
            (18, 18, 19, 3, 7),
            (18, 18, 19, 3, 7),
            (18, 19, 19, 3, 8),
            (18, 19, 19, 3, 8),
            (18, 19, 19, 3, 9),
            (18, 19, 19, 3, 9),
            (18, 19, 19, 3, 9),
            (18, 19, 19, 3, 9),
            (18, 19, 19, 3, 9),
        ],
        [
            (17, 12, 12, 5, 1),
            (17, 12, 13, 6, 1),
            (17, 13, 15, 5, 1),
            (17, 15, 16, 5, 2),
            (17, 17, 17, 4, 2),
            (17, 16, 17, 4, 3),
            (17, 16, 17, 4, 4),
            (17, 16, 17, 4, 5),
            (17, 16, 17, 4, 5),
            (17, 16, 17, 4, 5),
            (17, 16, 17, 4, 5),
            (17, 17, 17, 4, 6),
            (17, 18, 17, 4, 6),
            (17, 18, 17, 4, 7),
            (17, 18, 17, 3, 7),
            (17, 18, 17, 3, 7),
            (17, 18, 17, 3, 8),
            (17, 18, 17, 3, 8),
            (17, 18, 17, 3, 8),
            (17, 18, 17, 3, 9),
            (17, 18, 17, 3, 9),
            (17, 18, 17, 3, 9),
            (17, 18, 17, 3, 9),
        ],
        [
            (14, 12, 13, 5, 1),
            (14, 14, 15, 5, 1),
            (14, 14, 15, 4, 1),
            (14, 14, 15, 4, 2),
            (14, 14, 14, 4, 3),
            (14, 14, 14, 4, 4),
            (14, 14, 14, 4, 5),
            (14, 14, 14, 4, 5),
            (14, 14, 14, 4, 5),
            (14, 15, 14, 4, 6),
            (14, 15, 14, 4, 6),
            (14, 15, 14, 4, 7),
            (14, 15, 14, 3, 7),
            (14, 15, 14, 3, 8),
            (14, 15, 15, 3, 8),
            (14, 15, 15, 3, 8),
            (14, 15, 15, 3, 9),
            (14, 15, 15, 3, 9),
            (14, 15, 15, 3, 9),
            (14, 15, 15, 3, 9),
            (14, 15, 15, 3, 9),
            (14, 15, 15, 3, 9),
            (14, 15, 15, 3, 9),
        ],
    ];

    /// `ZSTD_BLOCKSIZE_MAX`.
    const BLOCK_MAX: u64 = 128 << 10;

    /// What every context holds whatever its parameters: `TMP_WORKSPACE_SIZE`, the two
    /// `ZSTD_compressedBlockState_t`, the workspace's alignment slack, and the `ZSTD_CCtx`
    /// itself, which `ZSTD_sizeof_CCtx` counts. Their sizes depend on the target and on zstd's
    /// build (x86-64's context caches a BMI2 flag, and arm64's is 8 bytes larger than
    /// x86-64's), so they are measured, once: a context at `CALIBRATION_LEVEL` that has
    /// compressed an empty source, less what [`variable_bytes`] gives for it. That context is
    /// about 26 KB.
    pub(super) fn fixed() -> u64 {
        static FIXED: OnceLock<u64> = OnceLock::new();
        *FIXED.get_or_init(|| {
            let mut ctx = zstd_safe::CCtx::create();
            ctx.set_parameter(zstd_safe::CParameter::CompressionLevel(CALIBRATION_LEVEL))
                .expect("zstd takes level 1");
            let mut dst = Vec::with_capacity(zstd_safe::compress_bound(0));
            ctx.compress2(&mut dst, &[])
                .expect("zstd compresses an empty source");
            (ctx.sizeof() as u64).saturating_sub(variable_bytes(CALIBRATION_LEVEL, 0))
        })
    }

    /// The level [`fixed`] measures at: the fast strategy, whose tables are the smallest.
    const CALIBRATION_LEVEL: i32 = 1;

    /// The optimal parser's state, `btopt` and up: its frequency tables for match lengths
    /// (53), literal lengths (36), offsets (32) and literals (256) as `u32`, and
    /// `ZSTD_OPT_SIZE` (4,099) matches of 8 bytes and `ZSTD_optimal_t`s of 28, each rounded up
    /// to 64 bytes.
    const OPT: u64 = 256 + 192 + 128 + 1024 + 32_832 + 114_816;

    fn align64(n: u64) -> u64 {
        n.next_multiple_of(64)
    }

    /// `ZSTD_highbit32(n - 1) + 1` for `n >= 2`: the bits to count to `n - 1`.
    fn bits(n: u64) -> u32 {
        64 - (n - 1).leading_zeros()
    }

    pub(super) fn context_bytes(level: i32, src: u64) -> u64 {
        fixed() + variable_bytes(level, src)
    }

    /// What a context holds for `level` and a source of `src` bytes beyond [`fixed`]: the
    /// tables, the optimal parser's state, the row match finder's tags, the sequence store and
    /// long-distance matching's table.
    fn variable_bytes(level: i32, src: u64) -> u64 {
        // ZSTD_getCParams_internal.
        let class = usize::from(src <= 256 << 10)
            + usize::from(src <= 128 << 10)
            + usize::from(src <= 16 << 10);
        let row = match level {
            0 => 3,
            l if l < 0 => 0,
            l => l.min(22) as usize,
        };
        let (mut window, mut chain, mut hash, min_match, strategy) = PARAMS[class][row];
        // ZSTD_adjustCParams_internal, with no dictionary: the window shrinks to the source
        // (up to 1 GiB), and the hash and chain tables to the window.
        if src <= 1 << 30 {
            let src_log = if src < 64 { 6 } else { bits(src) };
            window = window.min(src_log);
        }
        hash = hash.min(window + 1);
        let cycle = chain - u32::from(strategy >= BTLAZY2);
        if cycle > window {
            chain -= cycle - window;
        }
        window = window.max(10);
        // ZSTD_CCtx_init_compressStream2: the row match finder and long-distance matching, as
        // zstd resolves them when left to it.
        let row_matcher = (3..=5).contains(&strategy) && window > 14;
        let ldm = strategy >= BTOPT && window >= 27;
        // ZSTD_estimateCCtxSize_usingCCtxParams_internal.
        let window_size = (1u64 << window).min(src).max(1);
        let block = BLOCK_MAX.min(window_size);
        let sequences = block / if min_match == 3 { 3 } else { 4 };
        let tokens = 32 + block + align64(sequences * 8) + 3 * sequences;
        let chain_table = if strategy == FAST || row_matcher {
            0
        } else {
            1u64 << chain
        };
        let hash3 = if min_match == 3 {
            1u64 << window.min(17)
        } else {
            0
        };
        let tables = 4 * (chain_table + (1u64 << hash) + hash3);
        let opt = if strategy >= BTOPT { OPT } else { 0 };
        let tags = if row_matcher {
            align64(1u64 << hash)
        } else {
            0
        };
        let ldm_bytes = if ldm {
            // ZSTD_ldm_adjustParameters, and ZSTD_ldm_getTableSize and _getMaxNbSeq.
            let rate = 7 - u32::from(strategy) / 3;
            let ldm_hash = (window - rate).clamp(6, 30);
            let bucket = u32::from(strategy).clamp(4, 8).min(ldm_hash);
            let min_length = if strategy >= BTULTRA { 32 } else { 64 };
            (1u64 << (ldm_hash - bucket))
                + 8 * (1u64 << ldm_hash)
                + align64(block / min_length * 12)
        } else {
            0
        };
        tables + opt + tags + tokens + ldm_bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use parquet::basic::ZstdLevel;

    #[test]
    fn codecs_without_a_level_are_kept_and_others_need_one() {
        assert_eq!(
            output_codec(CompressionCodec::SNAPPY, None),
            Ok(Compression::SNAPPY)
        );
        assert_eq!(
            output_codec(CompressionCodec::ZSTD, None),
            Err(CompressionCodec::ZSTD)
        );
        let zstd: Codec = "zstd(15)".parse().unwrap();
        assert_eq!(
            output_codec(CompressionCodec::GZIP, Some(zstd)),
            Ok(Compression::ZSTD(ZstdLevel::try_new(15).unwrap()))
        );
    }

    /// The bytes zstd gives a fresh context once it has compressed `n` bytes at `level` in
    /// one call, as arrow-rs's codec does a page.
    fn measured(level: i32, n: usize) -> u64 {
        let src: Vec<u8> = (0..n as u32)
            .map(|i| i.wrapping_mul(2_654_435_761).to_le_bytes()[3])
            .collect();
        let mut ctx = zstd_safe::CCtx::create();
        ctx.set_parameter(zstd_safe::CParameter::CompressionLevel(level))
            .unwrap();
        let mut dst = Vec::with_capacity(zstd_safe::compress_bound(n));
        ctx.compress2(&mut dst, &src).unwrap();
        ctx.sizeof() as u64
    }

    #[test]
    fn zstd_context_sizes_are_zstds_own() {
        // Each size class's edges, and sources that shrink the window, at every level.
        let sizes = [
            0,
            63,
            1000,
            16 << 10,
            (16 << 10) + 1,
            100_000,
            128 << 10,
            (128 << 10) + 1,
            256 << 10,
            (256 << 10) + 1,
            1 << 20,
            (1 << 20) + 1,
        ];
        for level in [
            -5, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22,
        ] {
            for n in sizes {
                assert_eq!(
                    zstd_context_bytes(level, n as u64),
                    measured(level, n),
                    "level {level}, {n} bytes"
                );
            }
        }
        // A source over level 15's 4 MiB window gets its full parameters.
        let n = (4 << 20) + 1;
        assert_eq!(zstd_context_bytes(15, n as u64), measured(15, n));
    }

    #[test]
    fn zstd_memory_follows_the_largest_page() {
        let zstd = |l| Compression::ZSTD(ZstdLevel::try_new(l).unwrap());
        // Level 15: a page of at most 1 MiB gets a 1 MiB window and 2^21-entry hash and chain
        // tables; one just over 1 MiB, twice that; over 2 MiB, the level's full 4 MiB window
        // and 2^23-entry tables.
        let mib = |m: f64| (m * f64::from(1 << 20)) as u64;
        let at = |page| codec_memory(zstd(15), page);
        assert!(
            (mib(16.4)..mib(16.6)).contains(&at(1 << 20)),
            "{}",
            at(1 << 20)
        );
        assert!((mib(32.4)..mib(32.7)).contains(&at((1 << 20) + 1)));
        assert!((mib(64.4)..mib(64.6)).contains(&at((2 << 20) + 1)));
        assert_eq!(at(u64::MAX), at(4 << 20));
        assert!(at(1 << 10) < at(1 << 20));
        // The largest context any smaller page needs counts: level 4's parameters for pages up
        // to 128 KiB take more than its parameters for 256 KiB.
        let ctx4 = |n| zstd_context_bytes(4, n);
        assert!(ctx4(128 << 10) > ctx4(256 << 10));
        assert_eq!(codec_memory(zstd(4), 256 << 10), ctx4(128 << 10));
        assert!(codec_memory(zstd(1), u64::MAX) < codec_memory(zstd(22), u64::MAX));
        assert_eq!(codec_memory(Compression::SNAPPY, u64::MAX), 1 << 20);
        assert_eq!(codec_memory(Compression::UNCOMPRESSED, 0), 1 << 20);
    }

    fn pages(physical: PhysicalType) -> ColumnPages {
        ColumnPages {
            physical,
            type_length: -1,
            def_bits: 0,
            rep_bits: 0,
            v1: true,
            page_bound: 64 << 20,
            values: 10_000_000,
            plain_bytes: None,
            delta_byte_array: false,
        }
    }

    #[test]
    fn a_page_is_its_limit_and_a_mini_batch_past_it() {
        const MIB: u64 = 1 << 20;
        // INT64: mini-batches of 20,000 values are never split, so a page is under 1 MiB plus
        // 160,000 bytes (and the 8 bytes of a first value that DELTA_BYTE_ARRAY would exempt).
        let int64 = pages(PhysicalType::INT64);
        assert_eq!(int64.largest(), MIB + 160_000 + 8);
        // In data pages v1 the levels are compressed with the values: a nullable column's page
        // holds at most 40,000 values, 2 bits each with run headers.
        let nullable = ColumnPages {
            def_bits: 1,
            ..int64
        };
        assert_eq!(nullable.largest(), int64.largest() + 4 + 5_000 * 2);
        assert_eq!(
            ColumnPages {
                v1: false,
                ..nullable
            }
            .largest(),
            int64.largest()
        );
        // A byte array: the limit, a mini-batch of at most twice the limit and the largest value,
        // and a first value past the limit.
        let bytes = pages(PhysicalType::BYTE_ARRAY);
        assert_eq!(bytes.largest(), MIB + 2 * (MIB + (64 << 20)) + (64 << 20));
        // A wide fixed-length byte array is split like one.
        let wide = ColumnPages {
            type_length: 100,
            ..pages(PhysicalType::FIXED_LEN_BYTE_ARRAY)
        };
        assert_eq!(wide.largest(), MIB + 2 * (MIB + 100) + 100);
        // No page holds more than its row group's values: 9/8 of their plain size and a few
        // bytes, and 9 bytes a value more for DELTA_BYTE_ARRAY.
        let small = ColumnPages {
            values: 1000,
            plain_bytes: Some(80_000),
            ..bytes
        };
        assert_eq!(small.largest(), 90_009 + 1024);
        let delta = ColumnPages {
            delta_byte_array: true,
            ..small
        };
        assert_eq!(delta.largest(), small.largest() + 9_000);
        // A row group's values bound a page only where they are less than the limits do.
        assert_eq!(
            ColumnPages {
                plain_bytes: Some(1 << 40),
                ..int64
            }
            .largest(),
            int64.largest()
        );
    }
}
