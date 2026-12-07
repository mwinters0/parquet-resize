//! Writer settings that mirror the inputs (`docs/spec.md`, "Settings mirror the inputs"): what
//! each source chunk's metadata shows of how it was written, and the `WriterProperties` that
//! write a re-encoded row group the same way, with the output codec.

use std::sync::Arc;

use parquet::basic::{Compression, CompressionCodec, Encoding, PageType, Type as PhysicalType};
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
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

/// An estimate of the memory one column writer's codec holds while compressing a page, in
/// bytes, for the thread and batch budget (`docs/spec.md`, "Memory and threads"). For zstd it
/// is the window plus the hash and chain tables, `2^W + 4·2^H + 4·2^C`, with zstd's parameters
/// for inputs over 256 KiB at the level (`lib/compress/clevels.h`); the context grows to that
/// for a large page and is kept for the writer's life. For the others it is a round figure
/// above what their compressors allocate.
pub fn codec_memory(codec: Compression) -> u64 {
    // (windowLog, chainLog, hashLog) for levels 1..=22, srcSize > 256 KB.
    const ZSTD: [(u32, u32, u32); 22] = [
        (19, 13, 14),
        (20, 15, 16),
        (21, 16, 17),
        (21, 18, 18),
        (21, 18, 19),
        (21, 18, 19),
        (21, 19, 20),
        (21, 19, 20),
        (22, 20, 21),
        (22, 21, 22),
        (22, 21, 22),
        (22, 22, 23),
        (22, 22, 22),
        (22, 22, 23),
        (22, 23, 23),
        (22, 22, 22),
        (23, 23, 22),
        (23, 23, 22),
        (23, 24, 22),
        (25, 25, 23),
        (26, 26, 24),
        (27, 27, 25),
    ];
    const MIB: u64 = 1 << 20;
    match codec {
        Compression::ZSTD(level) => {
            let l = level.compression_level().clamp(1, 22) as usize;
            let (w, c, h) = ZSTD[l - 1];
            (1u64 << w) + 4 * (1u64 << h) + 4 * (1u64 << c)
        }
        // Brotli's ring buffer and hashers at its default 4 MiB window.
        Compression::BROTLI(_) => 64 * MIB,
        Compression::GZIP(_) => MIB,
        _ => MIB,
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

    #[test]
    fn zstd_memory_grows_with_the_level() {
        let at = |l| codec_memory(Compression::ZSTD(ZstdLevel::try_new(l).unwrap()));
        assert_eq!(at(15), (4 << 20) + (32 << 20) + (32 << 20));
        assert!(at(1) < at(15) && at(15) < at(22));
    }
}
