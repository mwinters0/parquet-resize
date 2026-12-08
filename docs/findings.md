# Findings

Facts measured while designing, each with how to re-check it.

## Footer sizes are small

`messages` 2026-10 as currently coalesced by the pipeline: 27 files, 4.1 GiB, 879 row groups.
The serialized footers total 1.7 MB (largest 95 KB). Footer length is the 4-byte little-endian
integer before the trailing `PAR1`. Page indexes are stored outside the footer and are not
counted here. Re-check: sum those lengths over a month's files, and count row groups with
`duckdb -c "select count(*) from (select distinct file_name, row_group_id from parquet_metadata('*.parquet'))"`.

## The v1 contract already defines "optimized"

The pipeline's output contract (`docs/v1-format.md` in the pipeline, "Order, sizes, encoding")
sets the monthly files as follows: ~150 MiB each, accepted range 120–225 MiB; zstd level 15;
row groups of ~128 MiB *uncompressed*, about 256 MiB at most, with a single larger value in a
row group of its own; one time range per file, so the files in name order are one sorted run;
Parquet writer 2.0; sorted by `(timestamp, id)` / `(msg_timestamp, msg_id, <fk>)`. Daily files
are zstd level 3. The consumer is Trino (`hive` external tables). Trino's
`parquet.max-page-read-size` is raised to 1 GB because one 278 MB value made a 558 MB page.

## A file does not record its zstd level

Parquet records the codec per column chunk (`ZSTD`), but not the level. A reader therefore
cannot tell a zstd(3) chunk from a zstd(15) chunk. Whether a row group is "already at the final
compression" has to come from the caller, or from comparing sizes after re-encoding.

## How DataFusion decides a declared order holds across files

Source: DataFusion 55.1.0, `datafusion/datasource/src/statistics.rs` (`MinMaxStatistics`) and
`file_scan_config/sort_pushdown.rs` (`is_ordering_valid_for_file_groups`).

- For each **file**, its min key is the tuple of its per-column minimums over the sort columns,
  and its max key is the tuple of per-column maximums (swapped for DESC columns). Keys are
  compared lexicographically through a `RowConverter` with each column's `SortOptions`
  (`statistics.rs:140-161, 190-216, 247-248`).
- `is_sorted` requires `max(file i) <= min(file i+1)` for consecutive files in the given order.
  The comparison is **not strict**: equal keys at a boundary pass (`statistics.rs:276-283`).
- The check is conservative. Because the key tuples are built from per-column statistics over
  the **whole file**, a tie on the first column brings the second column's file-wide min and max
  into play. Example: file 1 has ts [1,5] and id [1,100]; file 2 has ts [5,9] and id [1,50].
  Then (5,100) > (5,1), so the order is rejected even if the rows are in order.
- If any file has no statistics, or a sort column has no min or max, the order is rejected, and
  DataFusion falls back to a full sort (`statistics.rs:75-98`, `sort_pushdown.rs:474-477`). A
  group of one file always passes.
- **Nulls are ignored**: `null_count` is not consulted on this path, so a file with nulls in a
  sort column can keep a declared order it does not satisfy under NULLS LAST. A separate check,
  `any_file_has_nulls_in_sort_columns`, is used only by the sort-pushdown upgrade paths.
- **`sorting_columns` in the Parquet metadata is not read.** The order checked is the table's
  declared one (`WITH ORDER`).

**What this means for cuts:**
- A strict increase of the **first** sort column across a boundary is sufficient on its own,
  because the lexicographic comparison is decided there. This is local to the two row groups
  either side of the boundary, since in sorted data the first column's file maximum is the last
  row group's maximum.
- A tie on the first column can still be eligible, but only if the file-wide tuples of the
  remaining columns compare `<=`. That depends on the whole of both files, not only on the
  boundary.
- When the tool re-encodes, it chooses the row-group boundaries itself. It can then place them
  where the first column strictly increases.

## arrow-rs `parquet` 59.2.0: memory and APIs

Source: the crates.io copy of `parquet-59.2.0` in the local cargo registry.

- **Writer memory.** By default, `ArrowWriter` keeps a row group's finished, compressed pages in
  memory until the row group is flushed (`src/column/page_store.rs:154-161`,
  `InMemoryPageStore`; `src/arrow/arrow_writer/mod.rs:456-460`). Peak memory per row group is
  about its compressed size plus the page being encoded. `ArrowWriterOptions::
  with_page_store_factory` (`mod.rs:669`; example at `mod.rs:609-667`) takes a store that spills
  pages to a file. At flush, pages are read back one at a time. Dictionary pages are moved to
  the front at flush (`mod.rs:908-913`). `PageStore` is new relative to older arrow-rs releases,
  so older docs don't describe it.
- **Parallel encoding is public API**: `ArrowRowGroupWriterFactory::create_column_writers`
  (`mod.rs:1321`, `with_page_store_factory` at `:1307`), `compute_leaves` (`:935`),
  `ArrowColumnWriter::write`/`close`/`memory_size` (`:1108`, `:1162`, `:1182`), and
  `ArrowColumnChunk::append_to_row_group` (`:977-980`). Worked example: the doc comment on
  `ArrowColumnWriter` (`mod.rs:1001-1087`). `ArrowWriter::into_serialized_writer` (`:544`).
- **Reading goes page by page** (sync `ParquetRecordBatchReader` → `SerializedPageReader`). Each
  page is read into a fresh `Vec` and decompressed into a second full-size `Vec`
  (`file/serialized_reader.rs:446-453, 958, 992`). Then the value is copied into the Arrow
  array. One page holding one 450 MB value therefore peaks at roughly **2–3 × 450 MB**, and no
  reader option splits a page. Bounding options: `with_batch_size`, `with_row_groups`,
  `with_projection`, `with_row_selection` (page skipping needs the offset index).
- **A row group can mix byte-copied and freshly encoded chunks.** `append_column` and
  `next_column` share one column cursor (`file/writer.rs:585-588, 665, 686-690, 847-848`).
  Chunks must be appended in schema order, each must match its column descriptor, and their row
  counts must agree. An appended chunk keeps its own codec, encodings and statistics.
- **Per-column writer settings** are available through `WriterProperties` keyed by
  `ColumnPath`: encoding, compression, dictionary, page-size limits, statistics level, and bloom
  filters (`file/properties.rs:1190-1318`).

## arrow-rs `parquet` 60.2.0: footers and statistics

Source: the crates.io copy of `parquet-60.2.0` in the local cargo registry.

- **Encryption fields are skipped without the `encryption` feature.** The footer parser reads
  `FileMetaData.encryption_algorithm` (field 8) and `footer_signing_key_metadata` (field 9), and
  `ColumnChunk.crypto_metadata` (8) and `encrypted_column_metadata` (9), only under
  `#[cfg(feature = "encryption")]`; otherwise they fall into `prot.skip`
  (`src/file/metadata/thrift/mod.rs`, `file_metadata_and_row_groups_from_bytes` and
  `read_column_chunk`). A plaintext-footer encrypted file therefore parses as if it weren't encrypted, and
  `ColumnChunkMetaData::crypto_metadata` doesn't exist. The tool scans the footer bytes for
  those fields itself (`src/footers/encryption.rs`). The Thrift protocol module is `pub(crate)`.
- **No sort-order filtering of statistics.** The reader returns min/max whatever the column
  order (`src/file/statistics.rs`, `from_thrift_page_stats`); judging them is the caller's job.
  `ColumnOrder::UNDEFINED.sort_order()` is `SIGNED` (`src/basic.rs`). `min_is_exact` and
  `max_is_exact` are `false` when the writer didn't set the flags.
- **`Compression: FromStr` panics on `zstd(`**: `split_compression_string` slices
  `level_str[..len - 1]` without checking the closing parenthesis (`src/basic.rs`), and accepts
  `zstd(15` as level 1. The tool parses codecs itself.
- **`ArrowWriter::write` skips empty batches and cuts row groups by its own limits.** Test
  fixtures write row group by row group through `ArrowWriter::into_serialized_writer` and
  `ArrowRowGroupWriterFactory::create_column_writers`, which also writes empty row groups
  (`src/arrow/arrow_writer/mod.rs`).
- **The page index** is reached through `ParquetMetaData::page_index()`, a
  `PageIndexProvider` with `offset_index(rg, col)` and `column_index(rg, col)`
  (`src/file/metadata/page_index.rs`).

Re-check: grep those files for `feature = "encryption"`, `split_compression_string` and
`fn page_index`.

## arrow-rs `parquet` 60.2.0: byte copy, and what the writer stamps

Source: the crates.io copy of `parquet-60.2.0` in the local cargo registry. Line numbers are in
`src/file/writer.rs` unless named.

- **`append_column` streams.** It positions a reader with `reader.get_read(offset)` (`:729`)
  and hands it to `append_column_from_read`, which wraps it in `take(compressed_size)` and
  runs `std::io::copy` into the file writer (`:749-750`). For a reader and writer it doesn't
  specialise, `io::copy` moves bytes through an 8 KiB stack buffer (`DEFAULT_BUF_SIZE`;
  `library/std/src/io/copy.rs:101, 195, 270-274` in the Rust 1.98 source, the `rust-src`
  installed here). Its Linux `kernel_copy` path (`:67`) applies only to std's file-like types,
  and its `BufReader`/`BufWriter` paths only to those types themselves; the tool's reader is
  its own type and the writer is arrow-rs's `TrackedWrite`, so neither applies, and the
  hashing reader sees every byte. The chunk is never held whole. `File`'s own `ChunkReader` returns a
  `BufReader<File>` with the default 8 KiB capacity (`src/file/reader.rs:77-84`); the tool
  passes its own reader instead, whose `get_read` returns a hashing reader over a 1 MiB
  `BufReader`, so it buffers 1 MiB at most. Its `get_bytes` (used only for bloom filters)
  reads the requested range whole.
- **`total_byte_size` is recomputed.** The row-group writer sums `r.metadata.uncompressed_size()`
  of every chunk appended (`:636`) and stamps that on close (`:891`), whatever the source row
  group's value. For row groups written by arrow-rs the two are equal (the round-trip test in
  `tests/write.rs` checks it).
- **`sorting_columns` comes from the properties** on every row group closed (`:893`).
- **Column orders come from the schema.** `ThriftMetadataWriter::finish` writes, for every
  leaf, `ColumnOrder::column_order_for_type` of its types, unconditionally
  (`src/file/metadata/writer.rs:149-166`). There is no way to write a file's column orders as
  given, or to omit them.
- **Key-value metadata** is the properties' entries followed by those appended with
  `append_key_value_metadata` (`:353-357`); `created_by` is the properties' (`:369`). Only
  `ArrowWriter` adds `ARROW:schema`, so a plain `SerializedFileWriter` writes exactly the
  entries given.
- **Bloom filters** passed in a `ColumnCloseResult` are written after their row group by
  default (`BloomFilterPosition::AfterRowGroup`, `:283`), from the parsed `Sbbf`
  (`src/bloom_filter/mod.rs`, `read_from_column_chunk` `:459`, `write` `:402`).
- **Statistics, the column index and the offset index survive the copy exactly**: re-read,
  they compare equal to the source's (`Statistics`, `ColumnIndexMetaData`), with the offset
  index's page offsets shifted (`tests/write.rs`,
  `outputs_read_back_as_the_inputs_with_their_metadata`).
- **`ColumnPath`'s `Display` quotes the path** (`"body"`); `.string()` gives it bare.

Re-check: read the lines named, and run `cargo nextest run --test write`.

## arrow-rs `parquet` 60.2.0: page sizes, and what re-encoding relies on

Source: the crates.io copy of `parquet-60.2.0` in the local cargo registry. Paths are under its
`src/`.

**What bounds a page's uncompressed size without reading it.**
- The offset index records, per data page, `offset`, `compressed_page_size` (with its header)
  and `first_row_index`, and nothing uncompressed (`file/page_index/offset_index.rs:22-30`).
  Its optional `unencoded_byte_array_data_bytes` per page (`:47`, getter `:59`) counts a byte
  array page's raw value bytes, not its encoded size, and exists only for `BYTE_ARRAY` columns
  written with size statistics.
- The chunk's `total_uncompressed_size` sums every page, headers and the dictionary page
  included: an upper bound on each page, and exact (give or take those) for a chunk of one data
  page. Its size statistics (`unencoded_byte_array_data_bytes`, level histograms) are chunk
  totals.
- `first_row_index` deltas give rows per page, which times a type's width bounds a page only for
  flat, fixed-width columns; and values per page differ from rows for repeated columns.
- Compressed sizes bound uncompressed ones only from below (by a codec's worst-case expansion),
  and the workload's data compresses up to ~1000× (spec, "Things that will bite"), so no upper
  bound comes from them.
- Only the page header has `uncompressed_page_size`, and arrow-rs's `PageHeader` and Thrift
  reader are `pub(crate)` (`file/metadata/thrift/mod.rs:1169`). The tool reads the three fields
  it needs itself (`src/pages.rs`, over `src/thrift.rs`).

Re-check: read those lines; `cargo nextest run --test reencode page_headers` builds an 8 MiB
chunk of ~1 MiB pages and checks its bound from headers is a page's, not the chunk's.

**Page encoding statistics are read as a mask by default, and the mask isn't written.** The
footer decoder keeps `encoding_stats` as a bitmask of the data pages' encodings unless told
otherwise (`ParquetMetaDataOptions`, `encoding_stats_as_mask: true`, `file/metadata/options.rs:90`).
`append_column` carries over only the full list (`metadata.page_encoding_stats()`,
`file/writer.rs:867`), and the footer writer writes only the full list
(`file/metadata/thrift/mod.rs:1355`). A chunk copied from a footer read with the default options
therefore loses its page encoding statistics. The tool reads the footers it copies from and
verifies against with `with_encoding_stats_as_mask(false)`. Re-check: read those lines; the
verification in `tests/write.rs` and `tests/reencode.rs` compares the full lists.

**Where pages end depends on where the writer's input batches end.** `GenericColumnWriter::
write_batch_internal` (`column/writer/mod.rs:564-690`) cuts each `write` call into mini-batches
counted from the call's start, `write_batch_size` values each (1024 by default), or
`data_page_row_count_limit` (20,000) when the call's levels are compact, e.g. a nullable column
with no null in the call (`:622`); it checks the page's size and row count after each
mini-batch (`should_add_data_page`, `:1206`). The same values written in other batches can
therefore make other pages, and `write_batch_size` alone can't prevent it. For byte arrays,
`ByteBudgetChunker` (`column/writer/byte_budget_chunker.rs`) splits a mini-batch that could
overflow the page, so a page of values each larger than the limit holds at most two of them
(see "How large a page arrow-rs compresses" below). Re-check: read those lines.

**Column writers take their properties from a file writer.** `ArrowRowGroupWriterFactory::
try_new` copies the properties of the `SerializedFileWriter` it is given
(`arrow/arrow_writer/mod.rs:1488-1515`, `Arc::clone(file_writer.properties())` at `:1504`), and
the column writers it creates use them. The finished chunks can be appended to another writer
(`ArrowColumnChunk::append_to_row_group`, `:972`). So per-row-group settings come from a factory
built over a writer into `io::sink()` with those settings. Before appending, a chunk's
`ColumnCloseResult` can be changed (`ArrowColumnChunk::close_mut`, `:966`): the tool sets the
source's bloom filter there, and clears a column or offset index the source chunk didn't have.
The file writer writes a bloom filter it is given after the row group, as for a copied chunk.

**The Arrow writer can't write `INT96`.** Its `INT96` branch is `unreachable!`
(`arrow/arrow_writer/mod.rs:1771`); the reader turns `INT96` into a timestamp. Pass 1 refuses
such inputs up front.

**`SerializedFileWriter::into_inner` writes the footer.** It calls `write_metadata` (`file/writer.rs:477-482`),
so after `finish` (`:315-320`, which writes the footer and flushes) it fails with "already
finished". The tool calls `finish` and fsyncs its own handle on the file.

**zstd's memory.** Each column writer has its own codec, and the zstd codec keeps one bulk
compressor, created at the first page and reused (`compression.rs:525-590`), which compresses
each page in one `ZSTD_compress2` call. zstd (`zstd-sys-2.2.0+zstd.1.6.0`, `lib/compress/`)
sizes the context for that call's source: `ZSTD_getCParams_internal` takes the level's
parameters for the source's size class (over 256 KiB, up to 256, 128 or 16 KiB;
`clevels.h`), and `ZSTD_adjustCParams_internal` shrinks `windowLog` to the source's, `hashLog`
to `windowLog + 1`, and for the binary-tree strategies (`btlazy2` and up) `chainLog` to
`windowLog + 1`. `ZSTD_resetCCtx_internal` then sizes the workspace by
`ZSTD_estimateCCtxSize_usingCCtxParams_internal`: the hash and chain tables at 4 bytes an
entry, the optimal parser's state for `btopt` and up, the row match finder's tags for
`greedy` to `lazy2`, long-distance matching's table where zstd turns it on (`btopt` and up
with a 128 MiB window: level 22 with a source over 64 MiB), and one block's sequence store;
the source itself serves as the window, so a one-shot context holds no window buffer. It grows
the workspace when a source needs more and keeps it, shrinking it only after more than 128
calls in a row that each needed under a third of it (`ZSTD_cwksp_check_wasteful`). `ZSTD_sizeof_CCtx` at level 15: 16.5 MiB after a source of at most
1 MiB, 32.5 MiB up to 2 MiB, and 64.5 MiB (2^23-entry hash and chain tables) for anything
larger; at level 22, 257 MiB for a 16 MiB source and 705 MiB past 64 MiB. A size class's
parameters can need more than the next larger class's: level 4 takes 1.49 MiB for a 128 KiB
source and 1.12 MiB for 256 KiB. The tool repeats this computation
(`normalize::settings::zstd_context_bytes`); zstd-safe doesn't expose
`ZSTD_estimateCCtxSize_usingCParams`, and the crate forbids `unsafe`. Re-check: its unit test
`zstd_context_sizes_are_zstds_own` compares it with `CCtx::sizeof` after a `compress2` at every
level, at each size class's edges.

**How large a page arrow-rs compresses.** What a column writer hands its codec, from
`column/writer/`:
- A data page v1 is its repetition levels, definition levels and values, compressed together
  (`mod.rs:1549-1582`); a v2 page compresses its values only, and its levels are stored
  uncompressed (`:1583-1630`). A dictionary page is compressed too (`:1774-1795`).
- The data page limit (1 MiB) and the dictionary page limit (1 MiB) are checked after each
  mini-batch (`should_add_data_page`, `:1206`; `should_dict_fallback`, `:1159`), so a page is
  its limit plus at most one mini-batch. A page of a column without repetition also ends at
  20,000 rows, so it holds at most 39,999 values. A page cut at its limit is over 1 MiB.
- A mini-batch is 1,024 values, or 20,000 where the levels are compact (`:622`).
  `ByteBudgetChunker` leaves it whole when a fixed-width type's whole mini-batch fits the
  limit (`byte_budget_chunker.rs:118`), and otherwise counts how many of the mini-batch's leading
  values fit: for a fixed-width type `limit / width` (`encoder.rs:531-545`), for a byte array
  the values until their plain size passes the limit, the one passing it included
  (`arrow_writer/byte_array.rs:1146-1185`). The budget is the whole data page limit, or what is
  left of the dictionary's (`byte_budget_chunker.rs:147-190`). It then writes windows of that
  many values, at most twice as many on a nullable column (`:254`). A window holds at most two
  values each larger than the limit; one of smaller values holds about the limit plus a value,
  so a page is at most about the limit, twice the limit and two values.
- `DELTA_BYTE_ARRAY` exempts a page's first value from the limit when it alone passes it
  (`set_page_size_exemption`, `:1194`), so such a page may hold that value besides. Data
  pages v2 fall back to `DELTA_BYTE_ARRAY` for byte arrays and fixed-length byte arrays when no
  encoding is set (`fallback_encoding`, `:1982`).
- Levels take at most `1 + bit width` bytes per 8 values (`RleEncoder::max_buffer_size`,
  `encodings/rle.rs:116`), with a 4-byte length in a v1 page.

What arrow-rs doesn't bound: windows after the first in a mini-batch reuse the first's count,
so a mini-batch whose leading values are small and later ones large can make a page larger than
the limit and two values; and an Arrow dictionary array's values are never measured
(`arrow_writer/byte_array.rs:900`), so its mini-batches are never split. The tool's
codec term takes the bound above (spec, "Memory and threads"). Re-check: read those lines.

## arrow-rs `parquet` 60.2.0: bloom filters and statistics truncation

Source: the crates.io copy of `parquet-60.2.0`. Paths are under its `src/`.

- **Sizes are powers of two.** `Sbbf::new_with_num_of_bytes` clamps a request to 32 bytes–128 MiB
  and rounds it up to a power of two (`bloom_filter/mod.rs:336-346`). `new_with_ndv_fpp` asks
  for `−8·ndv / ln(1 − fpp^(1/8))` bits (`:349-370`). The tool repeats that arithmetic
  (`normalize::resize::ndv_fpp_bytes`, checked against arrow-rs in its unit tests).
- **The writer folds the filters it builds.** A column writer with a bloom filter enabled starts
  it at the size for the properties' `ndv` and `fpp` (`column/writer/encoder.rs:463-472`), and
  when the chunk is closed folds it to the smallest size whose estimated false-positive
  probability, from its fill, stays within `fpp` (`encoder.rs:261-264`,
  `arrow/arrow_writer/byte_array.rs:765-768`, `Sbbf::fold_to_target_fpp` at
  `bloom_filter/mod.rs:755`). An `ndv` not set defaults to `max_row_group_row_count`
  (`file/properties.rs:697-707`). So a filter's final size depends on the values, not only on
  `ndv`; arrow-rs-written sources' filters are already folded.
- **Folding is OR-ing adjacent blocks.** The block of a hash is `(hash >> 32) · blocks >> 32`, so
  halving the block count maps block `i` to `i / 2`. `Sbbf::union` folds a larger filter into a
  smaller one on the fly (`bloom_filter/mod.rs:668`), which is how the tool sizes a resized
  chunk's filter down to its sources' share.
- **Dictionary-encoded chunks** get their filter from the dictionary's distinct values
  (`encoder.rs:240-242`), and get one at all only with
  `bloom_filter_for_dictionary_encoded_chunks`, true by default (`file/properties.rs:824-831`).
- **Statistics are truncated to 64 bytes** by default (`DEFAULT_STATISTICS_TRUNCATE_LENGTH`,
  `file/properties.rs:56`): a byte-array minimum to a prefix, a maximum to a prefix with its
  last character incremented. Two sort values that differ only after their first 64 bytes can
  therefore tie in row-group statistics, which is why resizing needs a difference within the
  first 56 bytes to cut between them (spec, "Cutting a resize run").

Re-check: read those lines; `cargo nextest run bitset_sizes_follow_arrow_rs`.

## Resizing lands near the target

`tests/resize.rs`, `a_large_row_group_splits_into_row_groups_near_the_target`: one row group of
4,000 rows of the test table (a timestamp, an id, a `string_view` body, a list, a struct, with
nulls), `total_byte_size` 138,460, resized with a target of a quarter of that (34,615) at
zstd(15). It became 4 row groups of 33,815, 34,144, 34,140 and 33,866 bytes `total_byte_size`:
within 2.5% of the aim, and 2% below the source's total in all (each row group's dictionaries
and pages differ from the source's). Re-check: print the sizes in that test.

## Decode batches and resized outputs

`tests/resize.rs`, `outputs_are_byte_identical_whatever_the_thread_count_and_cut_the_same_whatever_the_batch`:
a 3,000-row resize run decoded in full batches and, under `--memory-limit 400MiB` (a 16 MiB
budget), one row per batch, gave the same row-group cut points, as the rule guarantees, and here
also byte-identical files: at this scale no page reaches arrow-rs's limits, so where its input
batches end didn't move a page boundary. That is not guaranteed in general (see "Where pages end
depends on where the writer's input batches end"); the test asserts the cut points only.

## Key-value entries reach Arrow schemas

The Arrow reader turns every key-value entry but `ARROW:schema` into Arrow schema metadata, so
an output's schema carries `parquet-resize.source_created_by` and an input's doesn't
(`tests/write.rs` compares rows with schema metadata dropped for that reason). DataFusion
55.1.0 merges the schemas of a table's files with `Schema::try_merge`, which fails when two
files give one key different values (arrow-schema 60.2.0, `src/schema.rs:400-417`), but by
default it clears schema metadata first: `skip_metadata` defaults to true
(`datafusion/common/src/config.rs:1218`, used in
`datafusion/datasource-parquet/src/file_format.rs:393-396`). Re-check: grep those files for
`skip_metadata` and `conflicting metadata`.

## Filesystems on the development machine

`/tmp`, where `tempfile` puts test fixtures, is tmpfs; the repo and its `target/` are on btrfs.
A kept file written from `/tmp` into a directory under `target/` therefore can't be hard-linked
(`EXDEV`) or reflinked, and is byte-copied: `tests/write.rs`,
`kept_files_on_another_filesystem_are_copied_and_hashed`, exercises that path here. Re-check
with `stat -f -c %T /tmp target`.

## Writing many row groups is fast

One output of 2,000 one-row row groups (12,000 chunks), written, verified and read back,
including building the fixture: 1.4 s in a debug build and 0.7 s in release, on the 24-core
development machine (`cargo nextest run [--release] --test write thousands`).

## Crate versions

On 2026-12-07 the latest `parquet` on crates.io is **60.2.0**. 59.2.0 was chosen only because
DataFusion 55.1.0 writes with it, and the tool no longer depends on DataFusion. Re-check with
`cargo search parquet --limit 1`.

## A musl build needs a musl C compiler

`zstd-sys` and `libmimalloc-sys` compile C. For `x86_64-unknown-linux-musl`, the `cc` crate
looks for `x86_64-linux-musl-gcc`, which this development machine (Fedora) does not have, so
the musl build fails there while the glibc build works. This is one reason the release links
glibc instead (spec, "Building and shipping"). `parquet`'s `flate2` codec needs no C zlib in
either case: the `flate2-zlib-rs` feature selects a pure-Rust backend.

## Toolchain

On 2026-12-07 the current stable Rust is 1.100.1 (`mise ls-remote rust`), and `mise.toml` pins
that version. mise's `rust` tool accepts `targets`, `components` and `profile` options.

## The release's glibc

Measured on 2026-12-07. `release/Containerfile`'s build image,
`debian:trixie-slim@sha256:8aa5a7bf…44a0` (Debian 13.8, apt snapshot 20261123T000000Z), and its
runtime image, `gcr.io/distroless/cc-debian13@sha256:2ff50a5c…34a0`, both carry **glibc
2.41-12+deb13u5**. The binary built there asks for at most `GLIBC_2.34`, so it also runs on
older systems than the image's glibc; the image's glibc is the one it is built against.
Re-check, with the digests from the Containerfile:

```sh
podman run --rm <debian> ldd --version | head -1
podman run --rm --entrypoint /lib64/ld-linux-x86-64.so.2 <distroless> --version | head -1
objdump -T dist/parquet-resize-v*/parquet-resize | grep -o 'GLIBC_[0-9.]*' | sort -uV | tail -1
skopeo inspect --format '{{.Digest}}' docker://docker.io/library/debian:trixie-slim   # current digest
```

The release build on the development machine (x86-64), on 2026-12-08: the release (fat LTO,
one codegen unit) compiled in 52 s inside the container, with the cargo registry cached; the
binary is 12.3 MB (symbols kept, Cargo's default, so a panic's backtrace names functions), the
`.tar.xz` 2.9 MB. A rebuild with nothing changed takes seconds (podman's layer cache and the
cargo cache mounts).

## SELinux and binaries mounted into containers

On the development machine (Fedora, SELinux enforcing, rootless podman), a binary under the home
directory mounted into a container without `--security-opt label=disable` dies with SIGSEGV
(exit 139) before `main`: the container may not map the file executable. With the option it
runs. `bin/contained` and `release/release.py smoke` pass it. Re-check: run
`podman run --rm -v <dist dir>:/opt/bin:ro <debian> /opt/bin/parquet-resize --version` with and
without it.

## The wrapper on a real month

`plan --file-target 150MiB --compression zstd(15)` over `messages` 2026-10's daily files (124
inputs, 945 row groups, 11,701,835 rows), through `bin/contained`: 0.13 s, `memory.peak`
32 MiB. Inside, the tool found the 8 GiB limit in cgroup v2, a budget of 6,603,512,144 bytes,
and 8 threads (the manifest's `settings`). It planned 32 outputs. Re-check: the command in
`CLAUDE.md`, "Commands", with `PR_RO_MOUNTS` set to the month's directory.

## pgdt keeps a declared order across files that don't overlap, in any name order

pgdt 0.5.0 (DataFusion 55.1.0), `target_partitions` 1, `CREATE EXTERNAL TABLE … WITH ORDER
("timestamp" ASC, "id" ASC)` over a directory: two files whose ranges don't overlap, named in
the reverse of their time order, are scanned in time order (`file_groups={1 group: [[b, a]]}`),
with no `SortExec`. Two copies of one file, whose ranges overlap, give a `SortExec`. So the
acceptance script's `EXPLAIN` check catches overlapping outputs, not misnamed ones; the
pipeline's own order check (rows never descend across the files in name order) catches those.
The logical plan shows `Sort:` either way; only the physical plan tells. Re-check:
`acceptance/run.py`'s `explain` over a directory holding such files.

## pyarrow drops a chunk's column index along with its statistics

pyarrow 26.0.1 with `write_page_index=True` wrote no column index for `msg` chunks holding
string values of up to 8,000 bytes (the offset index was written), and did write one where values
were at most 4,000 bytes. A chunk without statistics has no column index. The exact threshold
was not measured. The tool copies chunks as they are, so outputs of such inputs fail the
acceptance check "a column and an offset index on every chunk". The daily files of the six
acceptance months (spec, "Testing"), written by DataFusion, have both on every chunk, giant
values included (checked 2026-12-07 with pyarrow's `has_column_index` and `has_offset_index`).
Re-check: write a column of 8 KB strings with pyarrow and read `has_column_index` from its
metadata.

## Acceptance runs on real data

Run on 2026-12-07 and 2026-12-08 with `mise run acceptance` (`acceptance/run.py`): the release binary from
`mise run release-build`, each run through `bin/contained` (8 GiB, 8 CPUs) on the development
machine (24 cores, SSD, btrfs), reading a reflink copy of the pipeline's daily export
read-only, with outputs and staging on btrfs under `target/`. Every run is `write --file-target
150MiB --compression zstd(15)` (so `--file-min`/`--file-max` are 75/300 MiB) unless the table
says otherwise. Every run exited 0, passed the tool's own verification, and passed every check
of the script: the manifest against the files; the pipeline's checks (columns, rows, no NULL
or missing statistic in a sort key, rows never descending across files, each file's first key
after the previous file's); an equal row-multiset hash of inputs and outputs (DuckDB, reading
every value); pyarrow (`string_view` columns, `sorting_columns` on every row group, a column
and an offset index on every chunk); and pgdt's `EXPLAIN` with no `SortExec`. No run warned.

| Run | In: files, MiB | Out: files, MiB (bytes) | Out min / median / max MiB | Row groups, largest uncompressed | Wall | CPU | Anon max | Peak RSS |
|---|---|---|---|---|---|---|---|---|
| `messages` 2014-06 | 30, 251.8 | 2, 244.7 (256,638,151) | 121.8 / 122.4 / 123.0 | 44, 23 MB | 8.0 s | 61.4 s | 1.71 GiB | 1,811 MiB |
| `users_messages` 2026-09 | 30, 27.5 | 1, 26.7 (28,019,500) | 26.7 | 30, 2.2 MB | 1.3 s | 1.8 s | 0.19 GiB | 206 MiB |
| `users_messages` 2026-09, `--row-group-target 128MiB` | 30, 27.5 | 1, 7.2 (7,563,109) | 7.2 | 1, 20.8 MB | 1.8 s | 2.5 s | 0.19 GiB | 205 MiB |
| `messages` 2022-07 | 35, 569.9 | 3, 472.1 (495,027,712) | 154.9 / 157.5 / 159.7 | 186, 524 MB | 109 s | 757 s | 3.95 GiB | 4,088 MiB |
| `messages` 2022-09 | 39, 611.4 | 3, 510.0 (534,746,961) | 168.0 / 168.4 / 173.6 | 202, 221 MB | 111 s | 819 s | 2.71 GiB | 2,871 MiB |
| `messages` 2025-05 | 50, 1,583.5 | 8, 1,318.6 (1,382,669,206) | 154.4 / 163.4 / 174.3 | 278, 855 MB | 430 s | 2,545 s | 5.37 GiB | 5,576 MiB |
| `messages` 2026-10 | 124, 4,884.7 | 27, 4,137.3 (4,338,272,848) | 138.9 / 152.8 / 171.4 | 945, 719 MB | 1,268 s | 9,915 s | 3.53 GiB | 3,616 MiB |
| `messages` 2026-10, `--row-group-target 128MiB` | 124, 4,884.7 | 27, 4,143.0 (4,344,292,484) | 138.9 / 152.8 / 171.4 | 951, 261 MB | 5,729 s | 5,799 s | 1.55 GiB | 1,624 MiB |
| `messages` 2022-07, rerun over the coalesced month, `--recompress mismatch` | 3, 472.4 | 3 kept, 472.4 | 154.4 / 157.9 / 160.1 | | 0.01 s | 0.02 s | 0.00 GiB | 19 MB |
| `messages` 2026-10, rerun over the coalesced month, `--recompress mismatch` | 27, 4,137.2 | 27 kept, 4,137.2 | 145.8 / 153.7 / 161.8 | | 0.06 s | 0.04 s | 0.00 GiB | 21 MB |
| `messages` 2022-07, copy only (no `--compression`) | 35, 569.9 | 4, 569.9 | 133.0 / 145.2 / 146.5 | 186, 524 MB | 0.5 s | 0.4 s | 0.00 GiB | 29 MB |
| `messages` 2026-10, copy only (no `--compression`) | 124, 4,884.7 | 32, 4,884.6 | 137.6 / 153.8 / 171.7 | 945, 719 MB | 5.8 s | 4.5 s | 0.02 GiB | 29 MB |

- **Which binary.** The five `messages` months from daily files without `--row-group-target`
  were run on 2026-12-08 with pass 1 staging decode runs in parallel, admitted by their exact
  pages (commit 1926af9), one month at a time; they wrote the same bytes as the earlier serial
  runs ("Pass 1 in parallel" gives both). Every other row is from the serial pass 1 of
  2026-12-07: of those, only the re-encoding `users_messages` and `--row-group-target` rows
  would change, in time and memory, not in bytes.
- **Wall**, **anon max** (sampled each second) and **CPU** (the container's `cpu.stat`
  `usage_usec`; for `users_messages` from a repeat with the final serial binary, which wrote
  the same bytes) are `bin/contained`'s. **Peak RSS** is the
  largest of the run's `peak RSS` figures on stderr (the process's `VmHWM`). `memory.peak`,
  page cache included, is in the run summaries; it says nothing about the tool.
- Row groups are those of the outputs, from their footers (`parquet_metadata`): without
  `--row-group-target`, the daily files' own, re-encoded one to one.
- The two serial 2026-10 runs from daily files ran at the same time, each in its own container
  (each keeps one of the machine's 24 cores busy); every other run ran alone.
- The reruns read a reflink copy (`cp --reflink=auto`) of the pipeline's coalesced month made
  in the run's directory, and kept every file: each was in range and zstd. They were placed by
  **reflink**, not hard link, though inputs and outputs share one btrfs filesystem: inside the
  container the inputs are a read-only bind mount of their own, and `link(2)` fails with
  `EXDEV` across mount points even on one filesystem. A pod that mounts its inputs apart from
  `--out-dir` therefore never hard-links, and byte-copies kept files where the filesystem has
  no reflinks (ext4).
- The copy-only runs re-encode nothing: every row group is byte-copied, so outputs keep the
  daily files' zstd(3). They measure pass 2 alone: about 850 MB/s from a warm page cache, with
  the process's whole resident set at 29 MB while chunks holding 450 MB values stream through.

**Against the pgdt coalesce**: the pipeline's `pgdt sql` `COPY` per output file, zstd(15), 8
parallel row-group writers with 64 buffered batches, through the same kind of wrapper on the
same machine. Figures from the pipeline's `runs/test-dense2.log` where it has the month (its
current batch rule), else `runs/test-dense.log`, and `runs/backfill.log` for `users_messages`;
its `docs/monthly-coalesce.md` (findings 11 and 12) tabulates the same sessions. pgdt's CPU
time was not recorded.

| Month | pgdt: files, MiB | pgdt: largest file | pgdt: session | pgdt: anon | parquet-resize: files, MiB | wall | anon |
|---|---|---|---|---|---|---|---|
| `messages` 2014-06 | 1, 244.1 | 244.1 MiB | 4 s | 1.23 GiB | 2, 244.7 | 8.0 s | 1.71 GiB |
| `users_messages` 2026-09 | 1, 7.2 | 7.2 MiB | 2 s | 0.23 GiB | 1, 26.7 (7.2 resized) | 1.3 s | 0.19 GiB |
| `messages` 2022-07 | 7, 472.1 | 157.8 MiB | 83 s | 3.39 GiB | 3, 472.1 | 109 s | 3.95 GiB |
| `messages` 2022-09 | 5, 509.9 | 171.0 MiB | 84 s | 3.45 GiB | 3, 510.0 | 111 s | 2.71 GiB |
| `messages` 2025-05 | 10, 1,326.9 | 165.7 MiB | 382 s | 3.51 GiB | 8, 1,318.6 | 430 s | 5.37 GiB |
| `messages` 2026-10 | 31, 4,139.1 | 161.0 MiB | 1,110 s | 3.56 GiB | 27, 4,137.3 | 1,268 s | 3.53 GiB |

- **Sizes** agree within 0.6%: both re-encode at zstd(15), and both keep the daily files' row
  groups (pgdt's plan cuts at their boundaries).
- **No small files.** pgdt cuts dense stretches into files of their own: 2022-07's dense day
  became files of 0.8–6.9 MiB. Every `messages` output here is within the v1 contract's
  120–225 MiB, and `messages` months come out in fewer files.
- **Memory follows the budget, not row-group size.** Runs are admitted until their planned
  memory fills the budget (6.15 GiB at 8 GiB), so the peak follows how many fit and how large
  their pages are: 2.71 GiB anon for 2022-09 (whose dense hour OOM-killed the pipeline's first
  backfill; pgdt 3.45 GiB), 5.37 GiB for 2025-05, whose 278 MB values plan several GiB each
  (pgdt 3.51 GiB). One run at a time, 2022-09 peaked at 0.60 GiB and 2025-05 at 3.25 GiB.
- **Time is 1.1–1.3× pgdt's** for the larger `messages` months (2025-05 1.13×, 2026-10 1.14×,
  2022-07 1.32×, 2022-09 1.33×), and 2× for 2014-06 (8.0 s against 4 s); "Pass 1 in
  parallel".
- **`users_messages`** keeps its 30 daily row groups when re-encoded one to one, and 30 small
  row groups compress far worse than one: 26.7 MiB against pgdt's 7.2 MiB. With
  `--row-group-target 128MiB` the month becomes one row group and 7.2 MiB, as pgdt's.

Re-check: `mise run acceptance -- --daily <daily copy> --coalesced <v1 tree> --scratch <dir>`
(paths in `CLAUDE.local.md`), with `--month`, `--rerun`, `--compression none` and `--extra`
as in the table; the pipeline's figures are its `runs/*.log` lines `coalesced … rows into …`.

## An output file is 10–100× larger decoded

Read from the footers of the pipeline's coalesced `messages` months (zstd(15), ~150 MiB files),
summing each file's chunks' `total_uncompressed_size` against `total_compressed_size`:

| Month | Files | Decoded per file, min / median / max | Ratio per file, min–max | Month's ratio |
|---|---|---|---|---|
| 2026-10 | 27 | 3,328 / 4,008 / 6,307 MiB | 22–43× | 26.8× |
| 2025-05 | 9 | 1,982 / 3,777 / 4,249 MiB | 9.4–27.8× | 23.2× |
| 2022-09 | 5 | 2,412 / 4,102 / 4,632 MiB | 25.5–101.6× | 38.1× |

So holding one output's rows decoded, as an Arrow table, takes about 4 GiB (more in Arrow
memory, which is at least the plain size), and a fixed decoded size per file would give
compressed sizes spread 2× within a month and 4× within 2022-09. That is why pass 1 parallelizes
decode runs handed their compressed bytes, not decoded tables, and why files are planned on
exact compressed sizes after encoding.
Re-check: `duckdb -c "select file_name, sum(total_compressed_size), sum(total_uncompressed_size)
from parquet_metadata('<month dir>/*.parquet') group by all"`.

## Pass 1 in parallel

**One run at a time, columns were the only parallelism, and that kept one core busy.**
CPU-seconds over wall time were 1.01–1.05 in every `messages` month but 2014-06 (2022-09:
527 s of CPU in 502 s; 2025-05: 1,692 in 1,660 s; 2026-10: 5,787 in 5,719 s), with 8 encoder
threads available. 2014-06 kept two cores busy: there two columns are large, `signature`
(base64 of random bytes) and `msg`. Elsewhere one column, `msg`, holds nearly all of a row's
bytes, so its zstd(15) compression is a run's critical path, and the other columns' tasks
finish at once. That is the speed of pgdt's serial writer (2025-05: 1,129 s with pgdt's default
writer; the pipeline's `docs/monthly-coalesce.md`, finding 7).

**Staging decode runs at once** (spec "Memory and threads", "Threads") gives 4–5× over one at
a time. Same machine, 8 GiB and 8 CPUs, each month alone, all writing the same bytes:

| `messages` month | One run at a time | Runs at once, planned by page bounds | Runs at once, planned by exact pages | pgdt |
|---|---|---|---|---|
| 2014-06 | 15.1 s (2.0 cores) | 6.8 s (7.7) | 8.0 s (7.7) | 4 s |
| 2022-07 | 482 s (1.0) | 137 s (4.2) | 109 s (6.9) | 83 s |
| 2022-09 | 502 s (1.05) | 128 s (4.9) | 111 s (7.4) | 84 s |
| 2025-05 | 1,660 s (1.02) | 578 s (3.6) | 430 s (5.9) | 382 s |
| 2026-10 | 5,719 s (1.01) | 1,675 s (4.5) | 1,268 s (7.8) | 1,110 s |

Cores are CPU-seconds over wall time (`cpu.stat` over the session).
- **Planned by page bounds, admission held about five runs.** A run's `P` was its largest
  chunk's `total_uncompressed_size` (the `msg` chunk, about 150 MiB for a day of 2026-10), so
  `5P` was ~740 MiB of the ~1,100–1,240 MiB planned per run, against a whole-process peak of
  ~1.8 GB with five in flight. Walking the page headers in the bytes held at admission gives the
  real largest page, ~1 MiB, and runs plan 390–650 MiB (2026-10 median 426 MiB), so eight fit.
- **CPU per month rose by 1.4–1.7×** when runs overlap (2026-10: 9,915 CPU-seconds against
  5,787; 2022-09: 819 against 527). The work is the same, so this is contention: eight runs,
  each with up to 8 column threads, under an 8-CPU quota, and eight zstd(15) contexts of
  64.5 MiB tables sharing the caches. A run of 2026-10 took up to 77–120 s with eight in flight and
  52–56 s with five, against 46 s on average one at a time (5,719 s over 124 runs). It is not separated yet into its causes.
- **A giant value still runs on one thread.** 2025-05's day of 278 MB values (planned at
  2.95 GiB) took 295 s beside other runs, 166 s alone; pgdt took 171 s for it.

Re-check: the `cpu_secs` and `secs` of the acceptance summaries; each `staged run` line's
seconds and `memory planned`; `awk '{print $14+$15}' /proc/<pid>/stat` twice, 10 s apart, for
cores mid-run.

## Memory: what pass 1 holds against what it plans

Each `staged run` line gives the memory planned for the decode run (`5P + n·H + B + 2S +
T·2 MiB`, spec "Memory and threads") and the process's peak RSS while it ran (`VmHWM`, reset
as the run starts, so it also counts what the allocator still held from the run before). These
runs planned every column writer's zstd(15) context at its largest, 68 MiB, so with 14 leaf
columns `n·H` was 984 MiB in each. Under the 8 GiB limit (budget 6,603,512,144 bytes, 6.15
GiB) every run got the full 64 MiB batch and 8 threads: the budget never bound.

| Month | Runs | Largest page bound `P` | Planned for that run | Its peak RSS | Largest peak RSS (its planned) |
|---|---|---|---|---|---|
| `messages` 2014-06 | 30 | 10 MiB | 1,180 MiB | 379 MiB | 404 MiB (1,178) |
| `users_messages` 2026-09 | 30 | 1 MiB | 361 MiB | 206 MiB | 206 MiB (359) |
| `messages` 2022-07 | 35 | 496 MiB | 3,609 MiB | 2,105 MiB | 2,437 MiB (3,391) |
| `messages` 2022-09 | 39 | 155 MiB | 1,901 MiB | 621 MiB | 621 MiB (1,901) |
| `messages` 2025-05 | 50 | 815 MiB | 5,202 MiB | 3,333 MiB | 3,333 MiB (5,202) |
| `messages` 2026-10 | 124 | 684 MiB (a chunk's size) | 4,548 MiB | 1,560 MiB | 1,560 MiB (4,548) |

- **The total.** Peak RSS stayed below the planned figure in every run but one, and that one
  (2025-05, the run after the 278 MB values: 2,272 MiB against 1,983 planned) started with the
  memory the allocator still held from the run before. The giant-value runs came closest, at
  64–72%. The largest peak, 3.33 GB, is half the budget and 39% of the limit; the container's
  anon maximum agrees (3.25 GiB).
- **`5P` for the largest page holds.** Where `P` dominates: 2022-07's 450 MB value (`P` 453
  MiB, planned 3,391 MiB) peaked at 2,437 MiB, and 2025-05's 278 MB values (`P` 815 MiB,
  planned 5,202 MiB) at 3,333 MiB, both well under `5P` + `n·H` + batches. Above everything
  else the process held, each peak is about 3–4 × `P`; at 8 GiB every `P` here is a chunk's
  size, so an upper bound on the real page.
- **Codec state at the level's largest errs high.** Runs whose pages are all small (2014-06,
  `P` ≤ 10 MiB) peaked at 380–404 MiB for the whole process, 2 × 64 MiB of batch included,
  against 984 MiB planned for codec state alone: a column writer's zstd context averaged under
  20 MiB. zstd sizes a context to the pages it compresses ("zstd's memory" above): 16.5 MiB at
  level 15 for pages of at most 1 MiB, and the level's full 64.5 MiB only for pages over 2 MiB.
  So each column's codec term follows the largest page its writer can compress (spec, "Memory
  and threads"); that bound is an upper one, so `n·H` still errs high where the pages are
  smaller than it.
- **The bloom term** was zero in every run: neither the daily files nor the coalesced months
  have bloom filters. It is unmeasured.
- **Pass 2** holds a fixed buffer: 29 MB resident for the whole process in the copy-only runs.
  After a re-encoding pass 1, its `pass 2 peak RSS` (300–590 MB) is what the allocator still
  held from pass 1.

Re-check: the `staged run` lines in each run's `stderr` under `--scratch`; for these runs `P`
is `(planned − 984 MiB − 2S − T·2 MiB) / 5` with the line's batch `S` and threads `T`.

**With runs at once** (exact pages, per-column codec terms), what the process held stayed
under the budget (6.15 GiB, 6,297 MiB) in every month: the largest `peak RSS` was 1,811 MiB for
2014-06, 4,088 for 2022-07, 2,871 for 2022-09, 5,576 for 2025-05 (89% of the budget, its
giant-value runs in flight beside others) and 3,616 for 2026-10. Each run's planned memory
(median 426–629 MiB, largest 2.3–3.0 GiB for giant values) is what admission sums; the peak
can't be split by run, since runs share the process.

## Resizing on real data

`messages` 2026-10 with `--row-group-target 128MiB` (bounds 32–256 MiB; the acceptance table
above): of 945 daily row groups, 32 were under the minimum and 6 over the maximum. Resizing
formed six resize runs and wrote 951 row groups, none over the maximum and 24 under the
minimum; 680 lie within 96–160 MiB (662 without resizing). The 24 left are row groups alone
between neighbours within the bounds: a run of one that would become one is not resized (spec
"Re-encoding"). Each run's line gives its aim (`U / n`) and the `total_byte_size` the writer
gave its row groups:

| Run | Aim | Written | |
|---|---|---|---|
| 10 (2026-10-03, rows to 3.3 MB) | 122.5 MiB | 107.6–127.8 MiB | 6 row groups |
| 12 | 135.3 MiB | 127.5–141.4 MiB | 4 |
| 25 | 138.7 MiB | 137.9–139.5 MiB | 5 |
| 27 | 49.4 MiB | 49.2 MiB | 1 (small row groups merged) |
| 86 (2026-10-20, ties) | 111.1 MiB | 159.3, 174.0 MiB | 2 of the 3 planned |
| 109 | 139.7 MiB | 137.9–141.4 MiB | 2 |

- **The size measure tracks the writer** where row groups are split: within 1.3% of the aim in
  runs 25, 27 and 109, and −12% to +5% in run 10, whose rows of up to 3.3 MB are each a few
  percent of an aim. For run 86's source row group the footer's estimate of the plain-encoded
  size (`E`) and the rows' measured plain sizes agree within 0.8% (`total_byte_size`
  349,489,409, `E` 349,580,673, measured 352,393,725).
- **Ties decide run 86.** Its source row group (`2026-10-20-data0004`, row group 2, 333 MiB,
  9,914 rows) has second-precision timestamps, 1,504 distinct, and two tie groups of 82 and
  80 MiB (46 rows at 13:54:02, 4 at 13:54:04). The aim falls inside the second group, so the row
  group runs to its end (174 MiB), and the remaining 159 MiB stays one row group (spec "Cutting
  a resize run"). Ending before the tie, at 95 MiB, would have allowed 95 + 111 + 127; the rule
  decides row by row as rows reach the writer, so it can't go back to the boundary before a
  tie. Both are under the maximum, so no warning.
- **Merging small row groups can shrink them.** `users_messages` 2026-09's 30 daily row
  groups (three dictionary-encoded integer columns, `total_byte_size` 42.0 MB in all) became
  one of 20.8 MB: the month's values encode in half the bytes as one row group. The aim, the
  sources' sum, was 2× the result; with one row group planned it changed nothing.
- **Cost.** Resizing added nothing measurable: 5,729 s against 5,719 s, and 1.55 GiB anon
  against 1.38 GiB (the two runs ran side by side).

Re-check: the `staged run … resized, aiming at …` lines in the run's `stderr`; the output row
groups with `duckdb -c "select row_group_bytes from parquet_metadata('<out>/*.parquet')"`; the
ties with a `group by "timestamp"` over that row group's rows (`file_row_number`).

## A chunk's size alone is too loose a page bound for the batch

A decode run plans `5P + n·H` before its batch (spec "Memory and threads"), so a chunk bounded
by its `total_uncompressed_size` can leave its run no batch long before three times it nears
the budget, which is where the refusal looks. `messages` 2026-10-03's first daily file has a
717 MB `msg` chunk. Re-encoded alone at zstd(15) through `bin/contained` under
`--memory-limit 4GiB` (budget 3,020 MiB; three times the chunk fits) with that chunk bounded
by its size, the run planned 4.6 GB, which leaves nothing for a batch: it got one-row batches
and one thread, and wrote 5,637,777 bytes. Its page headers give a largest page of 415 MB
(the daily files' writer, arrow-rs 59.2 under DataFusion, packs many of the 3 MB rows into a
page), which leaves a 15 MB batch and 8 threads: so bounded, the run wrote 5,528,059 bytes in
6.8 s. Under 8 GiB, where even the size bound leaves the full 64 MiB batch, it writes
5,347,182 bytes either way, byte for byte. At 8 GiB and zstd(15) over 14 columns, chunks of
1,012–2,099 MiB with small pages would lose their full batch to the size bound; the acceptance
months have none, and the coalesced tree's one larger chunk (2,368 MiB) is over a third of the
budget, so its headers are read anyway.

So a chunk's headers are also read when its size, as `P`, could cut its run's batch where a
small page wouldn't (`5 × size + n·H + 4 × 64 MiB` over the budget with every codec state at
its level's largest, `n·H + 4 × 64 MiB` within it with every one at its smallest). Where the real pages are small, the outputs are then those of any larger limit:
`tests/reencode.rs`, `a_chunk_whose_size_would_cut_the_batch_is_bounded_by_its_pages` (an 8
MiB chunk of 1 MiB pages, a budget 20 MiB above `n·H + 4 × 64 MiB`) checks the full batch and
byte-identical outputs. Re-check: re-encode that one file under `--memory-limit 4GiB` and under
the default, and compare the `staged run` lines' batch and threads and the manifests'
`max_page_uncompressed`.
