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
