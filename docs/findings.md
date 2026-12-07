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
mini-batch (`should_add_data_page`, `:1143`). The same values written in other batches can
therefore make other pages, and `write_batch_size` alone can't prevent it. For byte arrays,
`ByteBudgetChunker` (`column/writer/byte_budget_chunker.rs`) splits a mini-batch that could
overflow the page, so a page holds at most about two values past its size limit. Re-check: read
those lines.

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
compressor, created at the first page and reused (`compression.rs:525-590`). A context sized for
a source over 256 KiB at level L holds the window plus hash and chain tables, about
`2^windowLog + 4·2^hashLog + 4·2^chainLog`, with the parameters in zstd's
`lib/compress/clevels.h` (`zstd-sys-2.2.0+zstd.1.6.0`): level 15 is windowLog 22, chainLog 23,
hashLog 23, so 4 + 32 + 32 MiB; level 22 is 27/27/25, so 128 + 512 + 128 MiB. Smaller sources
get smaller parameters. Re-check: read the table.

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

`release/build.sh` on the development machine: the first build compiled the release (fat LTO,
one codegen unit) in 1 min 13 s inside the container; the binary is 2.0 MB, the `.tar.xz`
674 KB. A rebuild with nothing changed takes seconds (podman's layer cache and the cargo cache
mounts).

## SELinux and binaries mounted into containers

On the development machine (Fedora, SELinux enforcing, rootless podman), a binary under the home
directory mounted into a container without `--security-opt label=disable` dies with SIGSEGV
(exit 139) before `main`: the container may not map the file executable. With the option it
runs. `bin/contained` and `release/build.sh` pass it. Re-check: run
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
