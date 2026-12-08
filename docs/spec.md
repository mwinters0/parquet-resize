# `parquet-resize`: spec

`parquet-resize` rewrites an ordered run of Parquet files (typically one hive partition) into
files whose sizes fall within a range. It works **files first**:
- a file already in the range, with the requested codec, is kept as is;
- only the other files are rewritten, by copying their row groups byte for byte into new files;
- data is decoded and re-encoded only when asked for: to change the codec, or to resize row
  groups.

The tool **never reorders rows**.

It is a generic tool. Its first workload is the monthly coalesce of the datanommer Parquet
pipeline, which is also its acceptance test, but nothing specific to datanommer (table names,
columns, sizes, paths, dates) belongs in the code or its defaults. Datanommer facts below
describe that workload and the cases it must handle.

This file is the canonical spec. Measured facts, each with how to re-check it, are in
`findings.md`.

## Why it exists

The datanommer pipeline coalesced each month's daily files with `pgdt sql` (DataFusion), one
`COPY … TO <file>` per output file, at zstd(15). DataFusion's writer has limits this work kept
running into:

- Its parallel Parquet writer cuts row groups **by row count only**
  (`datafusion/datasource-parquet/src/sink.rs`, `spawn_parquet_parallel_serialization_task`).
  `format.max_row_group_bytes` exists, but only the serial writer honours it, and it counts
  compressed bytes.
- A row group's *uncompressed* bytes drive the writer's memory: an 8 GiB container ran out of
  memory at ~2.9 GiB row groups. Datanommer has dense stretches (rows of 170 KB–3.3 MB, single
  values up to ~450 MB), so a dense stretch needs far fewer rows per row group than the rest of
  its month.
- The workaround was to cut each dense stretch into a `COPY`, and so a file, of its own. That
  produced small files: over the 2026-11-25 dump, 23 of 883 planned `messages` files were under
  10 MiB and 78 under 100 MiB, against a 150 MiB target. 2022-07 had four in a row of 5.8, 2.2,
  0.6 and 4.8 MiB.

This tool depends on arrow-rs's `parquet` crate directly, not on DataFusion, and is not held to
DataFusion's constraints. DataFusion matters here only as a **reader** of the outputs (see
"Declared sort order").

## Scope

The tool:

- reads the footers and page indexes of N input files, in the order given;
- keeps the files that are already right, and plans where to cut the rest, at row-group
  boundaries;
- re-encodes row groups only for a codec change, or for row-group resizing when asked for;
- writes the outputs, verifies them, and renames them into place, all or nothing;
- reports what it did in a JSON manifest.

The tool does not:

- sort, filter or deduplicate rows. The output's rows are the inputs' rows in the same order: the
  inputs in the order given, and each input's rows in their order;
- delete, move or modify its inputs;
- merge differing schemas, or widen types;
- swap its outputs into the caller's dataset. The caller does that, along with any content
  check of its own.

## Interface

```
parquet-resize plan  [OPTIONS] [--name FORMAT] [--manifest PATH] INPUT…
parquet-resize write [OPTIONS] --out-dir DIR --name FORMAT [--staging-dir DIR] [--manifest PATH] INPUT…
```

- `INPUT…` are taken in the order given. The tool never reorders them, and never sorts them by
  name.
- `plan` reads footers and page indexes (and the page headers of chunks too large to bound
  otherwise, see "Memory and threads"), and prints the manifest that `write` would produce
  without writing anything but the manifest. Sizes it can't know yet are marked as estimated
  (see "Manifest").
- `write` writes every output, verifies it, and then renames all of them into place.
- `--name` is a format string with exactly one integer field for the 1-based output index,
  `{}` or `{:0N}` (zero-padded to width N), e.g. `datanommer-messages-2022-07-data{:04}.parquet`.
  `{{` and `}}` are literal braces, and a name can't contain `/`. Outputs in index order are in
  data order. Kept and rewritten outputs alike take their index. `plan` takes `--name` too, to
  name the outputs in its manifest.
- The manifest goes to stdout, or to `--manifest PATH`. Progress goes to stderr: one line per
  decode run once pass 1 has staged it (`staged run 2/9 (input 4): 12 row group(s) re-encoded,
  73400320 bytes, 8 thread(s), 41.07s; memory planned 1514738688 (batch 67108864), peak RSS
  1203765248`), and one line per output once it is written and verified, giving its name, how
  it was made, row groups, bytes and seconds (`wrote part01.parquet (rewritten): 35 row
  group(s), 157286400 bytes, 2.31s`). Decode runs are staged several at once, so their lines
  come in the order the runs finish. A decode run's line gives the memory planned for it (see
  "Memory and threads") and the most the process has held resident since pass 1 began
  (`VmHWM`, reset as pass 1 starts; `unknown` where it can't be read), and for a resize run the aim per row group
  and the smallest and largest `total_byte_size` written (`resized, aiming at 134217728:
  120795955 to 140509184 bytes uncompressed`). The last line gives the peak RSS of pass 2.
  `plan` prints a summary line and the warnings there instead. `write` prints the manifest
  after the outputs are renamed into place.

### Options

Sizes are whole numbers of bytes with an optional unit, without regard to case: `B`, binary
`KiB`/`MiB`/`GiB`/`TiB`, or decimal `KB`/`MB`/`GB`/`TB` (`150MiB`). File sizes are
**compressed** bytes (the file on disk).
Row-group sizes are **uncompressed** bytes (`total_byte_size`), because that is what a reader's
memory pays for.

| Option | Meaning | Default |
|---|---|---|
| `--file-target B` | the output size the planner aims at | 256 MiB |
| `--file-min B` / `--file-max B` | the range: a file inside it, with the requested codec, is kept | target / 2, target × 2 (128 MiB / 512 MiB at the default target) |
| `--compression CODEC` | output codec: `zstd(L)`, `gzip(L)`, `brotli(L)`, `snappy`, `lz4_raw` or `uncompressed` | the inputs' codec, unchanged |
| `--recompress always\|mismatch` | with `--compression`: re-encode every chunk, or only chunks whose codec differs | `always` |
| `--row-group-target B` | turns on row-group resizing, aiming at B | off |
| `--row-group-min B` / `--row-group-max B` | with resizing on: the bounds a row group is copied within | target / 4, target × 2 |
| `--sort-column C…` | overrides the declared sort order: leaf columns by dotted path, each optionally suffixed `:desc`, comma-separated or repeated | the inputs' `sorting_columns` |
| `--no-sort-order` | keeps no sort order, whatever the inputs declare | off |
| `--bloom-fpp P` / `--bloom-ndv N` | override how recomputed bloom filters are sized | sized from the source filters |
| `--memory-limit B` | overrides the discovered memory limit | discovered |
| `--threads N` | overrides the discovered CPU quota: the most decode runs staged at once, and the most threads that encode one run's columns | discovered |
| `--staging-dir DIR` | where re-encoded row groups are staged, and the writer spills pages | `--out-dir` |

A Parquet file records its codec (`ZSTD`) but not the level (`findings.md`). So
`--compression zstd(15)` with `--recompress always` re-encodes every chunk, and no input
counts as having the requested codec, so no file is kept. `--recompress mismatch` declares the
inputs' chunks with the same codec to be at the requested level already, which lets a re-run
keep files and copy chunks. The datanommer pipeline passes `--file-target 150MiB --compression
zstd(15)`, and adds `--recompress mismatch` on a re-run.

A codec with levels needs its level, since a file does not record it. `lzo` can't be written,
and Parquet's deprecated Hadoop-framed `lz4` is refused in favour of `lz4_raw`. For the same
reason, a row group re-encoded without `--compression` (only resizing does that) keeps its
chunks' codec only where the codec has no level: a chunk in zstd, gzip or brotli (or lzo or
Hadoop lz4) to be re-encoded with no `--compression` is a usage error, raised at planning, that
asks for `--compression`. So is a resize run whose chunks of one column have different codecs
(say snappy and lz4_raw) with no `--compression`, since its row groups would mix them.

The ranges must satisfy `0 < min <= target <= max`, or it is a usage error. `--recompress`
needs `--compression`, `--row-group-min`/`-max` need `--row-group-target`, and
`--sort-column` and `--no-sort-order` exclude each other.

### Exit codes

| Code | Meaning |
|---|---|
| 0 | every output written, verified and renamed into place (or no output, because every input was empty) |
| 2 | usage error, including an output's final or temp name already existing in `--out-dir`, and a re-encode whose codec level is unknown (see "Options") |
| 3 | inputs refused: order (between row groups, or, in rows being resized, between rows), schema, metadata disagreement, nulls or missing statistics in a sort column, a page too large for the memory budget, encryption, the same file given twice, a file that isn't readable Parquet or can't be decoded, column orders the writer can't reproduce (see "Metadata"), a schema pass 1 can't re-encode (an `INT96` column; `write` only, see "Re-encoding"), an input that changed since its footer was read |
| 4 | verification failed, including re-encoded values that don't hash as the input's |
| 5 | I/O error (reading page or bloom filter headers included), or out of space |
| 130 / 143 | interrupted (SIGINT / SIGTERM) |

On any non-zero exit, no file of the run is left under a final name, and every temp and staging
file is removed. Two exceptions: a second SIGINT or SIGTERM ends the process without cleaning
up (see "Writing"), and if the manifest can't be written once the outputs are in place, the
exit is 5 and the error says the outputs are in place.

## Inputs

- **Order.** The inputs are one run, in the order given.
- **Schemas** must be identical (`SchemaDescriptor` equality: the same columns, in the same
  order, with the same types). Nested types (lists, structs, maps) are supported.
- **File-level metadata** must agree across inputs: every key-value entry (including
  `ARROW:schema`) and the column orders. Otherwise the run is refused. Key-value entries
  compare as a set: their order may differ, and the outputs take the first input's. The one
  entry not compared is this tool's record of source writers, `parquet-resize.source_created_by`
  (see "Metadata"): a previous run's rewritten outputs have it and the files it kept don't, and
  a rerun over both must be accepted.
- **Encrypted inputs** are refused: an encrypted footer (`PARE` magic), and plaintext-footer
  mode, which the footer shows by an `encryption_algorithm` or encrypted column metadata.
- **The same file twice** (by device and inode, so also through a hard link or symlink) is
  refused: its rows would be written twice.
- **Empty inputs.** A file may have zero row groups, or a row group may have zero rows. Such row
  groups are skipped. An empty file must still match the others' schema and metadata. If every
  input is empty, the tool writes nothing, reports zero outputs, and exits 0.
- **Local filesystem only.** Rename into place, fsync and hard links are filesystem guarantees.
  An object store would need a different commit protocol.

## Declared sort order

The tool never sorts, but it keeps a declared sort order true.

- **The order in force.** If every non-empty input row group declares the same
  `sorting_columns`, that order is in force, and the output declares it too. `--sort-column C…`
  overrides it (with nulls first exactly for descending columns), and `--no-sort-order` sets no
  order. If the inputs declare none, and no `--sort-column` is given, no order is in force, and
  any row-group boundary may be cut.
  - If non-empty row groups disagree (different `sorting_columns`, or some declaring one and
    some none), the run is refused, and the error asks for `--sort-column` or
    `--no-sort-order`. Choosing one of the declarations, or dropping the order silently, could
    keep an order the data doesn't have or lose one it does.
  - A `--sort-column` that is not a leaf column, is inside a repeated field, or has no order
    its statistics compare in, is a usage error. A declared column like that refuses the run.
- **The cut rule.** With an order in force, a cut may fall between consecutive row groups *a*
  and *b* (possibly in different inputs) only if the **first** sort column strictly increases:
  `max(first column of a) < min(first column of b)`.
  - Why: DataFusion keeps a table's declared order across files only if each file's tuple of
    per-column minimums and maximums over the sort columns is in order from file to file
    (`findings.md`). Otherwise it silently adds a sort of the whole dataset when reading.
  - The check uses whole-file statistics. When the first column ties at a boundary, the other
    sort columns' minimums and maximums over both whole files decide it. A strict increase of
    the first column is sufficient on its own, and depends only on the two row groups at the
    boundary.
  - Ties inside a run are normal: writers like DataFusion's cut row groups by count, and values
    repeat.
  - Empty row groups have no statistics. The rule and the checks apply between consecutive
    non-empty row groups.
- **Comparing statistics.** Minimums and maximums compare in the column's sort order: signed or
  unsigned integers by the logical type, byte arrays as unsigned bytes, byte-array decimals as
  signed big-endian integers, INT96 by (day, nanosecond). A `descending` column compares in its
  declared direction: "max of *a*" and "min of *b*" above become the value *a* ends at and the
  value *b* starts at, i.e. `min(a) > max(b)` for a strict decrease.
  - Legacy statistics are in a signed order, which is the column's own only for booleans,
    signed integers and floats. For any other type, a sort column in files without column
    orders has no order its statistics compare in (see above), and a row group with only the
    deprecated `min`/`max` fields counts as missing statistics.
  - Truncated (inexact) bounds are used as they are. A truncated minimum is below the true one,
    a truncated maximum above, so they can only make a boundary ineligible, or refuse inputs
    that tie within the truncated prefix, never accept a cut or an order the data breaks. The
    error says when inexact statistics may be the cause.
  - Floats compare numerically, so `-0.0` equals `+0.0`, and a boundary between them is a tie.
    A NaN bound, or a NaN count above zero, is refused like a null.
- **Checks**, with an order in force:
  - every non-empty row group has statistics on the sort columns;
  - the sort columns contain no nulls (DataFusion's check ignores nulls, so a file with them
    could claim an order it does not have), checked by the null count, which a nullable column
    must therefore have. The error suggests `--no-sort-order`;
  - row groups are in order within and across inputs: `max(first column of a) <=
    min(first column of b)`, so ties are allowed.

  Any failure refuses the run.

## Planning

Planning reads footers (and page headers only to bound pages, see "Memory and threads"), and is
**deterministic**: the same inputs and options give the same plan and byte-identical outputs,
whatever the thread count, and whatever the memory limit as long as its budget holds a full
decode batch (see "Memory and threads"). Callers compare file sizes across reruns. Every
comparison is in exact integers.

1. **Kept files.** An input is kept, unchanged, if all of these hold:
   - it has rows (an empty input is never an output);
   - its size is within `[--file-min, --file-max]`;
   - it has the requested codec (see "Options"): every chunk, with `--compression`;
   - with row-group resizing on, all its non-empty row groups are within the row-group bounds,
     or over the maximum with a single row (see "Re-encoding");
   - with an order in force, the boundaries before and after it are eligible cuts, judged
     between consecutive non-empty row groups (possibly in other inputs). The first input has
     no boundary before it, and the last none after.

   Otherwise it is out of range. Its row groups are then classified (see "Re-encoding"):
   copied, re-encoded, or, when empty, left out.
2. **Runs and units.** Kept files are fixed. Each maximal run of consecutive out-of-range
   inputs is planned on its own. Its units are, in data order, its copied row groups and the
   row groups its re-encoded ones become, each sized by the sum of its chunks'
   `total_compressed_size`.
   - A cut before a copied unit, or before the first row group of a re-encoded stretch, is
     eligible by the cut rule over the source row groups either side. Between row groups
     re-encoded one to one, the source boundary's eligibility carries over. Between row groups
     of one resizing run it is eligible, because resizing places boundaries only where the
     first sort column strictly increases.
   - `plan` estimates re-encoded units: one to one, each with its source's sizes and rows;
     resized, the run's compressed bytes, uncompressed bytes and rows split evenly over the
     planned number of row groups (see "Re-encoding"). `write` plans again over the exact units
     pass 1 leaves.
3. **The objective.** Within a run, choose cuts among eligible boundaries that minimise
   Σ (size − `--file-target`)² over the run's outputs, which is Σ (size / `--file-target` − 1)²
   scaled by the target squared, computed in 128-bit integers. Ties go to fewer files, then to
   the plan whose last cut is earliest, then whose cut before that is earliest, and so on. It is
   a 1-D dynamic program over boundaries. It stays linear in the row-group count, exactly: in an
   optimal plan no output holds an eligible cut with at least the target on each side (cutting
   there lowers the cost by 2ab − target², with a and b the two sides), so for an output ending
   at a boundary only starts within a target's bytes of the latest such cut, or after it, need
   be tried. This rule:
   - picks the file count by itself;
   - absorbs a row group larger than the target together with its small neighbours, instead of
     stranding them. With row groups of 10, 202 and 10 MiB and a target of 150, it writes one
     222 MiB file, not 10 + 212;
   - writes one file when the run's total is small.
4. **The floor.** No output is smaller than `--file-min` unless the whole input is.
   - Within a run, the floor is a constraint of the dynamic program: an output below
     `--file-min` is allowed only when it is the whole run and the run's total is below the
     floor. A run whose total reaches the floor therefore always meets it, however sparse its
     eligible boundaries.
   - A run whose total is below the floor (e.g. kept 150 | 5 + 2 | kept 150) is merged with its
     smaller kept neighbour by file size, the one before it on a tie. That neighbour is then
     out of range: it and any run beyond it join this run, and its row groups are rewritten by
     byte copy. The boundary between them was an eligible cut, so the merged run can still be
     cut there if the floor allows. This repeats, for the first such run in data order each
     time, until no run is below the floor. Each round un-keeps one file, so it ends. A run
     with no kept neighbour is the whole input, which then is one output.
   - A run with no units (only empty inputs) writes nothing.
5. **Sizes.** Plan with chunk bytes, and report file bytes: the footer and page index come on
   top, about 70 KB for a 35-row-group file. `plan` estimates a rewritten output's file size as
   its chunk bytes, plus the magic numbers and the footer's fixed part (the key-value metadata,
   and about 16 bytes per leaf column plus its path), plus, per row group, its input's other
   bytes per row group (that input's footer row-group entries, page index and bloom filters,
   averaged). A single row group larger than `--file-max`, or a run whose eligible boundaries
   are too sparse, makes an output over the range. That is reported as a warning, not refused.

## Re-encoding

Row groups are copied byte for byte unless one of two things requires re-encoding them.

- **A codec change.** `--compression` with `--recompress always`, or with `mismatch` where a
  chunk's codec differs. A row group with any such chunk is re-encoded one to one: the row-group
  boundaries stay where they are. Consecutive such row groups of one input are decoded together.
- **Row-group resizing**, on only when `--row-group-target` is given. A row group is copied
  only if its uncompressed size is within `[--row-group-min, --row-group-max]`, and it carries
  the metadata the output requires. Each maximal run of consecutive non-empty row groups that
  fail is decoded together, and re-encoded into row groups aiming at the target. That
  **splits** large row groups and **merges** small ones.
  - A run may cross input boundaries, so the small row groups at the end of one input and the
    start of the next merge. It never crosses a kept file, whose row groups are within the
    bounds.
  - A run holds only row groups outside the bounds. A row group within them that needs a codec
    change is re-encoded one to one, even next to a run: boundaries that are already within
    the bounds stay where they are.
  - The planned number of row groups for a run is its uncompressed bytes over the target,
    rounded to the nearest whole number, raised so that none is over the maximum, and at least
    1 and at most one per row. A run of one row group that would become one (a lone row group
    below the minimum) is not resized, since nothing would change: it is copied, or re-encoded
    one to one for a codec change.
  - With an order in force, new row-group boundaries are placed only where the first sort
    column strictly increases (see "Cutting a resize run").
  - A row group over the maximum that holds a single row cannot be split. It counts as within
    the bounds: it is copied (or re-encoded one to one for a codec change), and reported as a
    warning.

**Cutting a resize run.** A resize run's rows are decoded as one stream, its inputs opened one
at a time in order, and cut into row groups by a rule that depends only on the rows' values in
order and the options: never on where decode batches end, the thread count or the memory limit.
- **The size measure.** Row groups are bounded by `total_byte_size`, which the writer computes
  only once a row group is written, and whose pages depend on where its input batches end. So
  each row is measured from its decoded values instead: one byte, plus, for each non-null leaf
  value, its size in Parquet's plain encoding (its physical type's width, a boolean counted as
  one byte, a byte array's length plus 4). The footer estimates the same sum for a whole source
  row group: per chunk, `num_values` less the null count, times the width, or for byte arrays
  the size statistics' `unencoded_byte_array_data_bytes` plus 4 per value (a byte-array chunk
  without size statistics counts its `total_uncompressed_size`), plus one byte per row. Each
  source row group's rows are scaled by its `total_byte_size` over that estimate: the rows
  through row `k` are given `⌊P(k) · U / E⌋`, with `P(k)` their measured sizes summed, `U` its
  `total_byte_size` and `E` the estimate, so they add up to `U` when the estimate is exact, and
  dense and sparse stretches keep their own scale. All in exact integers.
- **The rule.** The run's `total_byte_size`, `U`, is cut into the planned number of row groups
  `n` (see above), each aiming at `U / n`. Before each row but the run's first, with `acc` the
  open row group's size, `x` the row's and `done` the size of every row before it, the row
  group ends there if the boundary is eligible and either:
  - `acc + x/2 ≥ U/n`: the nearer of the boundaries either side of the aim. But if what is left,
    `U − done`, is above nothing and below half an aim, the rest joins this row group, so a run
    doesn't end in a small one; or
  - `acc + x > --row-group-max` and `acc ≥ --row-group-min`: the row would take the row group
    over the maximum, and what it leaves behind is within the bounds. A giant value therefore
    gets a row group of its own.
- **Ties.** With an order in force, a boundary is eligible only where the first sort column
  strictly increases from the row before to the row after, compared as its statistics compare
  (see "Declared sort order": by type, in the declared direction, floats numerically). Byte
  strings must differ within their first 56 bytes, because the writer truncates byte-array
  statistics to 64 bytes (at a character boundary for strings, rounding a maximum up), which
  could otherwise make the boundary a tie in the output's statistics. Where the rule wants a cut
  at a tie, the row group goes on to the next eligible boundary, and may end over
  `--row-group-max`: a warning, `resized_row_group_over_max`.
- **Rows out of order.** A row whose first sort column comes before the previous row's, which
  row-group statistics can't show, refuses the run (exit 3), suggesting `--no-sort-order` or the
  real order.
- Cuts within a decoded batch slice it at row positions; the writer is given the slices.

Whatever the reason, a row group is re-encoded whole. No row group mixes copied and re-encoded
chunks, even though arrow-rs allows it.

**Two passes.**
- **Pass 1** (normalize) re-encodes into staging files in `--staging-dir`, and leaves copied row
  groups where they are.
- **Pass 2** (assemble) writes every output by byte copy, from an input or from staging. The
  planner's dynamic program then runs over exact sizes.

Re-encoded bytes are written twice and read once more. That is accepted, because decoding and
compressing are expected to cost far more. Each staging file is deleted as soon as pass 2 has
copied its last row group.

**Pass 1** stages the plan's decode runs several at once (see "Memory and threads",
"Threads"). Each run is independent of the others: its staged bytes depend only on its own row
groups and the options, never on which runs are staged beside it. For each run:
- one thread, the reader, opens the run's inputs one at a time, in order (a codec-change run lies
  within one input; a resize run may span several), checks each is the size, row-group count and
  row counts planned (or refuses, exit 3), reads the run's compressed bytes into memory (its row
  groups' column chunks, by the byte ranges their footer gives, and for a codec change the bloom
  filters it carries), and closes the input. It then walks the page headers of the run's chunks
  in those bytes for the run's exact largest pages, which plan its memory (see "Memory and
  threads"); a header that is corrupt, or claims a page past its chunk's end, refuses the run
  (exit 3). Runs are read in data order, one after another, so the inputs are read sequentially
  and at most one is open. A run too large to hold its compressed bytes beside its decoding
  (see "Memory and threads") is instead staged alone, on the reader thread, once no other run is
  in flight, read from its input as it is decoded;
- a worker decodes the run's row groups in order with the Arrow reader, from those bytes, in
  batches sized in bytes (see "Memory and threads"). A read outside the bytes read into memory
  is an error (exit 3), never a read of the file. Rows are never reordered;
- it encodes them into one staging file for the run in `--staging-dir`,
  `.parquet-resize-<pid>-run<NNNNN>.staging.parquet`, created exclusively and tracked like a
  temp file. A codec change
  begins a staged row group at each source row group, so a staged row group holds exactly its
  source's rows. Resizing feeds the same decoder, encoder, value hash and staging file, and cuts
  where "Cutting a resize run" says;
- once the file's footer is written, it is fsynced, decoded again, and its value hash compared
  with the input's (see "Verifying"). Its row groups' exact sizes, rows and first-sort-column
  bounds are the units `write` plans again with.

Before pass 1 writes anything, `write` refuses (exit 3) inputs it can't re-encode: an `INT96`
column, which arrow-rs reads as a timestamp and can't write back, or an Arrow type the value
hash doesn't cover (unions and run-end encoded arrays, which the Parquet reader doesn't
produce).

**Settings mirror the inputs.** A row group re-encoded one to one is written with its source
row group's settings, column by column, read from the source chunk's metadata (a resized row
group's are merged from its sources', see "Metadata"):
- **dictionary** or not: on if the chunk has a dictionary page or dictionary-encoded data pages.
  The writer falls back from a full dictionary by itself, as the source's writer did;
- **data page encoding** (e.g. `DELTA_BYTE_ARRAY`, `DELTA_BINARY_PACKED`, `BYTE_STREAM_SPLIT`):
  the one non-dictionary encoding the data pages use, from the chunk's page encoding statistics
  or, without them, from its encodings less the levels' (`RLE`, `BIT_PACKED`) and, with a
  dictionary, the dictionary page's `PLAIN`. With none, several, or one the writer can't write
  for the column's type, the writer's default for the writer version applies;
- **statistics level**: page-level with a column index, chunk-level with chunk statistics only,
  none otherwise;
- **offset index**: kept exactly where the source chunk had one (the writer builds one, and a
  chunk whose source had none drops it);
- **writer version** (data page v1 or v2, and v2's default fallback encodings): v2 if every
  source file's version is 2;
- **codec**: `--compression`'s, or without it the chunk's own (see "Options");
- **`sorting_columns`**: the order in force, on every row group, staging and output alike.

Everything else is arrow-rs's default: page size (1 MiB), dictionary page size (1 MiB), page row
count (20,000), statistics truncation (64 bytes), write batch size. Copied and re-encoded row
groups then look alike. Tuning beyond the inputs (other encodings, page sizes) is later work,
to be driven by measurements.

## Metadata

The tool never invents a feature the inputs didn't have, and never silently drops one they
did.

- **Per chunk** (statistics, page index, bloom filter, size statistics), each output chunk
  carries its source's features:
  - A byte-copied chunk takes them verbatim, its page encoding statistics included (read in
    full, not as arrow-rs's default mask, which `append_column` would drop; `findings.md`).
    `append_column` shifts the offsets. Its bloom filter is parsed from the source and written
    again after its row group: the same header fields and bitset, at a new offset.
  - A chunk re-encoded one to one (a codec change) has the same values. Its bloom filter is
    copied as is: the writer builds none, and pass 1 reads the source chunk's filter and sets it
    on the chunk's `ColumnCloseResult` (`ArrowColumnChunk::close_mut`) before appending it to
    the staging row group, so it is written after that row group like a copied one's; pass 2
    then copies it from staging. The writer rebuilds its statistics, page encoding statistics
    and page index, at the source's levels (see "Settings mirror the inputs").
  - A resized chunk gets a feature only if **all** of its source chunks (those it holds rows
    of) had it, and it is computed fresh: statistics (chunk level), a column index (page
    level), an offset index and a bloom filter are written by the writer from the values, and
    each row group drops those that not all of its own sources had. Dictionary encoding and
    the data page encoding must be chosen before any row is written, so they are decided for
    the whole decode run: a dictionary only if every source chunk of the column in the run has
    one, an encoding only if all name the same one (else the writer's default). The codec is
    the one the run's chunks share (see "Options"), or `--compression`'s.
  - **A resized chunk's bloom filter** is built by arrow-rs's writer from the values written
    (xxHash64 of the plain encoding, from the dictionary for dictionary-encoded pages). Its
    bitset is sized from the sources' bitsets (their headers' `numBytes`): the sum, over the row
    group's sources, of each source filter's bitset times the share of that source's rows the
    row group holds (all of it when merging), rounded up to a power of two between 32 bytes and
    128 MiB as arrow-rs rounds, so bits per value stay about the inputs'. The writer starts the
    filter at the largest such size in the run (the sum over the run), and, as arrow-rs's
    writer does, folds it (`Sbbf::fold_to_target_fpp`) while its estimated false-positive
    probability stays at most 10⁻¹², which only a filter its values fill very sparsely allows;
    the result is then folded (`Sbbf::union`) to the sources' size if it is larger. A filter is
    therefore never larger than its sources' share, and smaller only where that share is
    nearly empty. With `--bloom-ndv N` and/or `--bloom-fpp P`, the filter is arrow-rs's for
    them instead: sized for N distinct values (default: the column's values in the decode run,
    which no row group exceeds) at probability P (default arrow-rs's 0.05), then folded while
    its estimated probability stays within P. The overrides apply only to resized chunks; a
    chunk re-encoded one to one carries its source's filter.
  - Mixed inputs, where some chunks of a column have a feature and others don't, give mixed
    outputs: copied and one-to-one chunks keep their source's features, and a resized chunk
    holding rows of both lacks it. That is valid Parquet.
- **Per row group:** `sorting_columns` is the order in force (see "Declared sort order"). Set
  it through `WriterProperties::set_sorting_columns`: arrow-rs stamps the properties' value on
  every row group it closes, so default properties would erase it. arrow-rs also computes
  `total_byte_size` itself, as the sum of the chunks' `total_uncompressed_size`
  (`findings.md`). That equals the source's for sources written by arrow-rs, the first
  workload's writer; a writer that computes it otherwise gets the sum in the outputs.
- **Per file:**
  - key-value metadata is copied verbatim, the first input's entries in its order.
    `ARROW:schema` matters most: without it, Arrow readers fall back to default types, e.g.
    `Utf8` for `string_view`. The writer is a plain `SerializedFileWriter`, which adds no entry
    of its own (`ArrowWriter` would write its own `ARROW:schema`);
  - the column orders are the inputs'. arrow-rs derives every output's column orders from the
    schema (`ColumnOrder::column_order_for_type`) and has no way to write others, so `plan` and
    `write` refuse inputs (exit 3) whose column orders differ from those, including inputs that
    declare none, whenever an output is rewritten: their statistics would then be read in an
    order they may not follow. Inputs written by arrow-rs always match;
  - the writer version is `PARQUET_2_0` if every input's is;
  - `path_in_schema` is still written (arrow-rs's default; some readers require it);
  - `created_by` is `parquet-resize version <version>`, in the `<application> version
    <version>` form readers parse: parquet-java ignores binary statistics in files whose
    `created_by` it can't parse (`CorruptStatistics.shouldIgnoreStatistics`);
  - the inputs' writers are recorded in the key-value entry `parquet-resize.source_created_by`,
    a JSON array of strings: every writer the inputs' own such entries list, then each input's
    `created_by`, distinct, in input order. This tool's own `created_by` is not listed, since
    an input it wrote records its sources already, so a rerun over its outputs records the
    same writers. The entry replaces the first input's in place, or comes last. With nothing
    to record there is no entry. Every rewritten output of a run carries the same value; kept
    files keep their own metadata, with or without the entry.
  - Arrow readers expose every key-value entry but `ARROW:schema` as schema metadata, so the
    entry shows there. DataFusion clears schema metadata before merging file schemas by
    default; with that off, files with different values for one key fail to merge
    (`findings.md`). Within one run's rewritten outputs the value never differs; a file kept
    from an earlier run may carry another.

## Memory and threads

Production for the first workload is an 8 GiB container on a node with an HDD.

- **Limits.** The tool reads its memory limit from the cgroup (v2, then v1) or
  `/proc/meminfo`, and its CPU quota from the cgroup. Both are ported from pgdt's discovery code
  into this repo, and are tested against fixture directory trees in the same way.
  `--memory-limit` and `--threads` override them. A budget is derived from the memory limit.
  With no cgroup limit, the limit is half of `MemAvailable`, and the budget is all of it. For a
  cgroup limit or `--memory-limit`, the budget is the smaller of the limit less 384 MiB and 80%
  of the limit less 256 MiB (pgdt's reserve and margin), about 6.15 GiB of 8 GiB. That leaves
  room for what the budget doesn't count (the binary, thread stacks, the allocator's retained
  memory, footers, the copy buffer) below the point where the cgroup kills.
- **Copying** (pass 2, kept files) streams through a fixed buffer, and never holds a chunk or a
  page. A chunk is read through a 1 MiB buffer and `io::copy`'s own 8 KiB one, and written
  through a 1 MiB `BufWriter` (`findings.md`). What a copy holds besides is metadata: the
  source's footer and page index, one row group's bloom filters until they are written after
  it, and the output's footer as it grows.
- **Decoding** reads one page whole, and nothing avoids that. A page costs about 2–3 × its
  uncompressed size: the compressed bytes, the decompressed bytes, and the Arrow array
  (`findings.md`). Before writing anything, `write` refuses the run (exit 3) if any page to be
  decoded, × 3, exceeds the budget, naming the input, row group, column and size.
  - **The page bound.** A footer bounds a chunk's pages only by the chunk's
    `total_uncompressed_size` (exact, give or take headers and a dictionary page, for a chunk
    of one page), and the offset index records only compressed page sizes; for data that
    compresses 1000×, those bound nothing (`findings.md`). So each chunk's bound is its
    `total_uncompressed_size`, unless that is too loose for the budget: unless that × 3
    exceeds the budget (the run could be refused for a page it doesn't have), or a decode run
    with that as its largest page could not have a full batch where a small page would leave
    room for one (`5 × size + n·H + 4 × 64 MiB` exceeds the budget with every codec state at
    its level's largest, and `n·H + 4 × 64 MiB` doesn't with every one at its smallest; codec
    states with the chunk's output codec; see below). The batch would otherwise be cut
    for a page the chunk doesn't have, and the outputs' bytes would depend on the memory limit:
    under a 4 GiB limit, a 717 MB chunk whose largest page is 415 MB got one-row batches and
    one thread, where that page leaves a 15 MB batch and 8 threads (`findings.md`). Then
    its page headers are read, in file order, while its input is open for its footer (each
    header is a few bytes at a page's start, and the walk skips each page's compressed bytes to
    the next header; no data page is read), and its bound is the largest
    `uncompressed_page_size` among them, dictionary page included. That is sound, costs nothing
    for ordinary chunks, and reads headers only for the few chunks large against the budget,
    moving forward through each one (on an HDD, a short seek per page). `plan` does the same,
    with the budget it reports, and the manifest's `max_page_uncompressed` is that bound, as is
    what the page check above refuses.
  - **A run's pages.** Pass 1 plans a decode run's memory by its exact pages instead, once it
    has read the run's bytes into memory (see "Threads"): it walks the page headers of every
    chunk of the run there, as above but in memory (linear in the pages, and no I/O), and each
    chunk's largest page is the largest `uncompressed_page_size` among them, dictionary page
    included. That is what decoding holds. A chunk's bound is its `total_uncompressed_size`
    wherever its headers weren't read for planning, and arrow-rs cuts pages at 1 MiB, so for
    ordinary data the exact page is a small fraction of the bound, and with `5P` in a run's
    plan, the bounds alone would let far fewer runs be staged at once. A run staged alone
    without being read into memory first is planned by its bounds; the bound's own rule above
    keeps those from cutting its batch where its pages wouldn't.
- **Decode batches** are sized in bytes: a row group's rows per batch are the batch target `S`
  (below) over its decoded bytes per row, at least one row and at most the row group. A chunk's
  decoded bytes are estimated as its values × their Arrow width (16 for a byte array's offset
  or view) plus its byte-array values' bytes where size statistics give them, and at least its
  `total_uncompressed_size`. Where pages end depends on where the writer's input batches end
  (`findings.md`), so `S` is a constant, 64 MiB, cut down only when the budget can't hold it:
  outputs are then the same whatever the memory limit, as long as its budget holds full batches.
- **Encoding** uses a spilling `PageStore` in `--staging-dir`, so the writer doesn't hold a row
  group's pages in memory (`findings.md`). Each column chunk's store keeps up to 256 KiB of
  finished pages and appends the rest to its own file, unnamed (`O_TMPFILE`, or a name removed
  at once where the filesystem lacks it), created on the first spill, so nothing is left
  behind however the run ends; the pages are read back one at a time when the row group is
  written to staging. arrow-rs cuts a byte-array page once it reaches the page size, splitting
  its input to do so, so a page of large values holds at most about two of them
  (`findings.md`).
- **Threads.** Pass 1 stages up to `W` decode runs at once, `W` being `--threads` or the CPU
  quota, each on a worker thread of its own. One column can hold nearly all of a row's bytes
  (`findings.md`, "Pass 1 in parallel"), so columns alone leave the other cores idle;
  runs are what pgdt's parallel row-group writers parallelize too. The reader thread (see
  "Re-encoding") admits runs in data order, each in two steps, since a run's exact pages, which
  plan its memory (below), are known only once its bytes are read:
  1. it waits until a worker is free and the least the run can be planned to hold, plus its
     compressed bytes, fits within the budget beside what the runs in flight were admitted
     with; then it reads the run's bytes into memory. The least is what holds whatever the
     run's pages: its writers with every page empty (`n·H` with no page), its bloom filters
     (`B`), and the batch and threads it is planned with by its pages' bounds (`2S + T·2 MiB`),
     which smaller pages only raise. Its column chunks' bytes are known from the footers read
     at the start; the bloom filters a codec change carries are measured from the input's
     footer once it is opened, and if they make the run no longer fit, the reader waits again,
     with the input open, before reading it;
  2. it walks the page headers of the run's chunks in those bytes (see "The page bound"),
     plans the run's memory with its exact largest pages, and waits again, holding the bytes,
     until that planned memory plus the bytes fits beside the runs in flight.

  Both steps count the bytes against the budget from before they are read, and every wait ends
  once no other run is in flight, if not before: runs in flight only finish while the reader
  waits, so it can't wait forever. A run whose bytes don't fit beside the least it can be
  planned to hold, even alone, waits until no other run is in flight and is staged alone,
  read from its input as it is decoded, planned by its pages' bounds: walking its headers in
  the file would read it twice over. One whose bytes fit there but not, once read, beside its
  exact plan drops them, waits likewise, and is staged alone the same way, planned by its
  exact pages, which it already has; it reads its input again to do so. A run holds what it
  was admitted with, its planned memory and its bytes, until it is staged and checked, and
  progress reports that plan. Within a run,
  columns are encoded in parallel too (the public `ArrowColumnWriter` API): each batch's leaf
  columns, and its top-level columns for the value hash, are tasks that up to T scoped threads
  take in turn; closing a row group's column writers is parallel too.
  Each column's writer sees its values in the same order whatever T, W or the runs beside it, so
  the bytes written don't depend on them. Threads across runs may exceed the CPU quota; the
  quota then throttles them, which costs no more than the work. Inputs are read by the reader
  alone, in order. Each worker sends what it staged back to the reader, which reports runs in
  the order they finish. The first run to fail (or the reader, admitting one) stops the others:
  they check the same flag a signal sets, at every batch and page, and the reader admits no
  more. The error reported is that of the earliest run, in data order, that failed for a reason
  of its own, a signal included, not of one that stopped because another failed; a worker's
  panic is re-raised once every run has stopped. Staging files are created, and tracked, by the
  reader before a worker writes to them, so however pass 1 ends none is left. Workers write
  their staging and spill files at once, so writes to `--staging-dir` interleave; pass 2 runs
  on one thread, and writes outputs in order. For each decode run, with `P` its largest page
  (exact, or its pages' bound for a run staged alone without being read; see "The page
  bound") and `n` the leaf columns:
  - decoding holds `3P`, and the encoder of that page's column may hold its value again,
    encoded and compressed: `2P` more;
  - each leaf column's writer holds, for its row group, a page being filled, a dictionary, its
    spill buffer and its codec's state: `H_c = 1 MiB + 1 MiB + 256 KiB + codec_c`, summed
    over the columns (`Σ H_c`, written `n·H` below). zstd sizes a context for the source it
    compresses, grows it when a source needs more, and keeps it for the writer's life. So
    `codec_c` is the largest context zstd sizes, at the output level, for a page of at most
    the largest page column `c`'s writer can compress (zstd's parameters for sources up to 16,
    128 and 256 KiB are their own, and can need more than a larger source's). arrow-rs checks
    a page against its limit (1 MiB, data page or dictionary) after each mini-batch
    (`findings.md`), so that largest page is the smaller of:
    - the limit, plus one mini-batch, plus one value (arrow-rs exempts a `DELTA_BYTE_ARRAY`
      page's first value from the limit). A fixed-width type's mini-batch of up to 20,000
      values is written unsplit while 20,000 values fit the limit; any other is split by its
      values' sizes into windows of at most twice the values that fit, so at most twice the
      limit and two values. A value is at most its width, or, for a byte array, the column's
      largest page in the run (exact, or its bound, as `P` is);
    - the column's values in one output row group (a source row group's for a codec change,
      the run's for a resize run): 9/8 of their plain size, plus 9 bytes a value where
      `DELTA_BYTE_ARRAY` may be written, where the footers bound the plain size (a fixed-width
      type always, a byte array with size statistics);

    plus, in data pages v1, the page's levels, which are compressed with its values. A page cut
    at its limit is over 1 MiB, and zstd sizes a source over a power of two as the next one: at
    level 15 a column of narrow fixed-width values gets 32.5 MiB, a byte-array column 64.5 MiB
    (the level's full parameters, for any page over 2 MiB), and 16.5 MiB or less only a column
    whose output row group holds less than about 1 MiB of it. brotli is taken as 64 MiB, the
    others as 1 MiB;
  - a resize run's writers build bloom filters at their starting size (see "Metadata"), and
    folding one makes a copy: `B`, twice their sum;
  - what is left, `R = budget − 5P − n·H − B`, goes first to the batch,
    `S = min(64 MiB, R / 4)`, which counts twice (the Arrow arrays, and the levels computed from
    them);
  - and the rest to threads, each holding a page assembled and its compressed copy:
    `T = clamp((R − 2S) / 2 MiB, 1, --threads or the CPU quota)`.

  A run's planned memory is `5P + n·H + B + 2S + T·2 MiB`, and admission counts it plus the
  run's compressed bytes. `S` and `T` are computed against the whole budget, never the share
  the runs in flight leave, so a run's batches, and with them its bytes, are the same however
  many runs are staged beside it. A run's exact pages are no larger than their bounds, so
  planned by them it has at least the batch its bounds give it; where the budget holds a full
  batch for its pages, it has one whichever way it is planned, and its bytes don't depend on
  the memory limit. The codec states don't depend on T; the threads themselves cost little.
- **Footers** are small: 1.7 MB for a month of 879 row groups (`findings.md`). Planning keeps
  only what it needs per row group (sizes, sort-column statistics, and per chunk its codec,
  page bound and writer settings). Each input's full footer and page index is read again when
  that input is decoded or copied. Keep at most one input open at a
  time; months have up to ~115 inputs.
- **Free space.** At the start, the tool estimates the space it needs and refuses (exit 5) if
  `--out-dir` or `--staging-dir` falls short: in `--out-dir`, the rewritten outputs' estimated
  sizes (see "Planning", step 5) plus the kept files on another filesystem, which are copied;
  in `--staging-dir`, what is staged, estimated as the re-encoded row groups' compressed sizes
  (their uncompressed sizes for an uncompressed output), plus the largest of them again for the
  spill files. Free space is `statvfs`'s blocks available to an unprivileged process. Needs of
  two directories on one filesystem add up. After pass 1, `--out-dir` is checked again against
  the plan over exact sizes, and so are the output names, whose count may have changed.

## Writing

Pass 2 builds each output with `SerializedRowGroupWriter::append_column(reader,
ColumnCloseResult)`. It streams a chunk's bytes from `reader.get_read(offset)` through
`io::copy`, rewrites the dictionary and data page offsets, and shifts the offset index's page
locations (`file/writer.rs`). arrow-rs's `parquet-concat` (`src/bin/parquet-concat.rs`) builds
the `ColumnCloseResult` from a source footer, with its column index, offset index and bloom
filter. It is the starting point, but it writes with default `WriterProperties`, which loses the
metadata above, and it drops a bloom filter it can't read, where this tool refuses the input.

- **Sources.** A unit is copied from a row group of an input, or of a staging file once pass 1
  has written one. A staging file is removed as soon as the output holding its last row group
  is written and verified. Outputs are written in order, and their units in order, so inputs
  are read in order. At most one source is open at a time, with its footer (page encoding
  statistics in full) and page index, read again when the copy reaches it: with
  `PageIndexPolicy::Required` when its planning summary (or, for a staging file, what pass 1
  wrote) showed an offset index on every chunk, so a page index gone missing fails the read, and
  `Optional` otherwise. A source whose size, row-group count or row counts differ from what was planned
  has changed since, and refuses the run (exit 3).
- **Hashing.** The reader handed to `append_column` hashes (xxh3, 64-bit) exactly the bytes it
  returns, so each chunk is hashed as it is copied, and read once.

**Files on disk.**
- Before anything is written, refuse (exit 2) if any output's final name, or its temp name
  `.<name>.tmp`, exists in `--out-dir`: a final name is never replaced, and a temp name is
  either another run's or left by a run that was killed, which the caller removes. Temp files
  are created exclusively (`O_EXCL`), so a race loses rather than overwrites.
- Each rewritten output is written through a `BufWriter` to its temp name, then fsynced and
  verified, before the next output is started.
- Each kept file is **hard-linked** to its temp name, following a symlinked input to its file.
  Where a hard link isn't possible (another filesystem, another mount of the same one, as a
  container's read-only input mount is, or one without hard links), the fallback is a reflink
  copy (`FICLONE`), then a byte copy, hashed as it is read, and fsynced.
  The input is never moved or modified.
- When every output has been written and verified, each is renamed to its final name in
  order, with `RENAME_NOREPLACE` so a file that appeared under the name meanwhile is never
  replaced, and the directory is fsynced. Renaming is all or nothing: until the last output is
  verified, none has a final name. If a rename or the directory fsync fails, the renames
  already done are undone (renamed back, or removed if that fails too).
- On an error or a signal, the tool stops at the next chunk boundary (a long copy within one
  buffer; in pass 1, at the next batch, or within an encoder at its next page), removes every
  temp and staging file, and exits with the codes above. SIGINT and
  SIGTERM set a flag the run checks; a second signal while the first is handled exits at once
  with the same code, without cleaning up. The handlers are installed as the run starts, in
  `plan` too, so a signal at any point exits 130 or 143; one that arrives while footers are
  read takes effect once they all are.

## Verifying

Every output byte is checked against either its source bytes or its source values, before
anything is renamed.

- **Copied chunks.** Hash every chunk's bytes (xxh3, streaming) while copying. Then reopen the
  output, parse its footer and page index, and re-hash each chunk at the offsets the new footer
  gives. Every hash must match its source. This catches offset bugs, the most likely way for
  this tool to corrupt data.
- **Re-encoded data.** Pass 1 computes an order-sensitive hash of the decoded values (Arrow
  arrays: values and nulls, not bytes) of each decode run as it decodes the input. Once the
  staging file is written, it decodes it again, in batches of its own, and hashes it the same
  way. The two must match, with the same row count, or the run fails (exit 4). The hash doesn't
  depend on where batches or row groups begin, so it covers re-cut row groups too. Each staged
  row group must also have the rows planned and declare the order in force in
  `sorting_columns`, and, with an order in force, have statistics on the first sort column, and
  within a resize run each boundary must be a strict increase of it by those statistics (exit 4
  otherwise). Pass 2's copies from staging are then covered by chunk hashes. The hash's
  canonical form:
  - each top-level column is a tree of nodes following its type: a list, large list, list view
    or map has one child (a map's is its entries struct), a fixed-size list one, a struct one
    per field, and a dictionary is replaced by its value type (the values its keys reference
    are hashed, never the keys);
  - each node has three byte streams, each hashed (xxh3) as it grows: **validity**, one byte
    per row the node is given (1 valid, 0 null); **sizes**, for each valid value of a
    variable-size type, its length as a little-endian `u64` (bytes for strings and binaries of
    any offset width or view layout, elements for lists); **data**, for each valid value of a
    leaf type, its bytes: fixed-width values in their little-endian Arrow layout (floats bit
    for bit), booleans one byte (0 or 1), strings and binaries their bytes, fixed-size
    binaries their bytes;
  - a top-level node is given every row; a struct's fields the rows where it is valid; a list's
    child the elements of its valid lists, in order. Nothing under a null is hashed;
  - a column's digest is xxh3 over its nodes in pre-order, each node's three streams as (hash,
    length) pairs; the run's is xxh3 over its row count and its columns' digests in schema
    order.

  Each stream is a concatenation in row order, so the hash doesn't depend on where batches
  begin or end, or on a string's layout (`Utf8` and `Utf8View` hash alike); and the streams
  together determine every value and null, so a changed value, a moved null or a swapped pair of
  distinct rows changes it.
- **Kept files.** A hard link or reflink is the same bytes: a hard link is checked to be the
  input's inode, a reflink to have its size. A byte-copy fallback is hashed like any copy, and
  re-hashed in full.
- **Per output**, as soon as it is written:
  - the size is what was written, and the footer and page index parse;
  - the schema, `created_by`, key-value metadata, writer version and column orders are the
    ones intended (see "Metadata");
  - rows equal the sum of the source row groups' rows, and the row-group count matches;
  - a copied row group's `num_rows` equals its source's, its `total_byte_size` is the sum of its
    source chunks' `total_uncompressed_size` (see "Metadata"), and it declares the
    `sorting_columns` planned;
  - each copied chunk's codec, encodings, sizes, value count, statistics, page encoding
    statistics and size statistics equal its source's (an input's chunk, or a staging file's); its dictionary and data page offsets
    are its source's shifted by where it now starts; it has a bloom filter exactly when its
    source had one;
  - its column index equals its source's, or both are absent; its offset index is its source's
    with every page offset shifted, or both are absent, and the first page offset equals the
    chunk's dictionary or data page offset.
- **Across outputs**, kept ones included, with an order in force: the max of the first sort
  column in file k < its min in file k+1. A rewritten output's bounds come from its own footer's
  statistics; a kept file's from its input's.

Verification reads each output once, through a fixed buffer, and does constant work per chunk,
so it stays linear in the row-group count. A failure is exit 4.

## Manifest

JSON. `plan` and `write` print the same shape. `plan` marks every size it estimated.

```json
{
  "settings": {
    "file_target": 157286400, "file_min": 134217728, "file_max": 536870912,
    "compression": "zstd(15)", "recompress": "always", "row_group_resizing": null,
    "sort_columns": ["timestamp", "id"],
    "memory_limit": 8589934592, "memory_limit_source": "cgroup v2", "memory_budget": 0,
    "threads": 8
  },
  "inputs": [{"path": "…", "bytes": 0, "rows": 0, "row_groups": 0, "kept": false}],
  "outputs": [{
    "name": "datanommer-messages-2022-07-data0001.parquet",
    "how": "rewritten",
    "bytes": 0,
    "estimated": false,
    "rows": 0,
    "row_groups": 0,
    "max_row_group_uncompressed": 0,
    "max_page_uncompressed": 0,
    "sort_min": "2022-07-01T00:00:03.123456",
    "sort_max": "…",
    "sources": [{"input": 0, "row_groups": [0, 1], "mode": "copied"},
                {"input": 1, "row_groups": [0], "mode": "reencoded", "staging": "…"}]
  }],
  "warnings": [{"kind": "row_group_over_max", "input": 3, "row_group": 7, "detail": "…"}]
}
```

- Keys appear in the order shown, pretty-printed, so the same plan prints the same bytes.
  `input` and `output` are 0-based indices into `inputs` and `outputs`; `row_groups` in
  `inputs` and `outputs` counts row groups, empty ones included for a kept file.
- `settings`: `compression` and `recompress` are null without `--compression`;
  `row_group_resizing` is `{"target", "min", "max"}`, or null with resizing off;
  `sort_columns` is the order in force as `--sort-column` takes it (`path` or `path:desc`), or
  null with none; `memory_limit_source` is `--memory-limit`, `cgroup v2`, `cgroup v1` or
  `/proc/meminfo`.
- `name` is null in `plan` without `--name`.
- `how` is `rewritten`, or, for a kept file, `hardlink`, `reflink` or `copy`. In `plan`, which
  can't know yet how a kept file will be placed (that depends on the output's filesystem), a
  kept file's `how` is `kept`. In `write`, every output's `bytes` is its file's size, and
  `estimated` is false.
- `estimated` is true when any of the output's figures is an estimate. A kept file's are exact.
  In `plan`, a rewritten output's `bytes` is always an estimate (see "Planning", step 5). Where
  it holds re-encoded row groups, `plan` also estimates its `row_groups`,
  `max_row_group_uncompressed`, `sort_min`/`sort_max` (as the bounds of their source row
  groups), and, where resizing splits a run across outputs, its `rows` and `sources`. `write`
  reports exact figures.
- `max_page_uncompressed` is the largest page bound (see "Memory and threads") among the
  chunks of its copied row groups and of the source row groups its re-encoded ones are decoded
  from: a chunk's `total_uncompressed_size`, or, where that is too loose for the budget, its
  largest page from its page headers. A chunk's size is exact, give or take headers and a
  dictionary page, for a chunk of one page, and an upper bound otherwise: the offset index
  records only compressed page sizes.
- `sources` lists, in order, the row groups of each input an output holds, with `mode`
  `copied`, `reencoded`, or `kept` (the whole file, as is). A source row group that resizing
  splits across outputs is listed in each. `staging` names the staging file of re-encoded row
  groups once `write` has staged them (it is removed by the time the manifest is printed), and
  is absent otherwise.
- `sort_min`/`sort_max` cover the first sort column, from row-group statistics, and are present
  only with an order in force. Values render by their logical type: integers as integers,
  timestamps as ISO-8601 at their unit's precision (with no zone unless `isAdjustedToUTC`,
  then `Z`), strings as strings. Dates render as `YYYY-MM-DD`, times as `HH:MM:SS` with the
  unit's fraction, decimals as decimal strings at their scale, UUIDs in their usual form, other
  binary as `0x` hex, floats as JSON numbers, booleans as JSON booleans. Legacy
  `TIMESTAMP_*`/`TIME_*` converted types are UTC-adjusted, and INT96 renders as a timestamp in
  nanoseconds.
- `warnings` have a `kind`, the `input`, `row_group` and `output` concerned where there is one,
  and a `detail` in words. `row_group_over_max` is a row group over `--row-group-max` that holds
  a single row: an input's, which is copied, or one resizing wrote. `resized_row_group_over_max`
  is a row group resizing wrote over `--row-group-max` with several rows: a tie in the first
  sort column held it open past its aim (or, rarely, its rows measured smaller than the writer
  counted them); `input` and `row_group` name its first source. Both of resizing's are known
  only to `write`. `output_over_max` is an output over `--file-max`, and says why: a single row
  group larger than the maximum (naming it), no eligible cut inside it, or cuts that would
  leave outputs further from the target or below the floor. Warnings also go to stderr.

## The datanommer workload: things that will bite

1. **Giant values.** Single values reach ~450 MB (2022-07-22) and 278 MB (2025-05-14), and rows
   reach 3.3 MB (2026-10). A value is one page, so pages are hundreds of MB. One row group can
   be 202 MiB compressed (2025-05-14, 3,224 rows). Copying must stream. Decoding must budget for
   a whole page (see "Memory and threads").
2. **Compressibility varies ~1000×.** A dense stretch's row group can be 2.4 GiB uncompressed
   and a few MiB compressed. Size files by compressed bytes only, and size row groups by
   uncompressed bytes only.
3. **Row groups of every size.** Dense segments have as few as 79 rows per row group
   (2026-10-03), so a 150 MiB file may hold hundreds or thousands of row groups. The footer and
   page index grow with them. Planning and verification stay linear in the row-group count, and
   footer bytes count in reported sizes.
4. **Row groups larger than the target** exist. Without resizing they can't be split, and they
   must neither fail the run nor strand small files (see "The objective").
5. **Equal sort values at row-group boundaries** are common. Never cut there.
6. **Association tables** (`users_messages`, `packages_messages`) have three `int32`/`timestamp`
   columns, and a month is one row group of up to ~4 M rows, a few MiB. They are usually one
   input and one output.
7. **Two machines.** Development is on an SSD with 24 cores. Production is a cluster node with
   an HDD and an 8 GiB pod.

## Building and shipping

- Every tool is pinned exactly in `mise.toml`, including Rust with its components. There is no
  `rust-toolchain.toml`.
- The release links **glibc** dynamically, as pgdt's does. There is no musl build. It is built
  inside a Debian image pinned by digest, so its glibc version is fixed. The release binary needs
  a glibc at least that new. The container image brings its own.
- mimalloc is the global allocator, as in pgdt. glibc's per-thread arenas can hold freed memory
  the budget doesn't see, and column-parallel encoding allocates from many threads.
- The repo is `github.com/mwinters0/parquet-resize`, under Apache-2.0. There is **no CI on
  push**: GitHub Actions runs only to release. Every action is pinned by commit.
- **Two targets**, `x86_64-unknown-linux-gnu` and `aarch64-unknown-linux-gnu`, each built
  natively on a runner of its own architecture (`ubuntu-24.04`, `ubuntu-24.04-arm`).
- **Build first, tag second**, as pgdt releases:
  1. The maintainer dispatches `release-build` for one pushed commit (`gh workflow run
     release-build -f ref=<full SHA>`). It refuses a ref that is not a full commit id, and a
     version a Release (draft or published) already carries. It then builds each target's
     archive, runs it, runs the suite (the release script's tests, `cargo fmt --check`, `cargo
     clippy --all-targets -- -D warnings`, `cargo doc --no-deps` with warnings denied, `cargo
     nextest run`) on both architectures with the Rust and nextest `mise.toml` pins, and leaves
     a **draft** Release `v<Cargo.toml's version>` of the two archives and `SHA256SUMS`.
  2. The maintainer pushes an **annotated** tag `v<version>` on that commit. Its message is the
     Release's text. `release-publish` refuses a tag that is lightweight or has an empty
     message, names another version than its commit's `Cargo.toml`, or has no draft built from
     its commit holding exactly the release's assets. It assembles the container image from
     the draft's archives, pushes it untagged, checks that each architecture's binary in it is
     its archive's byte for byte and runs, tags it `<version>`, `<major>.<minor>` and `latest`,
     and last publishes the draft.

  Nothing is announced before its binaries exist: a pushed tag is a feed entry at once. The
  repository has **immutable releases** on: a published release's assets and tag can't
  change, and GitHub attests each asset (`gh release verify-asset v<version> <file>`). A
  mistake is a new version.
- **The workflows hold no logic.** Every step is one line of `release/release.py` (standard
  library Python, ported from pgdt's release scripts), but the one lifting Ubuntu's AppArmor
  restriction for the full-disk tests. `release/test_release.py` holds the workflows to the
  script's command line, and tests the archive and every check against a fake GitHub.
- **The build**: `release/release.py build` runs `release/Containerfile`. Its build stage is
  `debian:trixie-slim` pinned by digest (a multi-architecture index), with apt reading the
  snapshot that image records (so gcc and the crt objects are that day's), and the Rust
  `mise.toml` pins, installed by Debian's `rustup`. Outputs, under `dist/`:
  `parquet-resize-v<version>-<target>/` (the binary and `LICENSE`) and the same as a `.tar.xz`
  (one top-level directory, names sorted, owner root, every mtime the commit's), which mise's
  `github:` backend installs from the Release. The smoke run unpacks the archive and runs the
  binary in the Debian image, and it must print `parquet-resize <version>`.
- **The image**, `ghcr.io/mwinters0/parquet-resize`, is an index of `linux/amd64` and
  `linux/arm64`, each the archive's files on `gcr.io/distroless/cc-debian13` pinned by digest
  (`release/container/Containerfile`), which callers pin by digest. It is copied from the
  archives, never compiled, so one runner builds both platforms without emulation, and its
  binaries are the release's. Its base must be the build image's Debian release (the script
  refuses another); both carry glibc 2.41 (`findings.md`). Root by default; callers pass
  `--user`. The first push (v0.1.0) made the package public, linked to this public repository.
- **Locally**, `mise run release-build` builds, archives and runs this host's target under
  rootless podman, and `mise run release-rehearse` runs the suite, that, and the image built
  from the archive and run. The `/release` skill (`.claude/skills/release/`) prepares a release:
  checks, the version bump, the rehearsal, and the commands the maintainer runs.

## Testing

1. **Rust unit and property tests.** Fixtures are built in the tests with the `parquet` crate:
   chosen row-group sizes, `sorting_columns`, a `string_view` `ARROW:schema`, ties at
   boundaries, nested types, empty row groups, nulls, bloom filters, and giant values scaled
   down. Property tests (`proptest`) cover the planner and the value-hash round trip. There are
   no committed binary fixtures and no Python.
2. **Failure cases**, in Rust, through the built binary (`tests/failures.rs`): out-of-order
   inputs, a schema mismatch, a missing statistic, nulls in a sort column, an existing output
   or temp name, a run interrupted by a real SIGINT or SIGTERM (while footers are read, in pass
   1 and in pass 2, and a second signal), and a full disk, both refused by the free-space check
   and filling while pass 1 or pass 2 writes. Each must exit with its code, leave no file under
   a final name and no temp or staging file (but after a second signal), and leave the inputs'
   bytes and mtimes as they were.
   - **The full disk** is a small tmpfs mounted rootless, in a user and mount namespace
     (`unshare -rm`). Where unprivileged user namespaces aren't allowed, those tests are skipped
     with a message, unless `PARQUET_RESIZE_REQUIRE_TMPFS` is set, as CI sets it (CI lifts
     Ubuntu's AppArmor restriction on them first).
   - **Test hooks.** Debug builds, and only they (`cfg(debug_assertions)`), read
     `PARQUET_RESIZE_TEST_HOOKS` (`src/test_hooks.rs`): pause at a named stage until a signal
     or a resume file, so a signal or a full disk arrives at a known point; skip the hard link
     or the reflink for kept files, so each fallback runs; two faults (staged row groups
     without `sorting_columns`, resize cuts inside ties) that pass 1's verification must catch
     (exit 4); a failure or a panic injected into chosen decode runs; and a report of the
     most decode runs in flight at once. A release build contains none of them, nor the
     variable's name. Tests that need them are ignored under `--release`.
   - **Decode runs at once** (`tests/parallel.rs`), through the built binary: runs held in
     flight together write the bytes one run at a time writes; a budget that holds one run
     admits one at a time, with the same plans and bytes; runs whose chunks' sizes would admit
     one at a time are admitted two at a time by their exact pages; a run that fails while
     others are in flight is the error reported (the earliest in data order, when two do); and
     a panic or a signal stops every run in flight. Each leaves nothing behind.
3. **Acceptance on real data.** A `uv` script (`acceptance/run.py`, PEP 723: Python, pyarrow
   and duckdb pinned) runs the tool inside a memory-limited container, through this repo's own
   wrapper, a reduced copy of the pipeline's. It runs over a reflink copy of the pipeline's
   daily export, never its live output or the reference export (paths in `CLAUDE.local.md`).
   It is run by hand or as a `mise` task (`mise run acceptance -- …`), never in CI. Paths come
   as arguments or environment, never from the repo.
   - **The wrapper**, `bin/contained` (with `bin/inner.sh` inside), runs a binary in rootless
     podman with 8 GiB of memory (swap included), 8 CPUs, no network, the inputs mounted
     read-only and the output and staging directories read-write, each at its own path, in
     `release/Containerfile`'s Debian image, so the release binary finds the glibc it was built
     against. It reports wall time, the most anon memory a once-a-second sample saw, the
     cgroup's `memory.peak` (which counts page cache, so a long read takes it to the limit), its
     OOM kills, and the CPU-seconds it used.
   - The script runs the release binary that `mise run release-build` leaves in `dist/` (or
     `--binary`). Each run writes into a fresh directory of its own under `--scratch`, which
     must lie outside the trees it reads, named for the table, month and source, plus `--tag`
     if given, which also names its container, so runs of one month with other options can
     share `--scratch` or run at once.
   - A rerun from coalesced output first reflink-copies (`cp --reflink=auto`) the month's files
     into its directory, and runs over that copy.
   - The content hash runs in the script's own process, with DuckDB held to a memory limit
     (default 4 GB) and 2 threads, as the pipeline's does. pgdt runs through the wrapper, from
     its release image (`ghcr.io/mwinters0/pgdt`, pinned by digest in the script), with
     `target_partitions` 1 and the order declared as the pipeline declares it.

   | Month | What it exercises |
   |---|---|
   | `messages` 2022-07 | 450 MB values; small files in a row |
   | `messages` 2022-09 | a dense hour, ~6 GiB uncompressed |
   | `messages` 2026-10 | 79 rows per row group in a dense stretch |
   | `messages` 2025-05 | a 202 MiB single row group |
   | `messages` 2014-06 | a small month |
   | `users_messages` 2026-09 | three columns, one row group |

   - Each month runs from its **daily files** with `--file-target 150MiB --compression
     zstd(15)`. 2022-07 and 2026-10 also run from the current coalesced output with
     `--recompress mismatch`, to exercise keeping files and copying.
   - For each run: the tool's own verification passes, and the pipeline's checks pass (columns
     against its expected schema, rows, order across files, and an equal row-multiset hash
     against the inputs).
   - Every output is read with pgdt (`CREATE EXTERNAL TABLE … WITH ORDER`; an `EXPLAIN` of an
     ordered scan shows **no `SortExec`**), with DuckDB, and with pyarrow. pyarrow shows
     `string_view` columns, `sorting_columns` on every row group, and a column and offset index
     on every chunk.
   - Wall time, peak memory and total output size are recorded in `findings.md`, next to the
     pgdt coalesce's for the same months.
