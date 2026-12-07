# Open items

Decisions made during implementation that the spec didn't settle and that deserve another look,
and the known gaps: what is untested, unmeasured, or knowingly approximate. Each decision is
already written into `docs/spec.md` (the section is named); this file is the list to revisit.
When an item is settled, delete it here and leave the spec saying what is.

## Decisions to review

### Interface and defaults
- **`--file-min` / `--file-max` default to target ÷ 2 and target × 2** (spec "Options"). Fixed
  128/512 MiB made `--file-target 100MiB` alone a usage error. Consequence: the datanommer
  pipeline's `--file-target 150MiB` gets 75–300 MiB, while its v1 contract says 120–225 MiB.
  The pipeline should pass `--file-min`/`--file-max` explicitly, or the defaults should change.
- **`--no-sort-order`** was added (spec "Declared sort order"): without it, the null-in-sort-column
  error's advice ("run without an order") couldn't be followed when the inputs declare one.
- **`--sort-column` syntax**: dotted leaf paths, comma-separated or repeated, `:asc`/`:desc`;
  nulls-first is set to match `descending`.
- **`plan` takes `--name` and `--manifest`** too.
- **Codec levels are required** for zstd, gzip and brotli; Hadoop-framed `lz4` and `lzo` are
  refused. Codecs are parsed by the tool, because `Compression::from_str` panics on `zstd(`
  (findings).
- **Sizes** are whole numbers with case-insensitive units (B, KiB–TiB, KB–TB).
- **`memory_limit_source`** for the no-cgroup case is `"/proc/meminfo"`; `"half of MemAvailable"`
  would say more.

### Refusals and exit codes
- **Row groups declaring different `sorting_columns`** (or some none) refuse the run (exit 3),
  rather than dropping the order or picking one.
- **The same file given twice** (same device and inode) is refused.
- **An existing final or temp name** in `--out-dir` is a usage error (exit 2).
- **Column orders**: arrow-rs derives them from the schema and can't write others, so inputs
  whose column orders differ from those (including none) are refused (spec "Metadata"). Files
  written by arrow-rs always match.
- **INT96 columns** refuse re-encoding (exit 3): arrow-rs's writer panics on INT96.
- **Unknown codec level**: re-encoding without `--compression` is a usage error only for codecs
  with levels; snappy, lz4_raw and uncompressed chunks keep their codec.
- **A second SIGINT/SIGTERM exits at once without cleanup**, and a manifest that can't be
  written after the rename exits 5 with the outputs in place: the two exceptions to "nothing
  left behind" (spec "Exit codes").

### Planning
- **The floor** is a hard constraint inside the DP; a run below it merges with its smaller kept
  neighbour (the earlier one on a tie), repeating until none is short (spec "Planning" step 4).
- **`--file-max` only warns**; it doesn't constrain the DP. An output planned just under it can
  go over by its footer.
- **Kept files are judged by file bytes, runs by chunk bytes**, so a kept file whose chunks
  alone are under the floor can trigger cascading merges (handled and tested).
- **Resize runs** may cross input boundaries but never a kept file; an in-bounds row group
  needing a codec change is re-encoded one to one even next to a run; the planned row-group
  count is uncompressed bytes ÷ target rounded, raised so none exceeds the max (spec
  "Re-encoding").
- In `plan`, a kept file's `how` is `"kept"`, and every rewritten output is `estimated`.

### Metadata
- **`created_by`** is `parquet-resize version <version>`, the form parquet-java parses.
- **Source writers** are recorded in `parquet-resize.source_created_by` (JSON array), and that
  entry is ignored by the inputs' key-value agreement check so reruns over the tool's own
  outputs aren't refused.
- **`total_byte_size`** is recomputed by arrow-rs as the sum of the chunks' uncompressed sizes;
  equal to the source's for arrow-rs inputs only.
- **Writer version** is `PARQUET_2_0` only if every input's is.
- **Key-value metadata compares as a set**; outputs take the first input's order.

### Memory and determinism
- **Budget** = min(limit − 384 MiB, 80 % × limit − 256 MiB), pgdt's constants, fitted to pgdt's
  workload, not this one.
- **Encoder memory formula** (spec "Memory and threads"): zstd state from its level parameters
  (68 MiB at level 15) per column writer, brotli taken as 64 MiB, 5 × the largest page, 64 MiB
  decode batches. All estimated from source, none measured under a cgroup.
- **Byte-identical outputs across memory limits only while the budget holds a full 64 MiB
  batch**: arrow-rs cuts pages every 20,000 values counted from each write call, so page
  boundaries depend on batch boundaries (findings).

## Known gaps and untested paths

- **No acceptance run on real data with `write` yet.** Peak memory, wall time, and the memory
  constants above need checking in the 8 GiB container (`mise run acceptance`).
- **Untested by integration tests**: column-order disagreement and legacy/deprecated statistics
  (arrow-rs can't write such files; unit tests only); encryption only on hand-tampered files.
- **Never exercised**: the reflink fallback (hard links win where reflinks work); real signals
  sent to the binary (only the in-process stop flag is tested); the full-disk test on a small
  tmpfs (spec "Testing" item 2).
- **Truncated statistics** can make the order check refuse inputs that tie within the truncated
  prefix (the error says so).
- **Decoded size is underestimated** for dictionary-encoded byte-array chunks without size
  statistics (spec "Memory and threads").
- **Bloom filters of a row group are held in memory** until written after it, up to 128 MiB
  each.
- **A resize estimate in `plan` assumes pass 1 can cut**: a run where the first sort column is
  all one value gets fewer row groups in `write` than `plan` shows.
- **`findings.md` cites `parquet` 59.2.0 line numbers** in its older sections, never re-checked
  against 60.2.0.
- **parquet-java's `CorruptStatistics.shouldIgnoreStatistics`** is cited from memory, not
  checked in source.
- **The release workflow has never run**: it needs a tag push and GHCR; it assumes the runner's
  podman supports `build --output` and cache mounts; the first GHCR push creates the package
  private.
- **Acceptance checks run on the host**; only the tool and pgdt run contained (DuckDB held to
  4 GB, 2 threads).
- **pgdt's EXPLAIN check can't catch files merely named out of order**: pgdt 0.5.0 reorders
  non-overlapping files by statistics. The copied pipeline order check does catch them.
- **pyarrow omits the column index** for chunks of small values (up to ~8 KB), so
  pyarrow-written inputs can fail the acceptance index check.
- **`mise run acceptance` needs absolute paths** (mise runs tasks from the repo root).
- **Thread discovery's fallback** reads the real machine's `available_parallelism` even under a
  fixture root when `/proc/self/status` is missing.
- **`cargo doc`** has 3 ambiguous intra-doc-link warnings (`write`, `classify`).
