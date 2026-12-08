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
  On the acceptance months every `messages` output fell within 120–225 MiB anyway (findings).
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
  whose column orders differ from those (including none) are refused by `plan` and `write`
  alike whenever an output is rewritten (spec "Metadata"). Files written by arrow-rs always
  match.
- **Rows out of the declared order inside a row group being resized** refuse the run (exit 3),
  though copying such a row group would pass: resizing compares rows, and can't place a
  boundary in rows that aren't sorted (spec "Cutting a resize run").
- **A resize run mixing level-less codecs** (snappy and lz4_raw in one column) without
  `--compression` is a usage error, rather than picking one (spec "Options").
- **INT96 columns** refuse re-encoding (exit 3): arrow-rs's writer panics on INT96.
- **Unknown codec level**: re-encoding without `--compression` is a usage error only for codecs
  with levels; snappy, lz4_raw and uncompressed chunks keep their codec.
- **A second SIGINT/SIGTERM exits at once without cleanup**, and a manifest that can't be
  written after the rename exits 5 with the outputs in place: the two exceptions to "nothing
  left behind" (spec "Exit codes").
- **The signal handlers are installed as the run starts**, in `plan` too, so every signal exits
  130/143; but the flag isn't checked while footers are read, so a signal then takes effect
  only once every footer is read (spec "Writing").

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

### Resizing
- **The size measure** (spec "Cutting a resize run"): rows are measured by their plain-encoded
  size plus a byte, scaled per source row group by its `total_byte_size` over the footer's
  estimate of the same sum. A proxy, chosen so cut points don't depend on decode batches; the
  writer's real `total_byte_size` of the result can differ: within 1.3% of the aim where 2026-10
  was split into row groups, but half the aim where `users_messages`' 30 dictionary-encoded
  row groups merged into one (findings, "Resizing on real data").
- **The cut rule**: aim at `U / n` with `n` the plan's count; cut at the boundary nearest the
  aim; a tail under half an aim joins the last row group; a row that would take a row group
  over the maximum starts a new one only if what it leaves is at least the minimum. Small
  leftover row groups (below the minimum) can still occur next to a giant value.
- **Ties**: a row group held open by a tie may exceed `--row-group-max`, with a new warning
  kind, `resized_row_group_over_max`, also used (with another detail) when the measure falls
  short of what the writer counted. The rule decides row by row, so it can't go back to the
  boundary before a tie group: 2026-10-20's second-precision timestamps, with two tie groups
  of ~80 MiB, gave 174 + 159 MiB where 95 + 111 + 127 was possible (findings). Doing better means
  holding a tie group before writing it, which no bound limits.
- **Lone small row groups stay**: a row group under the minimum between two within the bounds
  is a run of one, and isn't resized. 24 of 2026-10's 32 small row groups stayed so.
- **Byte-string sort keys must differ within 56 bytes** to cut between them, a margin under
  arrow-rs's 64-byte statistics truncation. Sort keys sharing longer prefixes resize into
  fewer, larger row groups.
- **Dictionary and data page encoding are decided per decode run** (on only if every source
  chunk in the run has it); statistics, page index and bloom filters per row group, from the
  sources it holds rows of. A run mixing dictionary and plain sources writes plain everywhere.
- **Resized row groups use data pages v2 only if every source file is version 2.**

### Bloom filters of resized chunks
- **Sizing** (spec "Metadata"): each source bitset's share by rows, summed, rounded up to a
  power of two. Rounding up can double a filter (a share of 1,027 bytes gets 2,048).
- **The writer starts each filter at the run's total and folds at 10⁻¹²** before the tool folds
  it to the sources' share: a filter can end smaller than the share when the share is nearly
  empty. The constant (`SOURCE_SIZED_FOLD_FPP`) is a judgement, not measured.
- **Overrides**: with `--bloom-fpp` alone, ndv defaults to the column's values in the whole run
  (an upper bound), which makes large starting filters for long runs; `--bloom-ndv` alone uses
  arrow-rs's default fpp, 0.05. Overrides don't apply to chunks re-encoded one to one, which
  carry their source's filter.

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
- **Budget** = min(limit − 384 MiB, 80 % × limit − 256 MiB), pgdt's constants. At 8 GiB it
  bounds how many runs are in flight at once, but never cut a batch on the acceptance months
  (every run got the full batch and 8 threads). With runs at once the largest peak RSS was
  5,576 MiB of the 6,297 MiB budget (2025-05; findings, "Memory: what pass 1 holds"), so the
  reserve and margin now carry the allocator's retained memory across runs too; they are
  untested under a tight limit.
- **The codec term bounds each column's largest page from arrow-rs's limits and the row
  group's values** (spec "Memory and threads"; findings, "How large a page arrow-rs
  compresses"). It is sound for what arrow-rs bounds, but arrow-rs doesn't bound everything: a
  mini-batch whose leading values are small and later ones large gets windows sized by the
  small ones, and an Arrow dictionary array's mini-batches are never split, so either can make
  a page larger than the term assumes; and a `DELTA_BYTE_ARRAY` source stores a value as a
  suffix, so its page bound doesn't bound the value. The context is then sized for a larger
  page than planned, by up to the level's full context per column (64.5 MiB at zstd(15)).
  The other way, the term errs high wherever pages are smaller than their bound: a column of
  short strings whose pages stay near 1 MiB is planned at 64.5 MiB at zstd(15) where its
  context takes 32.5. Measuring the contexts on real data (`staged run` peaks against the
  plan) would show how far. brotli's 64 MiB is still unmeasured.
- **Byte-identical outputs across memory limits only while the budget holds a full 64 MiB
  batch**: arrow-rs cuts pages every 20,000 values counted from each write call, so page
  boundaries depend on batch boundaries (findings).
- **Which chunks' page headers are read for planning** (spec "Memory and threads"): those
  three times over the budget, and those whose size as the page bound could cut their run's
  batch. Pass 1 plans every run it reads into memory by its exact pages, so these bounds plan
  only the page check, the manifest's `max_page_uncompressed`, and runs staged alone without
  being read. The second test brackets `n·H`, every codec state at its smallest for "a small
  page leaves a full batch" and at its level's largest for "this size cuts it", with the
  chunk's own output codec for every column, so it reads headers in some cases where they
  change nothing. It leaves out the bloom term, which is known only once a resize run is
  planned, so a resize run with large bloom filters staged alone unread can still get a batch
  cut by a loose bound.
- **Admission in two steps** (spec "Threads"): the reader reads a run's bytes once they fit
  beside the least the run can be planned to hold, then plans it by its exact pages and waits
  for that. A run whose bytes fit beside that least but not beside its exact plan (a giant
  page with many compressed bytes) drops them and reads its input again as it is staged
  alone, so it is read twice. A run whose bytes don't fit beside the least is planned by its
  bounds rather than have its headers walked in the file, which for a run too large for memory
  would be a second pass over it. Neither path has been met on real data.

### Releases
- **No build provenance or third-party notices**, unlike pgdt (spec "Building and shipping").
  A release's archives are verified by `SHA256SUMS` and GitHub's own attestation of each
  asset (immutable releases are on), which says the asset is the release's, not which commit
  or workflow built it. Adding `actions/attest` to the
  draft and image jobs, and a `THIRD-PARTY-NOTICES` from `cargo-about`, are each a small step.
- **The smoke run checks `--version` only**: there are no committed Parquet fixtures to run the
  binary on, so a release binary that starts but mis-handles data is caught only by the suite,
  which runs the debug build on the runner, not the shipped one.
- **The suite runs on the runner, not in the pinned Debian image** (pgdt runs its own in the
  image), so it tests against Ubuntu's glibc, not the one the release links.

## Known gaps and untested paths

- **Pass 1's parallelism is across decode runs**, up to `--threads` at once (spec "Memory and
  threads", "Threads"). On the acceptance months it keeps 6–8 of 8 cores busy and runs at
  1.1–1.3× the pgdt coalesce's time (2026-10: 1,268 s against 1,110 s; findings, "Pass 1 in
  parallel"), but CPU per month rose 1.4–1.7× over one run at a time. Not yet separated: the
  threads (up to `--threads` runs × up to `--threads` column threads each, under the quota)
  against cache contention between eight zstd(15) contexts. Capping the threads across runs
  (bytes don't depend on T) is the cheap experiment. A plan with few decode runs still gets
  little: a codec change is one run per input, but a resize run can span many inputs, and a
  run is never split. A giant value is compressed on one thread (2025-05: 295 s for its day
  of 278 MB values beside other runs). Production's speed on its HDD node is unmeasured.
- **A carried bloom filter without a length in its footer** is read into memory as its bitset
  plus 20 bytes for its header (the most arrow-rs reads for one), after reading its header
  from the input. arrow-rs always writes the length, so no test reaches that path.
- **The association tables need resizing** to match the pgdt coalesce: re-encoding keeps the
  30 daily row groups of `users_messages`, 26.7 MiB where pgdt's one row group is 7.2 MiB;
  `--row-group-target 128MiB` gives 7.2 MiB (findings). The pipeline should pass it (the v1
  contract's row-group size), at least for those tables.
- **`peak RSS` in the progress lines** is the process's high-water mark since pass 1 began
  (reset to the current RSS then), so with several runs in flight it is their peak together
  plus what the allocator still holds, not one run's; and the pass 2 figure after re-encoding
  is mostly pass 1's.
- **Kept files are never hard-linked across mounts**: `link(2)` fails with `EXDEV` between two
  mount points even of one filesystem, so a container that mounts its inputs read-only apart
  from `--out-dir` (as `bin/contained` does) reflinks kept files, or byte-copies them where the
  filesystem has no reflinks (findings). The acceptance reruns therefore exercise the reflink,
  not the hard link. The pipeline's pod should mount the inputs and `--out-dir` as one
  filesystem mount if hard links matter (ext4).
- **Untested by integration tests**: column orders that differ from the schema's (only inputs
  declaring none are tested, by tampering) and legacy/deprecated statistics (arrow-rs can't
  write such files; unit tests only); encryption only on hand-tampered files.
- **Untested resizing paths**: an I/O error while walking page headers or reading a bloom
  filter header (exit 5; no fault injection); the verification failures for a staged row group
  with the wrong row count or no statistics on the first sort column (pass 1 can't be made to
  produce one, and no test fault reaches them; the wrong `sorting_columns` and a non-strict
  boundary are reached only through the test hooks' faults);
  `resized_row_group_over_max` from a short measure rather than a tie; a resized chunk whose
  sources lack statistics (dropped by the trim); sort keys of dictionary, `Float16`,
  `Decimal256` or descending columns in a real run (unit tests cover keys only); a bloom filter
  folded below its sources' share.
- **Resizing is measured on one real month** (`messages` 2026-10) and one association month;
  footers without null counts, and other tables' encodings, are unmeasured.
- **Byte-identical outputs across memory limits** with resizing were seen at test scale only;
  the tests assert identical cut points, which the rule guarantees.
- **Re-encoded chunks always get size statistics** (arrow-rs's default), even where the
  sources had none: a feature the inputs didn't have.
- **A resize run with bloom filters opens its inputs twice**: once to read the filters' headers
  (their sizes), once to decode.
- **Signals reach the binary only at the test hooks' pauses**: once footers are read, after a
  batch is staged, and between outputs. A signal inside a long chunk copy or an encoder's page
  is tested only in-process (the stop flag) and in the spill store's unit test.
- **The full disk fills at a pause**, and both cases (pass 1 and pass 2) fail when the footer
  is written, since a `BufWriter` holds the rest: ENOSPC from a spill file or in the middle of a
  chunk isn't exercised. The tests need unprivileged user namespaces; CI enables them with a
  sysctl and requires the tests to run (`PARQUET_RESIZE_REQUIRE_TMPFS`), which hasn't run on
  GitHub yet. Elsewhere they skip with a message.
- **The test hooks are gated on `debug_assertions`**, not a feature: a release profile that
  turned debug assertions on would carry them.
- **Truncated statistics** can make the order check refuse inputs that tie within the truncated
  prefix (the error says so).
- **Decoded size is underestimated** for dictionary-encoded byte-array chunks without size
  statistics (spec "Memory and threads").
- **Bloom filters of a row group are held in memory** until written after it, up to 128 MiB
  each. A resize run's writers also hold each filter at its starting size while the row group
  is written; the budget counts twice their sum (`B`), but it isn't measured: neither the daily
  files nor the coalesced months have bloom filters.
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
