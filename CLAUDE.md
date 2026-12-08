# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

`parquet-resize`: a **generic** Rust CLI that rewrites an ordered run of Parquet files (one hive
partition, e.g. a month of a table) into files within a size range. It works **files first**:
- a file already in range, with the requested codec, is kept (hard-linked into the output);
- the other files are rewritten by copying their row groups byte for byte;
- data is decoded and re-encoded only for a codec change, or for row-group resizing when asked
  for.

The tool **never reorders rows**. Its first workload is the datanommer pipeline's monthly
coalesce, but nothing specific to datanommer (table names, columns, sizes, paths, dates)
belongs in the code or its defaults. It depends on arrow-rs's `parquet` crate, not on
DataFusion.

**`docs/spec.md` is the spec**, and `docs/findings.md` holds measured facts with how to re-check
each. `docs/open-items.md` lists the decisions worth another look and the known gaps. Read the
relevant spec section before changing behaviour. When a decision changes, edit the spec in
place.

## Commands

Tools come from `mise` (`mise.toml`, every version pinned).
Add a tool there rather than installing it any other way.

```sh
cargo build [--release]
cargo nextest run [<filter>]                 # the test runner
cargo nextest run --test <target> <filter>
cargo fmt && cargo clippy --all-targets
mise run release-build                       # this host's release binary and archive into dist/
mise run release-rehearse                    # the suite, release-build, and the image from the archive
bin/contained <binary> ARGS…                 # run it under 8 GiB and 8 CPUs; reports time and memory
mise run acceptance -- --daily DIR --scratch DIR [--coalesced DIR] [--month T:YYYY-MM]…
```

The release is a glibc binary for x86-64 and arm64, built in a pinned Debian image, plus a
two-platform `distroless/cc` image (`docs/spec.md`, "Building and shipping"). There is no CI on
push. Releasing is pgdt's "build first, tag second": `release-build.yml`, dispatched for a
commit, tests, builds and drafts; an annotated tag runs `release-publish.yml`, which pushes the
image and publishes. Each workflow step is one line of `release/release.py` (tests:
`python3 -m unittest discover -s release -t release`). `/release` prepares one.
The acceptance script (`acceptance/run.py`) runs the release binary through `bin/contained`;
it is never run in CI. Pass it absolute paths: mise runs tasks from the repo root.

## Architecture

The modules in `src/` follow the stages, and `main.rs` is a thin CLI over `lib.rs`:

1. **`footers`**: read every input's footer and page index, and refuse what can't be handled
   (schema or file-metadata mismatch, encryption, and, with a declared sort order, missing
   statistics, nulls, or inputs out of order).
2. **`plan`**: keep each input already in the size range with the requested codec. Run a 1-D DP
   over each run of the other inputs' row groups, minimising Σ(size/target − 1)², cutting only
   at eligible boundaries (with a sort order in force, only where the first sort column strictly
   increases). Apply the `--file-min` floor. Planning is deterministic. `plan` stops here and
   prints the manifest.
3. **`normalize`** (pass 1, only when needed): re-encode row groups for a codec change, or
   resize them when `--row-group-target` is given, into staging files, several decode runs at
   once: the calling thread reads each run's bytes into memory (`normalize::ranges`) and admits
   it against the memory budget, and workers stage them. Column settings mirror
   the inputs, and the order-sensitive value hash is checked against the staging file.
   `normalize::resize` holds the cut rule (rows measured by their plain-encoded size, cut only
   where the first sort column strictly increases) and the bloom filter sizing.
4. **`assemble`** (pass 2): write each output by `SerializedRowGroupWriter::append_column`
   (byte copy, offsets rewritten), starting from arrow-rs's `parquet-concat`, but with
   `WriterProperties` that carry the inputs' metadata over (the spec's "Metadata" section).
5. **`verify`**: re-hash every chunk at the new footer's offsets, check counts, statistics and
   page indexes, and check the order across outputs. Then every output is renamed into place,
   all or nothing.
6. **`limits`**: the memory limit and CPU quota from the cgroup and `/proc/meminfo`, ported
   from pgdt.
7. **`write`** runs `write` end to end: preflight (names, free space), each output assembled or
   placed and verified in order, then the rename. `files` holds what touches the filesystem
   (links, reflinks, temp files, the no-replace rename), `hash` the chunk hashes, and
   `signals` the stop flag SIGINT and SIGTERM set.
8. Supporting modules: `pages` walks page headers to bound decoded page sizes, `thrift` reads
   the compact protocol (page headers, encryption fields), and `value_hash` is pass 1's
   batch-independent hash of decoded values.

## Invariants that shape every change

- **Inputs are never touched**: no delete, move or modify. Kept files are hard links (falling
  back to a reflink copy, then a byte copy).
- **Row order is the inputs'.** Never reorder or name-sort `INPUT…`, and never reorder rows.
- **All or nothing.** Nothing gets a final name until every output is verified. On any error
  or signal, remove every temp and staging file and exit with the spec's exit code. Refuse to
  start if a final name exists.
- **Memory stays within the budget derived from the discovered limit.** Copying streams through
  a fixed buffer and never holds a chunk. Decoding holds one page whole, so a page the budget
  can't hold is refused up front. The writer spills pages to staging. Values reach ~450 MB and
  row groups GiBs uncompressed. Production is an 8 GiB pod.
- **Sequential reads.** Production storage is an HDD. One thread reads inputs, in order, with
  at most one open at a time; pass 2 writes outputs in order. Pass 1 stages several decode runs
  at once (each from its compressed bytes read into memory, admitted against the memory
  budget), and encodes a run's columns in parallel; nothing else is parallel. A run's bytes
  never depend on what runs beside it.
- **Linear in the row-group count.** A month can have thousands of row groups.
- **Size files by compressed bytes, row groups by uncompressed bytes.**
- stdout carries the manifest only. Progress goes to stderr, one line per output.

## Testing against real data

Acceptance runs use a **reflink copy** of the pipeline's daily export, never its live output or
the reference export. They run inside a memory-limited container (8 GiB, 8 CPUs), not as bare
processes. `CLAUDE.local.md` names this machine's paths. Local paths go there and nowhere else.

## Standing rules

- **The repo stands alone.** Copy what is needed from the pipeline or from other projects (e.g.
  limit discovery from pgdt); never import from or point code at a sibling checkout.
- Docs and comments describe what _is_, not what was.
- Commit finished work to `main`. Push only when asked.
