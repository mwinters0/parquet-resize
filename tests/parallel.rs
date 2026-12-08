//! Pass 1 staging several decode runs at once (`docs/spec.md`, "Re-encoding", "Pass 1", and
//! "Memory and threads", "Threads"), through the built binary: runs overlap, and the outputs
//! are the bytes one run at a time writes; a memory limit that holds one run at a time admits
//! one at a time; runs are admitted by their pages' exact sizes, not their chunks' planning
//! bounds; a run's failure while others are in flight is the error reported, and a panic or a
//! signal stops them all, each leaving nothing behind.
//!
//! The binary's test hooks (`src/test_hooks.rs`) hold every run in flight at its first batch
//! (`pause=pass1`) until the test lets them go, report the most runs in flight
//! (`in-flight`), and fail or panic chosen runs (`fail-run`, `panic-run`). Only debug builds have them, so under
//! `--release` these tests are ignored.

mod common;

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use common::{BIN, Fixture, HOOKS, Running, ascending, events, events_file, leaf, with_bodies};
use parquet::basic::Compression;
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet_resize::limits::Limits;

/// Four sorted inputs of two row groups of 1,000 rows each, uncompressed: with `--compression
/// snappy`, four decode runs, one per input.
fn four_inputs(fx: &Fixture) -> Vec<PathBuf> {
    (0..4)
        .map(|i| {
            let first = i * 2000;
            let file = events_file()
                .sorting(ascending(&[leaf::TS]))
                .row_groups((0..2).map(|k| {
                    let start = first + k * 1000;
                    events(&(start..start + 1000).collect::<Vec<_>>(), start)
                }));
            fx.write(&format!("in{i}.parquet"), file)
        })
        .collect()
}

/// A run's output and staging directories, created.
fn dirs(fx: &Fixture, name: &str) -> (PathBuf, PathBuf) {
    let (out, staging) = (
        fx.path(&format!("{name}-out")),
        fx.path(&format!("{name}-staging")),
    );
    std::fs::create_dir(&out).unwrap();
    std::fs::create_dir(&staging).unwrap();
    (out, staging)
}

/// `write`'s arguments: into `out` and `staging`, re-encoding every row group with snappy into
/// one output, with `extra`, over `inputs`.
fn args(out: &Path, staging: &Path, extra: &[&str], inputs: &[PathBuf]) -> Vec<String> {
    let mut args: Vec<String> = ["write", "--name", "out{:02}.parquet"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    args.extend(["--out-dir".into(), out.to_str().unwrap().into()]);
    args.extend(["--staging-dir".into(), staging.to_str().unwrap().into()]);
    args.extend(
        ["--compression", "snappy", "--file-target", "1GiB"]
            .iter()
            .chain(extra)
            .map(|s| s.to_string()),
    );
    args.extend(inputs.iter().map(|p| p.to_str().unwrap().to_owned()));
    args
}

/// Runs the binary with `args` to the end, without test hooks.
fn run(args: &[String]) -> Output {
    Command::new(BIN).args(args).output().unwrap()
}

/// The names in `dir`, sorted, and each file's bytes.
fn contents(dir: &Path) -> Vec<(String, Vec<u8>)> {
    let mut files: Vec<(String, Vec<u8>)> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| {
            let e = e.unwrap();
            (
                e.file_name().to_string_lossy().into_owned(),
                std::fs::read(e.path()).unwrap(),
            )
        })
        .collect();
    files.sort();
    files
}

/// The memory planned for each decode run, from the progress lines in `stderr`, by run.
fn planned(stderr: &str) -> Vec<(usize, u64)> {
    let mut planned: Vec<(usize, u64)> = stderr
        .lines()
        .filter_map(|l| {
            let run = l
                .split("staged run ")
                .nth(1)?
                .split('/')
                .next()?
                .parse()
                .ok()?;
            let bytes = l
                .split("memory planned ")
                .nth(1)?
                .split(' ')
                .next()?
                .parse()
                .ok()?;
            Some((run, bytes))
        })
        .collect();
    planned.sort();
    planned
}

/// Spawns `args` with the test hooks `hooks` plus a pause at every run's first batch, and
/// waits until `runs` runs are paused there. Returns the run and the file that resumes it.
fn paused(fx: &Fixture, args: &[String], hooks: &str, runs: usize) -> (Running, PathBuf) {
    let resume = fx.path("resume");
    let mut running = Running::spawn(
        args,
        &format!("pause=pass1,resume={},{hooks}", resume.display()),
    );
    for _ in 0..runs {
        running.wait_for("test hook: paused at pass1");
    }
    (running, resume)
}

#[test]
#[cfg_attr(
    not(debug_assertions),
    ignore = "needs the test hooks of a debug build"
)]
fn runs_overlap_and_write_the_bytes_one_at_a_time_writes() {
    let fx = Fixture::new();
    let inputs = four_inputs(&fx);
    let memory = ["--memory-limit", "8GiB"];

    let (one, staging) = dirs(&fx, "one");
    let extra = [&memory[..], &["--threads", "1"]].concat();
    let alone = run(&args(&one, &staging, &extra, &inputs));
    let err = String::from_utf8_lossy(&alone.stderr);
    assert_eq!(alone.status.code(), Some(0), "{err}");
    assert_eq!(planned(&err).len(), 4, "four decode runs: {err}");

    let (four, staging) = dirs(&fx, "four");
    let extra = [&memory[..], &["--threads", "4"]].concat();
    // All four runs are held at their first batch at once.
    let (running, resume) = paused(&fx, &args(&four, &staging, &extra, &inputs), "in-flight", 4);
    std::fs::write(&resume, b"").unwrap();
    let (status, err) = running.finish();
    assert_eq!(status.code(), Some(0), "{err}");
    assert!(
        err.contains("test hook: at most 4 decode run(s) in flight"),
        "{err}"
    );
    assert!(std::fs::read_dir(&staging).unwrap().next().is_none());
    let outputs = contents(&one);
    assert!(!outputs.is_empty());
    assert!(contents(&four) == outputs, "the outputs differ");
}

#[test]
#[cfg_attr(
    not(debug_assertions),
    ignore = "needs the test hooks of a debug build"
)]
fn a_budget_that_holds_one_run_admits_one_at_a_time() {
    let fx = Fixture::new();
    let inputs = four_inputs(&fx);

    let (roomy, staging) = dirs(&fx, "roomy");
    let extra = ["--threads", "4", "--memory-limit", "8GiB"];
    let out = run(&args(&roomy, &staging, &extra, &inputs));
    let err = String::from_utf8_lossy(&out.stderr).into_owned();
    assert_eq!(out.status.code(), Some(0), "{err}");
    let roomy_planned = planned(&err);
    assert_eq!(roomy_planned.len(), 4, "{err}");
    let most = roomy_planned.iter().map(|&(_, p)| p).max().unwrap();

    // Each run plans `5P + n·H + 2S + T·2 MiB`, with a full batch (S = 64 MiB) and four
    // threads: 136 MiB more than its fixed part. A budget 124 MiB above the largest plan
    // leaves each run 260 MiB beyond its fixed part, so its batch and threads are as above,
    // and holds one run and its few compressed bytes, but not two.
    let wanted = most + (124 << 20);
    let limit = (wanted + (256 << 20)).div_ceil(80) * 100;
    let budget = Limits::discover(Some(limit), Some(4))
        .unwrap()
        .memory_budget;
    assert!((wanted..wanted + (1 << 20)).contains(&budget), "{budget}");
    let min = roomy_planned.iter().map(|&(_, p)| p).min().unwrap();
    assert!(2 * min > budget, "two runs would fit in {budget}");

    let (tight, staging) = dirs(&fx, "tight");
    let limit = limit.to_string();
    let extra = ["--threads", "4", "--memory-limit", &limit];
    let mut command = Command::new(BIN);
    command
        .args(args(&tight, &staging, &extra, &inputs))
        .env(HOOKS, "in-flight");
    let out = command.output().unwrap();
    let err = String::from_utf8_lossy(&out.stderr).into_owned();
    assert_eq!(out.status.code(), Some(0), "{err}");
    assert!(
        err.contains("test hook: at most 1 decode run(s) in flight"),
        "{err}"
    );
    assert_eq!(planned(&err), roomy_planned, "the runs' plans changed");
    assert!(contents(&tight) == contents(&roomy), "the outputs differ");
}

/// Three sorted inputs of one row group of 4,000 rows each, compressed with lz4_raw, whose
/// `body` chunk holds 16 MiB of 4 KiB values in pages of about 1 MiB: with `--compression
/// snappy`, three decode runs whose chunks' sizes bound their pages far above their largest.
fn small_page_inputs(fx: &Fixture) -> Vec<PathBuf> {
    (0..3i64)
        .map(|i| {
            let first = i * 4000;
            let batch = events(&(first..first + 4000).collect::<Vec<_>>(), first);
            let bodies = (first..first + 4000)
                .map(|k| Some(format!("{k:05}").repeat(819)))
                .collect();
            let file = events_file()
                .sorting(ascending(&[leaf::TS]))
                .compression(Compression::LZ4_RAW)
                .row_group(with_bodies(&batch, bodies));
            fx.write(&format!("in{i}.parquet"), file)
        })
        .collect()
}

/// The largest chunk of `path`, uncompressed, and its largest page, by the parquet crate's own
/// page reader (each page decompressed to its `uncompressed_page_size`).
fn chunk_and_page(path: &Path) -> (u64, u64) {
    let reader = SerializedFileReader::new(std::fs::File::open(path).unwrap()).unwrap();
    let (mut chunk, mut page) = (0, 0);
    for r in 0..reader.num_row_groups() {
        let rg = reader.get_row_group(r).unwrap();
        for c in 0..rg.num_columns() {
            chunk = chunk.max(rg.metadata().column(c).uncompressed_size() as u64);
            let mut pages = rg.get_column_page_reader(c).unwrap();
            while let Some(p) = pages.get_next_page().unwrap() {
                page = page.max(p.buffer().len() as u64);
            }
        }
    }
    (chunk, page)
}

#[test]
#[cfg_attr(
    not(debug_assertions),
    ignore = "needs the test hooks of a debug build"
)]
fn runs_are_admitted_by_their_largest_pages_not_their_chunks_sizes() {
    use parquet_resize::normalize::settings::codec_memory;
    use parquet_resize::normalize::{BATCH_MAX, spill::SPILL_BUFFER};
    let fx = Fixture::new();
    let inputs = small_page_inputs(&fx);
    let sizes: Vec<(u64, u64)> = inputs.iter().map(|p| chunk_and_page(p)).collect();
    let chunk = sizes.iter().map(|&(c, _)| c).min().unwrap();
    let page = sizes.iter().map(|&(_, p)| p).max().unwrap();
    assert!(chunk > 15 << 20 && page < 2 << 20, "{sizes:?}");

    // A budget that holds five times a whole chunk beside the column writers (every codec
    // state at its largest) and a full batch, so planning bounds no page by its headers: each
    // chunk's bound is its size. With those bounds, each run plans `5 × chunk + n·H + 2S +
    // T·2 MiB`, and two don't fit; with its exact largest page, about 1 MiB, two do.
    let leaves = 6;
    let writers =
        leaves * ((2 << 20) + SPILL_BUFFER as u64 + codec_memory(Compression::SNAPPY, u64::MAX));
    let wanted = 5 * chunk + writers + 4 * BATCH_MAX + (8 << 20);
    // Above 640 MiB the budget is 80% of the limit less 256 MiB.
    let limit = (wanted + (256 << 20)).div_ceil(80) * 100;
    let budget = Limits::discover(Some(limit), Some(4))
        .unwrap()
        .memory_budget;
    assert!((wanted..wanted + (1 << 20)).contains(&budget), "{budget}");
    let limit = limit.to_string();

    let (two, staging) = dirs(&fx, "two");
    let extra = ["--threads", "4", "--memory-limit", &limit];
    // Two runs are held at their first batch at once.
    let (running, resume) = paused(&fx, &args(&two, &staging, &extra, &inputs), "in-flight", 2);
    std::fs::write(&resume, b"").unwrap();
    let (status, err) = running.finish();
    assert_eq!(status.code(), Some(0), "{err}");
    assert!(
        err.contains("test hook: at most 2 decode run(s) in flight"),
        "{err}"
    );
    assert!(std::fs::read_dir(&staging).unwrap().next().is_none());
    let planned = planned(&err);
    assert_eq!(planned.len(), 3, "{err}");
    for &(r, exact) in &planned {
        // The plan each run reports is its exact page's. Its chunks' bounds would have planned
        // `5 × (chunk − page)` more (the batch and threads are full either way, and a snappy
        // writer's state doesn't depend on its pages), and two such runs don't fit.
        assert!(2 * exact < budget, "run {r}: {exact} of {budget}");
        assert!(
            2 * (exact + 5 * (chunk - page)) > budget,
            "run {r}: {exact}"
        );
    }

    let (one, staging) = dirs(&fx, "one");
    let extra = ["--threads", "1", "--memory-limit", &limit];
    let alone = run(&args(&one, &staging, &extra, &inputs));
    let err = String::from_utf8_lossy(&alone.stderr);
    assert_eq!(alone.status.code(), Some(0), "{err}");
    // The manifest reports the planning bound, the chunk's size.
    let manifest: serde_json::Value = serde_json::from_slice(&alone.stdout).unwrap();
    let reported = manifest["outputs"][0]["max_page_uncompressed"]
        .as_u64()
        .unwrap();
    assert!(reported >= chunk, "{reported} of {chunk}");
    let outputs = contents(&one);
    assert!(!outputs.is_empty());
    assert!(contents(&two) == outputs, "the outputs differ");
}

/// The inputs' bytes.
fn snapshot(inputs: &[PathBuf]) -> Vec<Vec<u8>> {
    inputs.iter().map(|p| std::fs::read(p).unwrap()).collect()
}

#[test]
#[cfg_attr(
    not(debug_assertions),
    ignore = "needs the test hooks of a debug build"
)]
fn a_run_that_fails_while_others_are_in_flight_is_reported_and_leaves_nothing() {
    let fx = Fixture::new();
    let inputs = four_inputs(&fx);
    let before = snapshot(&inputs);
    let (out, staging) = dirs(&fx, "fail");
    let extra = ["--threads", "4", "--memory-limit", "8GiB"];
    // Runs 3 and 1 both fail once let go; the earlier in data order is the one reported.
    let (running, resume) = paused(
        &fx,
        &args(&out, &staging, &extra, &inputs),
        "fail-run=3,fail-run=1,in-flight",
        4,
    );
    assert_eq!(
        std::fs::read_dir(&staging).unwrap().count(),
        4,
        "every run in flight has its staging file"
    );
    std::fs::write(&resume, b"").unwrap();
    let (status, err) = running.finish();
    assert_eq!(status.code(), Some(5), "{err}");
    assert!(err.contains("decode run 1 failed (test hook)"), "{err}");
    assert!(err.contains("run00001.staging.parquet"), "{err}");
    assert!(!err.contains("decode run 3 failed"), "{err}");
    assert!(
        !err.contains("staged run"),
        "a run was reported staged: {err}"
    );
    assert!(
        err.contains("test hook: at most 4 decode run(s) in flight"),
        "{err}"
    );
    assert!(contents(&out).is_empty(), "left in --out-dir");
    assert!(contents(&staging).is_empty(), "left in --staging-dir");
    assert!(snapshot(&inputs) == before, "an input changed");
}

#[test]
#[cfg_attr(
    not(debug_assertions),
    ignore = "needs the test hooks of a debug build"
)]
fn a_run_that_panics_while_others_are_in_flight_leaves_nothing() {
    let fx = Fixture::new();
    let inputs = four_inputs(&fx);
    let (out, staging) = dirs(&fx, "panic");
    let extra = ["--threads", "4", "--memory-limit", "8GiB"];
    let (running, resume) = paused(
        &fx,
        &args(&out, &staging, &extra, &inputs),
        "panic-run=2",
        4,
    );
    std::fs::write(&resume, b"").unwrap();
    let (status, err) = running.finish();
    // Rust's exit code for a panic, once it has unwound.
    assert_eq!(status.code(), Some(101), "{err}");
    assert!(err.contains("decode run 2 panicked (test hook)"), "{err}");
    assert!(contents(&out).is_empty(), "left in --out-dir");
    assert!(contents(&staging).is_empty(), "left in --staging-dir");
}

#[test]
#[cfg_attr(
    not(debug_assertions),
    ignore = "needs the test hooks of a debug build"
)]
fn a_signal_while_runs_are_in_flight_stops_them_all() {
    for (signal, code) in [("INT", 130), ("TERM", 143)] {
        let fx = Fixture::new();
        let inputs = four_inputs(&fx);
        let before = snapshot(&inputs);
        let (out, staging) = dirs(&fx, "stop");
        let extra = ["--threads", "4", "--memory-limit", "8GiB"];
        let (running, _) = paused(&fx, &args(&out, &staging, &extra, &inputs), "", 4);
        assert_eq!(std::fs::read_dir(&staging).unwrap().count(), 4);
        running.signal(signal);
        let (status, err) = running.finish();
        assert_eq!(status.code(), Some(code), "{err}");
        assert!(
            err.contains(&format!("error: interrupted by SIG{signal}")),
            "{err}"
        );
        assert!(contents(&out).is_empty(), "left in --out-dir");
        assert!(contents(&staging).is_empty(), "left in --staging-dir");
        assert!(snapshot(&inputs) == before, "an input changed");
    }
}
