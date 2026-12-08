//! Pass 1, row-group resizing (`docs/spec.md`, "Re-encoding", "Metadata", "Verifying"):
//! splitting and merging near the target, cuts only where the first sort column strictly
//! increases, ties that hold a row group open, features a resized chunk keeps only when all its
//! sources had them, bloom filters sized from the sources', determinism, and plans mixing every
//! kind of unit.

mod common;

use std::collections::HashMap;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::DataType;
use arrow_select::concat::concat_batches;
use clap::Parser;
use common::{Fixture, ascending, events, events_file, events_nulls, leaf, with_bodies};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::{Compression, CompressionCodec, ZstdLevel};
use parquet::bloom_filter::Sbbf;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader};
use parquet::file::statistics::Statistics;
use parquet_resize::assemble::full_metadata;
use parquet_resize::cli::Cli;
use parquet_resize::footers::{Inputs, read_inputs, read_inputs_bounding_pages};
use parquet_resize::limits::Limits;
use parquet_resize::manifest::{How, Manifest, Mode as SourceMode};
use parquet_resize::normalize::resize::bitset_bytes;
use parquet_resize::options::{Mode, SortRequest};
use parquet_resize::plan::Plan;
use parquet_resize::signals::Stop;
use parquet_resize::write::{Event, write};
use parquet_resize::{Options, Result};

const NAME: &str = "out{:02}.parquet";

fn ts(start: i64, end: i64) -> Vec<i64> {
    (start..end).collect()
}

fn sorted() -> common::FileBuilder {
    events_file().sorting(ascending(&[leaf::TS]))
}

fn options(out: &Path, staging: &Path, args: &[&str], inputs: &[PathBuf]) -> Options {
    let mut argv: Vec<String> = ["parquet-resize", "write", "--out-dir"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    argv.push(out.to_str().unwrap().into());
    argv.extend(["--staging-dir".into(), staging.to_str().unwrap().into()]);
    argv.extend(["--name".into(), NAME.into()]);
    argv.extend(args.iter().map(|s| s.to_string()));
    argv.extend(inputs.iter().map(|p| p.to_str().unwrap().to_owned()));
    Cli::try_parse_from(argv).unwrap().into_options().unwrap()
}

/// Runs `write` as the command line does, with an 8 GiB memory limit and one thread unless the
/// options say otherwise.
fn run(options: &Options, events: &mut dyn FnMut(&Event)) -> Result<Manifest> {
    let limits = Limits::discover(
        Some(options.memory_limit.unwrap_or(8 << 30)),
        Some(options.threads.map_or(1, |t| t.get())),
    )
    .unwrap();
    let inputs = read_inputs_bounding_pages(
        &options.inputs,
        &options.sort,
        limits.memory_budget,
        options.compression.map(|c| c.codec),
    )?;
    let plan = Plan::estimate(&inputs, options);
    parquet_resize::normalize::check_codecs(&inputs, &plan.classification, options)?;
    let Mode::Write(w) = &options.mode else {
        unreachable!()
    };
    write(&inputs, options, w, &plan, &limits, &Stop::new(), events)
}

fn dirs(fx: &Fixture, name: &str) -> (PathBuf, PathBuf) {
    let (out, staging) = (
        fx.path(&format!("{name}-out")),
        fx.path(&format!("{name}-staging")),
    );
    std::fs::create_dir_all(&out).unwrap();
    std::fs::create_dir_all(&staging).unwrap();
    (out, staging)
}

fn listing(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

/// Runs `write`, which must succeed and leave nothing in staging; returns the output paths and
/// the manifest.
fn write_ok(
    fx: &Fixture,
    name: &str,
    args: &[&str],
    inputs: &[PathBuf],
) -> (Vec<PathBuf>, Manifest) {
    let (out, staging) = dirs(fx, name);
    let m = run(&options(&out, &staging, args, inputs), &mut |_| {}).unwrap();
    assert!(listing(&staging).is_empty(), "{:?}", listing(&staging));
    let paths = m
        .outputs
        .iter()
        .map(|o| out.join(o.name.as_ref().unwrap()))
        .collect();
    (paths, m)
}

/// Every row of `paths`, in order, with the schema's metadata dropped (outputs add an entry).
fn rows(paths: &[PathBuf]) -> RecordBatch {
    let mut batches = Vec::new();
    let mut schema = None;
    for p in paths {
        let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(p).unwrap()).unwrap();
        let plain = Arc::new(
            builder
                .schema()
                .as_ref()
                .clone()
                .with_metadata(HashMap::new()),
        );
        for batch in builder.build().unwrap() {
            batches.push(batch.unwrap().with_schema(plain.clone()).unwrap());
        }
        schema = Some(plain);
    }
    concat_batches(&schema.unwrap(), &batches).unwrap()
}

fn footer(path: &Path) -> ParquetMetaData {
    ParquetMetaDataReader::new()
        .with_page_index_policy(PageIndexPolicy::Optional)
        .with_metadata_options(Some(full_metadata()))
        .parse_and_finish(&File::open(path).unwrap())
        .unwrap()
}

fn summaries(paths: &[PathBuf]) -> Inputs {
    read_inputs(paths, &SortRequest::Declared).unwrap()
}

/// Every row group of `paths`, in order: (file, row group index, metadata).
fn row_groups(paths: &[PathBuf]) -> Vec<(PathBuf, usize, ParquetMetaData)> {
    let mut out = Vec::new();
    for p in paths {
        let md = footer(p);
        for r in 0..md.num_row_groups() {
            out.push((p.clone(), r, md.clone()));
        }
    }
    out
}

/// The `ts` bounds of row group `r` of `md`.
fn ts_bounds(md: &ParquetMetaData, r: usize) -> (i64, i64) {
    match md.row_group(r).column(leaf::TS as usize).statistics() {
        Some(Statistics::Int64(s)) => (*s.min_opt().unwrap(), *s.max_opt().unwrap()),
        other => panic!("no ts statistics: {other:?}"),
    }
}

/// Checks what every resized output row group must satisfy with `ts` declared sorted: the
/// order declared, statistics on every chunk, and `ts` strictly increasing across every
/// boundary.
fn check_sorted_outputs(paths: &[PathBuf]) {
    let mut previous: Option<i64> = None;
    for (p, r, md) in row_groups(paths) {
        let rg = md.row_group(r);
        assert_eq!(
            rg.sorting_columns(),
            Some(&ascending(&[leaf::TS])),
            "{p:?} {r}"
        );
        assert!(rg.num_rows() > 0);
        for c in rg.columns() {
            assert!(c.statistics().is_some(), "{p:?} {r} {}", c.column_path());
        }
        let (min, max) = ts_bounds(&md, r);
        if let Some(p) = previous {
            assert!(
                p < min,
                "a boundary where ts doesn't strictly increase: {p} then {min}"
            );
        }
        previous = Some(max);
    }
}

fn arg(n: u64) -> String {
    n.to_string()
}

#[test]
fn a_large_row_group_splits_into_row_groups_near_the_target() {
    let fx = Fixture::new();
    // Every ts three times: only every third boundary may be cut.
    let ts: Vec<i64> = (0..4000).map(|i| i / 3).collect();
    let a = fx.write("a.parquet", sorted().row_group(events_nulls(&ts, 0)));
    let total = summaries(std::slice::from_ref(&a)).files[0].row_groups[0].uncompressed_bytes;
    let target = total / 4;
    let args = [
        "--file-target",
        "1GiB",
        "--row-group-target",
        &arg(target),
        "--compression",
        "zstd(15)",
    ];
    let (paths, m) = write_ok(&fx, "split", &args, std::slice::from_ref(&a));
    assert_eq!(rows(&paths), rows(std::slice::from_ref(&a)));
    assert_eq!(
        rows(&paths).schema().field(2).data_type(),
        &DataType::Utf8View
    );
    check_sorted_outputs(&paths);
    let md = footer(&paths[0]);
    let sizes: Vec<i64> = md
        .row_groups()
        .iter()
        .map(|rg| rg.total_byte_size())
        .collect();
    assert_eq!(sizes.len(), 4, "{sizes:?} for a target of {target}");
    for s in &sizes {
        let s = *s as u64;
        assert!(
            s > target * 3 / 4 && s < target * 5 / 4,
            "{sizes:?} against {target}"
        );
    }
    assert!(
        md.row_groups()
            .iter()
            .flat_map(|rg| rg.columns())
            .all(|c| c.compression_codec() == CompressionCodec::ZSTD)
    );
    let o = &m.outputs[0];
    assert_eq!(o.row_groups, 4);
    assert_eq!(o.rows, 4000);
    assert_eq!(o.sources.len(), 1);
    assert_eq!(o.sources[0].row_groups, [0]);
    assert_eq!(o.sources[0].mode, SourceMode::Reencoded);
    assert!(o.sources[0].staging.is_some());
    assert!(m.warnings.is_empty(), "{:?}", m.warnings);

    // With a small file target, the split row group's rows go to two outputs, and each lists
    // it as its source.
    let staged_bytes: u64 = md
        .row_groups()
        .iter()
        .map(|rg| rg.compressed_size() as u64)
        .sum();
    let file = arg(staged_bytes / 2);
    let min = arg(staged_bytes / 8);
    let args = [
        "--file-target",
        &file,
        "--file-min",
        &min,
        "--row-group-target",
        &arg(target),
        "--compression",
        "zstd(15)",
    ];
    let (paths, m) = write_ok(&fx, "split-files", &args, std::slice::from_ref(&a));
    assert_eq!(m.outputs.len(), 2, "{:#?}", m.outputs);
    for o in &m.outputs {
        assert_eq!(o.sources.len(), 1);
        assert_eq!(
            (
                o.sources[0].input,
                &o.sources[0].row_groups,
                o.sources[0].mode
            ),
            (0, &vec![0], SourceMode::Reencoded)
        );
        assert!(o.sources[0].staging.is_some());
    }
    assert_eq!(rows(&paths), rows(&[a]));
    check_sorted_outputs(&paths);
}

#[test]
fn small_row_groups_merge_across_inputs() {
    let fx = Fixture::new();
    let a = fx.write(
        "a.parquet",
        sorted().row_groups((0..10).map(|k| events_nulls(&ts(k * 50, k * 50 + 50), k * 50))),
    );
    let b = fx.write(
        "b.parquet",
        sorted().row_groups((10..20).map(|k| events_nulls(&ts(k * 50, k * 50 + 50), k * 50))),
    );
    let inputs = vec![a, b];
    let s = summaries(&inputs);
    let rg = s.files[0].row_groups[0].uncompressed_bytes;
    // Five source row groups per target: each is below the minimum, a quarter of it.
    let target = rg * 5;
    let args = ["--file-target", "1GiB", "--row-group-target", &arg(target)];
    let (paths, m) = write_ok(&fx, "merge", &args, &inputs);
    assert_eq!(rows(&paths), rows(&inputs));
    check_sorted_outputs(&paths);
    let md = footer(&paths[0]);
    let counts: Vec<i64> = md.row_groups().iter().map(|rg| rg.num_rows()).collect();
    assert_eq!(counts.iter().sum::<i64>(), 1000);
    assert_eq!(counts.len(), 4, "{counts:?}");
    assert!(
        counts.iter().all(|&n| (200..=300).contains(&n)),
        "{counts:?}"
    );
    let sources: Vec<(usize, SourceMode)> = m.outputs[0]
        .sources
        .iter()
        .map(|s| (s.input, s.mode))
        .collect();
    assert_eq!(
        sources,
        [(0, SourceMode::Reencoded), (1, SourceMode::Reencoded)]
    );
    assert_eq!(
        m.outputs[0].sources[0].row_groups,
        (0..10).collect::<Vec<_>>()
    );
    // Uncompressed inputs keep their codec.
    assert!(
        md.row_groups()
            .iter()
            .flat_map(|rg| rg.columns())
            .all(|c| c.compression_codec() == CompressionCodec::UNCOMPRESSED)
    );
}

#[test]
fn a_long_tie_holds_a_row_group_open_with_a_warning() {
    let fx = Fixture::new();
    // 500 distinct ts, 3000 rows of one ts, 500 distinct again.
    let ts: Vec<i64> = (0..4000)
        .map(|i| match i {
            0..500 => i,
            500..3500 => 500,
            _ => i - 2999,
        })
        .collect();
    let a = fx.write("a.parquet", sorted().row_group(events(&ts, 0)));
    let total = summaries(std::slice::from_ref(&a)).files[0].row_groups[0].uncompressed_bytes;
    let target = total / 4;
    let args = ["--file-target", "1GiB", "--row-group-target", &arg(target)];
    let (paths, m) = write_ok(&fx, "tie", &args, std::slice::from_ref(&a));
    assert_eq!(rows(&paths), rows(std::slice::from_ref(&a)));
    check_sorted_outputs(&paths);
    let md = footer(&paths[0]);
    let counts: Vec<i64> = md.row_groups().iter().map(|rg| rg.num_rows()).collect();
    // The first row group reaches the target inside the tie, and goes on to its end.
    assert_eq!(counts[0], 3500, "{counts:?}");
    assert_eq!(counts.iter().sum::<i64>(), 4000);
    let held = md.row_group(0).total_byte_size() as u64;
    assert!(held > 2 * target);
    let w: Vec<_> = m
        .warnings
        .iter()
        .map(|w| (w.kind, w.input, w.row_group))
        .collect();
    assert_eq!(w, [("resized_row_group_over_max", Some(0), Some(0))]);
    assert!(
        m.warnings[0].detail.contains("ties"),
        "{}",
        m.warnings[0].detail
    );
}

#[test]
fn rows_out_of_the_declared_order_are_refused() {
    let fx = Fixture::new();
    // The row group's bounds are in order, but its rows aren't.
    let a = fx.write("a.parquet", sorted().row_group(events(&[0, 5, 3, 9], 0)));
    let (out, staging) = dirs(&fx, "unsorted");
    let args = ["--row-group-target", "4B", "--row-group-min", "1"];
    let err = run(&options(&out, &staging, &args, &[a]), &mut |_| {}).unwrap_err();
    assert_eq!(err.exit_code(), 3, "{err}");
    assert!(err.to_string().contains("decreases"), "{err}");
    assert!(listing(&out).is_empty() && listing(&staging).is_empty());
}

/// An input whose one row group holds a `body` of `big` bytes at row 20 of 50.
fn big_value_input(fx: &Fixture, name: &str, big: usize) -> PathBuf {
    let batch = events(&ts(0, 50), 0);
    let bodies = (0..50)
        .map(|i| {
            Some(if i == 20 {
                "v".repeat(big)
            } else {
                format!("body {i}")
            })
        })
        .collect();
    fx.write(
        name,
        sorted()
            .compression(Compression::SNAPPY)
            .row_group(with_bodies(&batch, bodies)),
    )
}

#[test]
fn a_giant_value_inside_a_run_gets_a_row_group_of_its_own() {
    let fx = Fixture::new();
    // 6 MiB, scaled down from the workload's 450 MB, against a 1 MiB target.
    let a = big_value_input(&fx, "a.parquet", 6 << 20);
    let args = [
        "--file-target",
        "1GiB",
        "--row-group-target",
        "1MiB",
        "--memory-limit",
        "1GiB",
    ];
    let (paths, m) = write_ok(&fx, "giant", &args, std::slice::from_ref(&a));
    assert_eq!(rows(&paths), rows(std::slice::from_ref(&a)));
    check_sorted_outputs(&paths);
    let md = footer(&paths[0]);
    let counts: Vec<i64> = md.row_groups().iter().map(|rg| rg.num_rows()).collect();
    assert_eq!(counts, [20, 1, 29]);
    let w: Vec<_> = m.warnings.iter().map(|w| w.kind).collect();
    assert_eq!(w, ["row_group_over_max"]);
    assert!(
        m.warnings[0].detail.contains("single row"),
        "{}",
        m.warnings[0].detail
    );
    // Snappy has no level: the resized chunks keep it.
    assert!(
        md.row_groups()
            .iter()
            .flat_map(|rg| rg.columns())
            .all(|c| c.compression_codec() == CompressionCodec::SNAPPY)
    );
}

#[test]
fn a_single_row_over_the_maximum_is_copied_and_its_neighbours_resized() {
    let fx = Fixture::new();
    let big = {
        let batch = events(&[100], 100);
        with_bodies(&batch, vec![Some("w".repeat(1 << 20))])
    };
    let a = fx.write(
        "a.parquet",
        sorted()
            .row_groups((0..4).map(|k| events(&ts(k * 25, k * 25 + 25), k * 25)))
            .row_group(big)
            .row_groups((5..9).map(|k| events(&ts(k * 25 + 1, k * 25 + 26), k * 25))),
    );
    let s = summaries(std::slice::from_ref(&a));
    let small = s.files[0].row_groups[0].uncompressed_bytes;
    // Small row groups are a sixteenth of the target; the giant row is far over the maximum.
    let target = small * 16;
    assert!(s.files[0].row_groups[4].uncompressed_bytes > 2 * target);
    let args = ["--file-target", "1GiB", "--row-group-target", &arg(target)];
    let (paths, m) = write_ok(&fx, "single", &args, std::slice::from_ref(&a));
    assert_eq!(rows(&paths), rows(std::slice::from_ref(&a)));
    check_sorted_outputs(&paths);
    let modes: Vec<(Vec<usize>, SourceMode)> = m.outputs[0]
        .sources
        .iter()
        .map(|s| (s.row_groups.clone(), s.mode))
        .collect();
    assert_eq!(
        modes,
        [
            (vec![0, 1, 2, 3], SourceMode::Reencoded),
            (vec![4], SourceMode::Copied),
            (vec![5, 6, 7, 8], SourceMode::Reencoded),
        ]
    );
    assert_eq!(footer(&paths[0]).num_row_groups(), 3);
    let w: Vec<_> = m.warnings.iter().map(|w| (w.kind, w.row_group)).collect();
    assert_eq!(w, [("row_group_over_max", Some(4))]);
}

#[test]
fn a_resized_chunk_has_a_feature_only_if_all_its_sources_had_it() {
    let fx = Fixture::new();
    // a and b: a page index and a bloom filter on `id`; c: neither. Row groups of 100 rows: 4
    // in a and b, 6 in c.
    let file = |name: &str, first: i64, count: i64, features: bool| {
        let mut b = sorted();
        if features {
            b = b.bloom_filter("id");
        } else {
            b = b.page_index(false);
        }
        fx.write(
            name,
            b.row_groups((0..count).map(|k| {
                let start = first + k * 100;
                events_nulls(&ts(start, start + 100), start)
            })),
        )
    };
    let inputs = vec![
        file("a.parquet", 0, 4, true),
        file("b.parquet", 400, 4, true),
        file("c.parquet", 800, 6, false),
    ];
    let s = summaries(&inputs);
    let rg = s.files[0].row_groups[0].uncompressed_bytes;
    // Each source row group a fifth of the target, below the minimum: 14 make 3 row groups of
    // about 467 rows, one of a and b, one across b and c, one of c.
    let target = rg * 5;
    let args = ["--file-target", "1GiB", "--row-group-target", &arg(target)];
    let (paths, _) = write_ok(&fx, "features", &args, &inputs);
    assert_eq!(rows(&paths), rows(&inputs));
    let md = footer(&paths[0]);
    let out = File::open(&paths[0]).unwrap();
    let mut first_row = 0i64;
    let mut seen = (false, false, false);
    for (r, rg) in md.row_groups().iter().enumerate() {
        let range = first_row..first_row + rg.num_rows();
        first_row = range.end;
        // Row i comes from a or b for i < 800, from c after.
        let all_ab = range.end <= 800;
        let any_ab = range.start < 800;
        seen = (
            seen.0 || all_ab,
            seen.1 || (any_ab && !all_ab),
            seen.2 || !any_ab,
        );
        let pi = md.page_index().unwrap();
        for c in 0..rg.num_columns() {
            assert_eq!(
                pi.column_index(r, c).is_some(),
                all_ab,
                "row group {r}, column {c}"
            );
            assert_eq!(
                pi.offset_index(r, c).is_some(),
                all_ab,
                "row group {r}, column {c}"
            );
        }
        let id = rg.column(leaf::ID as usize);
        assert_eq!(id.bloom_filter_offset().is_some(), all_ab, "row group {r}");
        if all_ab {
            let bloom = Sbbf::read_from_column_chunk(id, &out).unwrap().unwrap();
            assert!(range.clone().all(|i| bloom.check(&i)), "row group {r}");
        }
        // Statistics everywhere: every source had them.
        assert!(rg.columns().iter().all(|c| c.statistics().is_some()));
    }
    let counts: Vec<i64> = md.row_groups().iter().map(|rg| rg.num_rows()).collect();
    assert_eq!(
        seen,
        (true, true, true),
        "the plan should mix sources: {counts:?}"
    );
}

/// The bitset bytes of row group `r`'s `id` bloom filter in `path`.
fn bloom_bytes(path: &Path, md: &ParquetMetaData, r: usize) -> usize {
    let id = md.row_group(r).column(leaf::ID as usize);
    let f = Sbbf::read_from_column_chunk(id, &File::open(path).unwrap())
        .unwrap()
        .expect("a bloom filter");
    f.num_blocks() * 32
}

#[test]
fn bloom_filters_are_sized_from_the_sources_and_answer_for_every_value() {
    let fx = Fixture::new();
    let a = fx.write(
        "a.parquet",
        sorted()
            .bloom_filter("id")
            .row_group(events(&ts(0, 4000), 0)),
    );
    let total = summaries(std::slice::from_ref(&a)).files[0].row_groups[0].uncompressed_bytes;
    let src_md = footer(&a);
    let source = bloom_bytes(&a, &src_md, 0);
    let target = arg(total / 4);
    let base = ["--file-target", "1GiB", "--row-group-target", &target];

    // Split: each row group's filter is the source's in proportion to its rows.
    let (paths, _) = write_ok(&fx, "bloom-split", &base, std::slice::from_ref(&a));
    let md = footer(&paths[0]);
    assert_eq!(md.num_row_groups(), 4);
    let mut first = 0i64;
    let mut default_sizes = Vec::new();
    for r in 0..md.num_row_groups() {
        let n = md.row_group(r).num_rows();
        let expected = bitset_bytes(source as u128 * n as u128 / 4000);
        let got = bloom_bytes(&paths[0], &md, r);
        assert_eq!(
            got, expected,
            "row group {r}: {n} rows of a {source}-byte source"
        );
        let id = md.row_group(r).column(leaf::ID as usize);
        let f = Sbbf::read_from_column_chunk(id, &File::open(&paths[0]).unwrap())
            .unwrap()
            .unwrap();
        assert!((first..first + n).all(|i| f.check(&i)));
        first += n;
        default_sizes.push(got);
    }

    // Merge: four row groups with filters become one whose filter is their sum.
    let b = fx.write(
        "b.parquet",
        sorted()
            .bloom_filter("id")
            .row_groups((0..4).map(|k| events(&ts(k * 100, k * 100 + 100), k * 100))),
    );
    let b_md = footer(&b);
    let sum: usize = (0..4).map(|r| bloom_bytes(&b, &b_md, r)).sum();
    let rg = summaries(std::slice::from_ref(&b)).files[0].row_groups[0].uncompressed_bytes;
    // Each a fifth of the target, below the minimum.
    let args = ["--file-target", "1GiB", "--row-group-target", &arg(rg * 5)];
    let (paths, _) = write_ok(&fx, "bloom-merge", &args, std::slice::from_ref(&b));
    let md = footer(&paths[0]);
    assert_eq!(md.num_row_groups(), 1);
    assert_eq!(bloom_bytes(&paths[0], &md, 0), bitset_bytes(sum as u128));

    // The overrides size it otherwise: a lower probability takes more, few values less.
    let sizes = |name: &str, extra: &[&str]| {
        let args: Vec<&str> = base.iter().chain(extra).copied().collect();
        let (paths, _) = write_ok(&fx, name, &args, std::slice::from_ref(&a));
        let md = footer(&paths[0]);
        let mut first = 0i64;
        (0..md.num_row_groups())
            .map(|r| {
                let n = md.row_group(r).num_rows();
                let id = md.row_group(r).column(leaf::ID as usize);
                let f = Sbbf::read_from_column_chunk(id, &File::open(&paths[0]).unwrap())
                    .unwrap()
                    .unwrap();
                assert!((first..first + n).all(|i| f.check(&i)), "{name}");
                first += n;
                f.num_blocks() * 32
            })
            .collect::<Vec<_>>()
    };
    let precise = sizes("bloom-fpp", &["--bloom-fpp", "0.000001"]);
    let few = sizes("bloom-ndv", &["--bloom-ndv", "100"]);
    for r in 0..4 {
        assert!(
            precise[r] > default_sizes[r],
            "{precise:?} {default_sizes:?}"
        );
        assert!(few[r] < default_sizes[r], "{few:?} {default_sizes:?}");
    }
}

#[test]
fn outputs_are_byte_identical_whatever_the_thread_count_and_cut_the_same_whatever_the_batch() {
    let fx = Fixture::new();
    let ts: Vec<i64> = (0..3000).map(|i| i / 2).collect();
    let a = fx.write(
        "a.parquet",
        sorted()
            .compression(Compression::SNAPPY)
            .row_group(events_nulls(&ts[..2000], 0))
            .row_group(events_nulls(&ts[2000..2100], 2000))
            .row_group(events_nulls(&ts[2100..], 2100)),
    );
    let total: u64 = summaries(std::slice::from_ref(&a)).files[0]
        .row_groups
        .iter()
        .map(|rg| rg.uncompressed_bytes)
        .sum();
    let target = arg(total / 5);
    let common = ["--file-target", "1GiB", "--row-group-target", &target];
    let runs: [&[&str]; 4] = [
        &["--threads", "1"],
        &["--threads", "8"],
        &["--threads", "8"],
        // A budget too small for a full batch: one row per batch.
        &["--threads", "8", "--memory-limit", "400MiB"],
    ];
    let mut results = Vec::new();
    for (k, extra) in runs.iter().enumerate() {
        let args: Vec<&str> = common.iter().chain(extra.iter()).copied().collect();
        let (out, staging) = dirs(&fx, &format!("run{k}"));
        let mut batch = Vec::new();
        let m = run(
            &options(&out, &staging, &args, std::slice::from_ref(&a)),
            &mut |e| {
                if let Event::Staged(s) = e {
                    batch.push(s.batch_bytes);
                }
            },
        )
        .unwrap();
        let path = out.join(m.outputs[0].name.as_ref().unwrap());
        let md = footer(&path);
        let cuts: Vec<i64> = md.row_groups().iter().map(|rg| rg.num_rows()).collect();
        results.push((std::fs::read(&path).unwrap(), cuts, batch, path));
    }
    assert_eq!(results[3].2, [0], "the small budget decodes row by row");
    assert!(results[0].1.len() >= 4, "{:?}", results[0].1);
    for (k, r) in results.iter().enumerate().skip(1) {
        assert_eq!(r.1, results[0].1, "run {k}'s cut points differ");
        assert_eq!(
            rows(std::slice::from_ref(&r.3)),
            rows(std::slice::from_ref(&a))
        );
    }
    for k in 1..3 {
        assert!(
            results[k].0 == results[0].0,
            "run {k}'s output differs from run 0's"
        );
    }
}

#[test]
fn a_plan_mixes_kept_files_copies_one_to_one_reencodes_and_resize_runs() {
    let fx = Fixture::new();
    let zstd = Compression::ZSTD(ZstdLevel::try_new(3).unwrap());
    let n = 400i64;
    // k: kept. x: [zstd 3n/8], copied. y: [snappy n], re-encoded one to one. z: [zstd 4n][zstd
    // n/8][zstd n/8], resized together.
    let k = fx.write(
        "k.parquet",
        sorted().compression(zstd).row_group(events(&ts(0, n), 0)),
    );
    let mut start = n;
    let mut next = |rows: i64| {
        let b = events_nulls(&ts(start, start + rows), start);
        start += rows;
        b
    };
    // Within the row-group bounds, but too small a file to keep.
    let x = fx.write(
        "x.parquet",
        sorted().compression(zstd).row_group(next(3 * n / 8)),
    );
    let y = fx.write(
        "y.parquet",
        sorted().compression(Compression::SNAPPY).row_group(next(n)),
    );
    let z = fx.write(
        "z.parquet",
        sorted()
            .compression(zstd)
            .row_group(next(4 * n))
            .row_group(next(n / 8))
            .row_group(next(n / 8)),
    );
    let inputs = vec![k.clone(), x, y, z];
    let s = summaries(&inputs);
    let target = s.files[0].row_groups[0].uncompressed_bytes;
    let kb = std::fs::metadata(&k).unwrap().len();
    let xb = std::fs::metadata(&inputs[1]).unwrap().len();
    assert!(xb < kb);
    let args = [
        "--file-min",
        &arg(xb + 1),
        "--file-target",
        &arg(kb),
        "--file-max",
        &arg(kb * 2),
        "--row-group-target",
        &arg(target),
        "--compression",
        "zstd(3)",
        "--recompress",
        "mismatch",
    ];
    let (paths, m) = write_ok(&fx, "mixed", &args, &inputs);
    assert_eq!(rows(&paths), rows(&inputs));
    check_sorted_outputs(&paths);
    assert_eq!(m.outputs[0].how, How::Hardlink);
    assert!(m.inputs[0].kept);
    let modes: Vec<(usize, Vec<usize>, SourceMode, bool)> = m.outputs[1..]
        .iter()
        .flat_map(|o| &o.sources)
        .map(|s| (s.input, s.row_groups.clone(), s.mode, s.staging.is_some()))
        .collect();
    // The resized run may be split across outputs; merge its entries for the comparison.
    let mut merged: Vec<(usize, Vec<usize>, SourceMode, bool)> = Vec::new();
    for e in modes {
        match merged.last_mut() {
            Some(l) if l.0 == e.0 && l.2 == e.2 && l.3 == e.3 => {
                for r in e.1 {
                    if !l.1.contains(&r) {
                        l.1.push(r);
                    }
                }
            }
            _ => merged.push(e),
        }
    }
    assert_eq!(
        merged,
        [
            (1, vec![0], SourceMode::Copied, false),
            (2, vec![0], SourceMode::Reencoded, true),
            (3, vec![0, 1, 2], SourceMode::Reencoded, true),
        ]
    );
    for p in &paths {
        let md = footer(p);
        assert!(
            md.row_groups()
                .iter()
                .flat_map(|rg| rg.columns())
                .all(|c| c.compression_codec() == CompressionCodec::ZSTD)
        );
    }
    // z's run of 4n + n/8 + n/8 rows aimed at n's size: about four row groups.
    let resized: usize = paths[1..]
        .iter()
        .map(|p| footer(p).num_row_groups())
        .sum::<usize>()
        - 2;
    assert!((3..=5).contains(&resized), "{resized}");
}

#[test]
fn resizing_runs_with_different_codecs_and_no_compression_is_a_usage_error() {
    let fx = Fixture::new();
    let a = fx.write(
        "a.parquet",
        sorted()
            .compression(Compression::SNAPPY)
            .row_group(events(&ts(0, 50), 0)),
    );
    let b = fx.write(
        "b.parquet",
        sorted()
            .compression(Compression::LZ4_RAW)
            .row_group(events(&ts(50, 100), 50)),
    );
    let (out, staging) = dirs(&fx, "codecs");
    let args = ["--row-group-target", "1GiB"];
    let err = run(&options(&out, &staging, &args, &[a, b]), &mut |_| {}).unwrap_err();
    assert_eq!(err.exit_code(), 2, "{err}");
    assert!(err.to_string().contains("pass --compression"), "{err}");
}
