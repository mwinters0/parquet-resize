//! Planning over real footers (`docs/spec.md`, "Planning", "Re-encoding" and "Manifest"): which
//! inputs are kept, how row groups are classified, where runs are cut, and the manifest the
//! binary prints.

mod common;

use std::path::{Path, PathBuf};
use std::process::{Command, Output as ProcessOutput};

use clap::Parser;
use common::{Fixture, ascending, events, events_file, leaf};
use parquet::basic::{Compression, ZstdLevel};
use parquet_resize::Options;
use parquet_resize::cli::Cli;
use parquet_resize::footers::{Inputs, RowGroupId, read_inputs};
use parquet_resize::limits::{MemoryLimit, MemorySource, memory_budget};
use parquet_resize::plan::classify::resized_count;
use parquet_resize::plan::{DecodeKind, OutputKind, Plan, RowGroupMode, UnitSource, WarningKind};
use serde_json::Value;

/// Timestamps `start..end`, one per row.
fn ts(start: i64, end: i64) -> Vec<i64> {
    (start..end).collect()
}

fn id(input: usize, row_group: usize) -> RowGroupId {
    RowGroupId { input, row_group }
}

fn sorted() -> common::FileBuilder {
    events_file().sorting(ascending(&[leaf::TS]))
}

fn bytes(path: &Path) -> u64 {
    std::fs::metadata(path).unwrap().len()
}

fn options(args: &[String], inputs: &[PathBuf]) -> Options {
    let argv = ["parquet-resize".to_owned(), "plan".to_owned()]
        .into_iter()
        .chain(args.iter().cloned())
        .chain(inputs.iter().map(|p| p.to_str().unwrap().to_owned()));
    Cli::try_parse_from(argv).unwrap().into_options().unwrap()
}

fn plan(args: &[String], paths: &[PathBuf]) -> (Inputs, Plan) {
    let options = options(args, paths);
    let inputs = read_inputs(paths, &options.sort).unwrap();
    let plan = Plan::estimate(&inputs, &options);
    check_coverage(&inputs, &plan);
    (inputs, plan)
}

/// Every non-empty row group is in exactly one output, in data order.
fn check_coverage(inputs: &Inputs, plan: &Plan) {
    let mut seen: Vec<RowGroupId> = Vec::new();
    for output in &plan.outputs {
        match &output.kind {
            OutputKind::Kept { input } => seen.extend(
                inputs.files[*input]
                    .row_groups
                    .iter()
                    .enumerate()
                    .filter(|(_, rg)| !rg.is_empty())
                    .map(|(r, _)| id(*input, r)),
            ),
            OutputKind::Rewritten { units } => {
                for u in &plan.units[units.clone()] {
                    for s in &u.sources {
                        if seen.last() != Some(s) {
                            seen.push(*s);
                        }
                    }
                }
            }
        }
    }
    let expected: Vec<RowGroupId> = inputs.non_empty_row_groups().map(|(id, _)| id).collect();
    assert_eq!(seen, expected);
    let rows: u64 = plan
        .outputs
        .iter()
        .map(|o| match &o.kind {
            OutputKind::Kept { input } => inputs.files[*input].rows,
            OutputKind::Rewritten { units } => {
                plan.units[units.clone()].iter().map(|u| u.rows).sum()
            }
        })
        .sum();
    assert_eq!(rows, inputs.files.iter().map(|f| f.rows).sum::<u64>());
}

fn args(list: &[&str]) -> Vec<String> {
    list.iter().map(|s| s.to_string()).collect()
}

fn range_args(min: u64, target: u64, max: u64) -> Vec<String> {
    args(&[
        "--file-min",
        &min.to_string(),
        "--file-target",
        &target.to_string(),
        "--file-max",
        &max.to_string(),
    ])
}

fn kinds(plan: &Plan) -> Vec<String> {
    plan.outputs
        .iter()
        .map(|o| match &o.kind {
            OutputKind::Kept { input } => format!("kept {input}"),
            OutputKind::Rewritten { units } => format!("units {units:?}"),
        })
        .collect()
}

#[test]
fn files_in_range_are_kept_and_a_short_run_merges_into_the_smaller_neighbour() {
    let fx = Fixture::new();
    let a = fx.write("a.parquet", sorted().row_group(events(&ts(0, 300), 0)));
    let b = fx.write("b.parquet", sorted().row_group(events(&ts(300, 310), 300)));
    let c = fx.write("c.parquet", sorted().row_group(events(&ts(310, 710), 310)));
    let (sa, sb, sc) = (bytes(&a), bytes(&b), bytes(&c));
    assert!(sb < sa / 2 && sa < sc);
    let (inputs, plan) = plan(&range_args(sa / 2, sa, 2 * sc), &[a, b, c]);
    assert_eq!(plan.classification.keepable, [true, false, true]);
    // b alone is below the floor, so it merges into a, the smaller neighbour.
    assert_eq!(plan.kept, [false, false, true]);
    assert_eq!(kinds(&plan), ["units 0..2", "kept 2"]);
    assert_eq!(plan.outputs[1].bytes, sc);
    let chunks: u64 = plan.units[..2].iter().map(|u| u.bytes).sum();
    assert!(plan.outputs[0].bytes > chunks, "the footer comes on top");
    assert!(plan.units.iter().all(|u| !u.estimated));
    assert_eq!(inputs.files.len(), 3);
}

#[test]
fn the_whole_input_below_the_floor_is_one_output() {
    let fx = Fixture::new();
    let a = fx.write("a.parquet", sorted().row_group(events(&ts(0, 10), 0)));
    let b = fx.write("b.parquet", sorted().row_group(events(&ts(10, 20), 10)));
    let (_, plan) = plan(&args(&["--file-target", "1GiB"]), &[a, b]);
    assert_eq!(kinds(&plan), ["units 0..2"]);
}

#[test]
fn ties_at_boundaries_prevent_cuts_and_keeping() {
    let fx = Fixture::new();
    // b starts at 99, where a ends.
    let a = fx.write("a.parquet", sorted().row_group(events(&ts(0, 100), 0)));
    let b = fx.write("b.parquet", sorted().row_group(events(&ts(99, 199), 100)));
    let c = fx.write("c.parquet", sorted().row_group(events(&ts(200, 300), 200)));
    let s = bytes(&a);
    let range = range_args(s / 2, s, 10 * s);
    let paths = [a, b, c];
    let (_, plan_) = plan(&range, &paths);
    // a's and b's boundary isn't an eligible cut, so neither is kept, and they can't be cut
    // apart, though two outputs would be nearer the target.
    assert_eq!(plan_.classification.keepable, [false, false, true]);
    assert_eq!(kinds(&plan_), ["units 0..2", "kept 2"]);
    assert!(!plan_.units[1].cut_before);
    assert!(plan_.units[2].cut_before);

    // With no order in force, every file is kept.
    let mut unordered = range.clone();
    unordered.push("--no-sort-order".into());
    let (_, plan_) = plan(&unordered, &paths);
    assert_eq!(kinds(&plan_), ["kept 0", "kept 1", "kept 2"]);
}

#[test]
fn runs_are_cut_at_eligible_boundaries_only() {
    let fx = Fixture::new();
    // Four row groups of 100 rows; the boundary between the second and third ties.
    let a = fx.write(
        "a.parquet",
        sorted()
            .row_group(events(&ts(0, 100), 0))
            .row_group(events(&ts(100, 200), 100))
            .row_group(events(&ts(199, 299), 200))
            .row_group(events(&ts(300, 400), 300)),
    );
    let inputs = read_inputs(
        std::slice::from_ref(&a),
        &options(&[], std::slice::from_ref(&a)).sort,
    )
    .unwrap();
    let rg = inputs.files[0].row_groups[0].compressed_bytes;
    // Aiming at one row group per output: the tie keeps the second and third together.
    let (_, plan) = plan(&range_args(rg / 2, rg, 2 * rg), &[a]);
    assert_eq!(kinds(&plan), ["units 0..1", "units 1..3", "units 3..4"]);
}

#[test]
fn a_codec_change_reencodes_row_groups_one_to_one() {
    let fx = Fixture::new();
    // a is snappy, its two row groups tied at the boundary; b is zstd.
    let a = fx.write(
        "a.parquet",
        sorted()
            .compression(Compression::SNAPPY)
            .row_group(events(&ts(0, 50), 0))
            .row_group(events(&ts(49, 100), 50)),
    );
    let b = fx.write(
        "b.parquet",
        sorted()
            .compression(Compression::ZSTD(ZstdLevel::try_new(1).unwrap()))
            .row_group(events(&ts(100, 150), 101))
            .row_group(events(&ts(150, 200), 151)),
    );
    let lo = bytes(&a).min(bytes(&b));
    let hi = bytes(&a).max(bytes(&b));
    let mut range = range_args(lo / 2, lo, 4 * hi);
    let paths = [a, b];

    // In range, with the inputs' codecs: both kept.
    let (_, p) = plan(&range, &paths);
    assert_eq!(kinds(&p), ["kept 0", "kept 1"]);

    // `always`: every row group is re-encoded, one run per input, and nothing is kept.
    range.extend(args(&["--compression", "zstd(3)"]));
    let (_, p) = plan(&range, &paths);
    assert_eq!(p.classification.keepable, [false, false]);
    let runs: Vec<_> = p
        .classification
        .decode_runs
        .iter()
        .map(|r| (r.row_groups.clone(), r.kind))
        .collect();
    assert_eq!(
        runs,
        [
            (vec![id(0, 0), id(0, 1)], DecodeKind::Recompress),
            (vec![id(1, 0), id(1, 1)], DecodeKind::Recompress),
        ]
    );
    assert!(p.units.iter().all(|u| u.estimated));
    // The staged units keep the source boundaries, and their eligibility.
    assert_eq!(p.units[1].source, UnitSource::Staged { run: 0, index: 1 });
    assert!(!p.units[1].cut_before);
    assert!(p.units[2].cut_before);

    // `mismatch`: only a's snappy row groups are re-encoded, and b is kept.
    range.extend(args(&["--recompress", "mismatch"]));
    let (_, p) = plan(&range, &paths);
    assert_eq!(p.classification.keepable, [false, true]);
    assert_eq!(p.classification.decode_runs.len(), 1);
    assert_eq!(
        p.classification.mode(id(0, 1)),
        RowGroupMode::Decode { run: 0 }
    );
    assert_eq!(p.classification.mode(id(1, 0)), RowGroupMode::Copy);
    assert_eq!(kinds(&p), ["units 0..2", "kept 1"]);
}

#[test]
fn resizing_groups_out_of_bounds_row_groups_into_runs() {
    let fx = Fixture::new();
    // Row groups of 5, 5, 200, 1000, 200 and 5 rows in a, then 5 and 200 in b, then 200 and 5
    // in c.
    let a = fx.write(
        "a.parquet",
        sorted()
            .row_group(events(&ts(0, 5), 0))
            .row_group(events(&ts(5, 10), 5))
            .row_group(events(&ts(10, 210), 10))
            .row_group(events(&ts(210, 1210), 210))
            .row_group(events(&ts(1210, 1410), 1210))
            .row_group(events(&ts(1410, 1415), 1410)),
    );
    let b = fx.write(
        "b.parquet",
        sorted()
            .row_group(events(&ts(1415, 1420), 1415))
            .row_group(events(&ts(1420, 1620), 1420)),
    );
    let c = fx.write(
        "c.parquet",
        sorted()
            .row_group(events(&ts(1620, 1820), 1620))
            .row_group(events(&ts(1820, 1825), 1820)),
    );
    let paths = [a, b, c];
    let inputs = read_inputs(&paths, &options(&[], &paths).sort).unwrap();
    let rg = |i: usize, r: usize| &inputs.files[i].row_groups[r];
    let target = rg(0, 2).uncompressed_bytes;
    let bounds = parquet_resize::options::SizeRange {
        min: target / 2,
        target,
        max: 2 * target,
    };
    assert!(rg(0, 1).uncompressed_bytes < bounds.min);
    assert!(rg(0, 3).uncompressed_bytes > bounds.max);
    let mut list = args(&["--row-group-target", &target.to_string()]);
    list.extend(args(&["--file-target", "1GiB"]));
    let (_, p) = plan(&list, &paths);

    let runs: Vec<_> = p
        .classification
        .decode_runs
        .iter()
        .map(|r| (r.row_groups.clone(), r.kind))
        .collect();
    let resize = |ids: &[RowGroupId]| {
        let u = ids
            .iter()
            .map(|&i| inputs.row_group(i).uncompressed_bytes)
            .sum();
        let r = ids.iter().map(|&i| inputs.row_group(i).rows).sum();
        DecodeKind::Resize {
            row_groups: resized_count(u, r, &bounds),
        }
    };
    let small = [id(0, 0), id(0, 1)];
    let large = [id(0, 3)];
    // a's last row group and b's first are one run across the input boundary.
    let across = [id(0, 5), id(1, 0)];
    assert_eq!(
        runs,
        [
            (small.to_vec(), resize(&small)),
            (large.to_vec(), resize(&large)),
            (across.to_vec(), resize(&across)),
        ]
    );
    assert_eq!(resize(&small), DecodeKind::Resize { row_groups: 1 });
    assert!(matches!(resize(&large), DecodeKind::Resize { row_groups: n } if n >= 3));
    // c's last row group is small, but alone: re-encoding it would change nothing.
    assert_eq!(p.classification.mode(id(2, 1)), RowGroupMode::Copy);
    assert_eq!(p.classification.mode(id(0, 2)), RowGroupMode::Copy);
    assert_eq!(p.classification.mode(id(0, 4)), RowGroupMode::Copy);
    assert_eq!(p.classification.keepable, [false, false, false]);

    // The large row group's staged units split its rows and bytes evenly, and the cuts between
    // them are eligible.
    let staged: Vec<_> = p
        .units
        .iter()
        .filter(|u| matches!(u.source, UnitSource::Staged { run: 1, .. }))
        .collect();
    assert!(staged.len() >= 3);
    assert_eq!(staged.iter().map(|u| u.rows).sum::<u64>(), 1000);
    assert!(staged.iter().all(|u| u.sources == [id(0, 3)]));
    assert!(staged[1..].iter().all(|u| u.cut_before));
    // The run across inputs is staged with the first input.
    let across_unit = p
        .units
        .iter()
        .find(|u| matches!(u.source, UnitSource::Staged { run: 2, .. }))
        .unwrap();
    assert_eq!(across_unit.input, 0);
    assert_eq!(across_unit.sources, across);
}

#[test]
fn a_single_row_over_the_maximum_is_copied_with_a_warning() {
    let fx = Fixture::new();
    let a = fx.write(
        "a.parquet",
        sorted()
            .row_group(events(&[0], 0))
            .row_group(events(&[1, 2, 3], 1))
            .row_group(events(&[4], 4)),
    );
    let list = args(&[
        "--row-group-target",
        "1",
        "--row-group-min",
        "1",
        "--row-group-max",
        "1",
    ]);
    let (_, p) = plan(&list, &[a]);
    assert_eq!(p.classification.single_row_over_max, [id(0, 0), id(0, 2)]);
    assert_eq!(p.classification.mode(id(0, 0)), RowGroupMode::Copy);
    assert_eq!(
        p.classification.decode_runs[0].kind,
        DecodeKind::Resize { row_groups: 3 }
    );
    let warnings: Vec<_> = p
        .warnings
        .iter()
        .map(|w| (w.kind, w.input, w.row_group))
        .collect();
    assert_eq!(
        warnings,
        [
            (WarningKind::RowGroupOverMax, Some(0), Some(0)),
            (WarningKind::RowGroupOverMax, Some(0), Some(2)),
        ]
    );
}

#[test]
fn an_output_over_the_maximum_is_warned_about() {
    let fx = Fixture::new();
    // One row group, far over --file-max.
    let a = fx.write("a.parquet", sorted().row_group(events(&ts(0, 500), 0)));
    let (_, p) = plan(&range_args(10, 100, 200), &[a]);
    assert_eq!(kinds(&p), ["units 0..1"]);
    let w = &p.warnings[0];
    assert_eq!(w.kind, WarningKind::OutputOverMax);
    assert_eq!(
        (w.output, w.input, w.row_group),
        (Some(0), Some(0), Some(0))
    );
    assert!(w.detail.contains("by itself"), "{}", w.detail);

    // Many small row groups, every boundary a tie: too sparse to cut.
    let b = fx.write(
        "b.parquet",
        sorted()
            .row_group(events(&[0, 1], 0))
            .row_group(events(&[1, 1], 2))
            .row_group(events(&[1, 2], 4)),
    );
    let inputs = read_inputs(
        std::slice::from_ref(&b),
        &options(&[], std::slice::from_ref(&b)).sort,
    )
    .unwrap();
    let rg = inputs.files[0]
        .row_groups
        .iter()
        .map(|rg| rg.compressed_bytes)
        .max()
        .unwrap();
    let (_, p) = plan(&range_args(1, rg, rg), &[b]);
    assert_eq!(p.outputs.len(), 1);
    assert_eq!(p.warnings.len(), 1);
    let w = &p.warnings[0];
    assert!(w.detail.contains("eligible cut"), "{}", w.detail);
}

#[test]
fn empty_inputs_give_no_outputs_and_are_never_kept() {
    let fx = Fixture::new();
    let e1 = fx.write("e1.parquet", events_file());
    let e2 = fx.write("e2.parquet", events_file().empty_row_group());
    let (_, p) = plan(&args(&["--file-min", "1"]), &[e1.clone(), e2.clone()]);
    assert!(p.outputs.is_empty());
    assert_eq!(p.kept, [false, false]);

    let a = fx.write("a.parquet", sorted().row_group(events(&ts(0, 100), 0)));
    let c = fx.write(
        "c.parquet",
        sorted()
            .empty_row_group()
            .row_group(events(&ts(100, 200), 100)),
    );
    let s = bytes(&a);
    let (_, p) = plan(&range_args(1, s, 10 * s), &[a, e2, c]);
    assert_eq!(kinds(&p), ["kept 0", "kept 2"]);
}

fn run(list: &[&str]) -> ProcessOutput {
    Command::new(env!("CARGO_BIN_EXE_parquet-resize"))
        .args(list)
        .output()
        .expect("run parquet-resize")
}

fn manifest_of(out: &ProcessOutput) -> Value {
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).expect("the manifest is JSON")
}

fn keys(v: &Value) -> Vec<&str> {
    v.as_object().unwrap().keys().map(String::as_str).collect()
}

#[test]
fn the_manifest_has_the_spec_shape() {
    let fx = Fixture::new();
    let a = fx.write(
        "a.parquet",
        sorted()
            .row_group(events(&ts(0, 100), 0))
            .row_group(events(&ts(100, 200), 100)),
    );
    let b = fx.write("b.parquet", sorted().row_group(events(&ts(200, 210), 200)));
    let (pa, pb) = (a.to_str().unwrap(), b.to_str().unwrap());
    let out = run(&[
        "plan",
        "--name",
        "part{:03}.parquet",
        "--file-target",
        "1GiB",
        "--memory-limit",
        "1GiB",
        "--threads",
        "3",
        pa,
        pb,
    ]);
    let text = String::from_utf8(out.stdout.clone()).unwrap();
    let m = manifest_of(&out);

    // Keys in the spec's order (serde_json's map keeps them sorted, so check the text).
    let at = |key: &str| text.find(&format!("\"{key}\"")).unwrap();
    assert!(at("settings") < at("inputs") && at("inputs") < at("outputs"));
    assert!(at("outputs") < at("warnings"));
    assert!(at("file_target") < at("file_min") && at("memory_budget") < at("threads"));
    let output = &text[at("outputs")..];
    let at = |key: &str| output.find(&format!("\"{key}\"")).unwrap();
    assert!(at("name") < at("how") && at("how") < at("bytes") && at("bytes") < at("estimated"));
    assert!(at("sort_min") < at("sort_max") && at("sort_max") < at("sources"));
    let source = &output[at("sources")..];
    let at = |key: &str| source.find(&format!("\"{key}\"")).unwrap();
    assert!(at("input") < at("row_groups") && at("row_groups") < at("mode"));
    assert_eq!(keys(&m).len(), 4);

    let s = &m["settings"];
    assert_eq!(s["file_target"], 1u64 << 30);
    assert_eq!(s["file_min"], 1u64 << 29);
    assert_eq!(s["file_max"], 1u64 << 31);
    assert!(s["compression"].is_null() && s["recompress"].is_null());
    assert!(s["row_group_resizing"].is_null());
    assert_eq!(s["sort_columns"], serde_json::json!(["ts"]));
    assert_eq!(s["memory_limit"], 1u64 << 30);
    assert_eq!(s["memory_limit_source"], "--memory-limit");
    let budget = memory_budget(&MemoryLimit {
        bytes: 1 << 30,
        source: MemorySource::Stated,
        read_from: None,
    });
    assert_eq!(s["memory_budget"], budget);
    assert_eq!(s["threads"], 3);
    assert_eq!(keys(s).len(), 11);

    let inputs = m["inputs"].as_array().unwrap();
    assert_eq!(inputs.len(), 2);
    assert_eq!(inputs[0]["path"], pa);
    assert_eq!(inputs[0]["bytes"], bytes(&a));
    assert_eq!(inputs[0]["rows"], 200);
    assert_eq!(inputs[0]["row_groups"], 2);
    assert_eq!(inputs[0]["kept"], false);

    let outputs = m["outputs"].as_array().unwrap();
    assert_eq!(outputs.len(), 1);
    let o = &outputs[0];
    assert_eq!(o["name"], "part001.parquet");
    assert_eq!(o["how"], "rewritten");
    assert_eq!(o["estimated"], true);
    assert_eq!(o["rows"], 210);
    assert_eq!(o["row_groups"], 3);
    assert!(o["bytes"].as_u64().unwrap() > 0);
    assert!(o["max_row_group_uncompressed"].as_u64().unwrap() > 0);
    assert!(o["max_page_uncompressed"].as_u64().unwrap() > 0);
    assert_eq!(o["sort_min"], "1970-01-01T00:00:00.000000");
    assert_eq!(o["sort_max"], "1970-01-01T00:00:00.000209");
    assert_eq!(
        o["sources"],
        serde_json::json!([
            {"input": 0, "row_groups": [0, 1], "mode": "copied"},
            {"input": 1, "row_groups": [0], "mode": "copied"},
        ])
    );
    assert_eq!(m["warnings"], serde_json::json!([]));
    // Progress and the summary go to stderr only.
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("planned 1 output(s)"), "{err}");
}

#[test]
fn the_manifest_reports_kept_and_reencoded_outputs() {
    let fx = Fixture::new();
    let a = fx.write(
        "a.parquet",
        sorted()
            .compression(Compression::SNAPPY)
            .row_group(events(&ts(0, 100), 0)),
    );
    let b = fx.write(
        "b.parquet",
        sorted()
            .compression(Compression::SNAPPY)
            .row_group(events(&ts(100, 200), 100))
            .row_group(events(&ts(200, 300), 200)),
    );
    let s = bytes(&a).to_string();
    let max = (bytes(&b) * 4).to_string();
    let (pa, pb) = (a.to_str().unwrap(), b.to_str().unwrap());
    let common = [
        "plan",
        "--file-target",
        &s,
        "--file-min",
        "1",
        "--file-max",
        &max,
        "--memory-limit",
        "1GiB",
        "--no-sort-order",
    ];
    // With the inputs' codec, both are kept, and the plan can't know yet how they will be
    // placed.
    let m = manifest_of(&run(&[&common[..], &[pa, pb]].concat()));
    let o = &m["outputs"][0];
    assert_eq!(o["how"], "kept");
    assert_eq!(o["estimated"], false);
    assert_eq!(o["bytes"], bytes(&a));
    assert!(o["name"].is_null());
    assert!(o.get("sort_min").is_none() && o.get("sort_max").is_none());
    assert!(m["settings"]["sort_columns"].is_null());
    assert_eq!(
        o["sources"],
        serde_json::json!([{"input": 0, "row_groups": [0], "mode": "kept"}])
    );
    assert_eq!(m["inputs"][1]["kept"], true);

    // A codec change re-encodes everything.
    let m = manifest_of(&run(&[
        &common[..],
        &[
            "--compression",
            "zstd(3)",
            "--row-group-target",
            "1GiB",
            pa,
            pb,
        ],
    ]
    .concat()));
    assert_eq!(m["settings"]["compression"], "zstd(3)");
    assert_eq!(m["settings"]["recompress"], "always");
    assert_eq!(
        m["settings"]["row_group_resizing"],
        serde_json::json!({"target": 1u64 << 30, "min": 1u64 << 28, "max": 1u64 << 31})
    );
    let modes: Vec<&Value> = m["outputs"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|o| o["sources"].as_array().unwrap())
        .map(|s| &s["mode"])
        .collect();
    assert!(modes.iter().all(|m| *m == "reencoded"), "{modes:?}");
    assert!(m["inputs"][0]["kept"] == false && m["inputs"][1]["kept"] == false);
}

#[test]
fn the_manifest_goes_to_a_file_when_asked() {
    let fx = Fixture::new();
    let a = fx.write("a.parquet", sorted().row_group(events(&ts(0, 10), 0)));
    let path = fx.path("manifest.json");
    let out = run(&[
        "plan",
        "--memory-limit",
        "1GiB",
        "--manifest",
        path.to_str().unwrap(),
        a.to_str().unwrap(),
    ]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(out.stdout.is_empty());
    let m: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(m["outputs"].as_array().unwrap().len(), 1);

    // The same plan prints the same bytes.
    let again = run(&["plan", "--memory-limit", "1GiB", a.to_str().unwrap()]);
    assert_eq!(again.stdout, std::fs::read(&path).unwrap());
}

#[test]
fn all_empty_inputs_plan_zero_outputs_and_exit_0() {
    let fx = Fixture::new();
    let e = fx.write("e.parquet", events_file().empty_row_group());
    let m = manifest_of(&run(&[
        "plan",
        "--memory-limit",
        "1GiB",
        e.to_str().unwrap(),
    ]));
    assert_eq!(m["outputs"], serde_json::json!([]));
    assert_eq!(m["inputs"][0]["kept"], false);
}
