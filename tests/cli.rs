//! The built binary's exit codes (`docs/spec.md`, "Exit codes").

mod common;

use std::process::{Command, Output};

use common::{Fixture, ascending, events, events_file, leaf};

fn run(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_parquet-resize"))
        .args(args)
        .output()
        .expect("run parquet-resize")
}

fn stderr(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}

#[test]
fn usage_errors_exit_2() {
    let out = run(&["plan"]);
    assert_eq!(out.status.code(), Some(2), "{}", stderr(&out));
    let out = run(&["plan", "--file-target", "lots", "a.parquet"]);
    assert_eq!(out.status.code(), Some(2), "{}", stderr(&out));
    // A check across options, made after clap.
    let out = run(&[
        "plan",
        "--file-target",
        "100MiB",
        "--file-min",
        "200MiB",
        "a.parquet",
    ]);
    assert_eq!(out.status.code(), Some(2), "{}", stderr(&out));
    assert!(stderr(&out).contains("--file-min"));
    assert!(out.stdout.is_empty());
}

#[test]
fn help_exits_0() {
    let out = run(&["--help"]);
    assert_eq!(out.status.code(), Some(0));
    let out = run(&["write", "--help"]);
    assert_eq!(out.status.code(), Some(0));
    assert!(String::from_utf8_lossy(&out.stdout).contains("--out-dir"));
}

#[test]
fn refused_inputs_exit_3() {
    let fx = Fixture::new();
    let sorted = || events_file().sorting(ascending(&[leaf::TS]));
    let a = fx.write("a.parquet", sorted().row_group(events(&[10, 20], 0)));
    let b = fx.write("b.parquet", sorted().row_group(events(&[1, 5], 2)));
    let out = run(&["plan", a.to_str().unwrap(), b.to_str().unwrap()]);
    assert_eq!(out.status.code(), Some(3), "{}", stderr(&out));
    assert!(stderr(&out).contains("out of order"), "{}", stderr(&out));
}

#[test]
fn unknown_sort_column_exits_2() {
    let fx = Fixture::new();
    let a = fx.write("a.parquet", events_file().row_group(events(&[1], 0)));
    let out = run(&["plan", "--sort-column", "nope", a.to_str().unwrap()]);
    assert_eq!(out.status.code(), Some(2), "{}", stderr(&out));
}

#[test]
fn missing_input_exits_5() {
    let fx = Fixture::new();
    let absent = fx.path("absent.parquet");
    let out = run(&["plan", absent.to_str().unwrap()]);
    assert_eq!(out.status.code(), Some(5), "{}", stderr(&out));
}

#[test]
fn plan_prints_the_manifest_and_exits_0() {
    let fx = Fixture::new();
    let sorted = || events_file().sorting(ascending(&[leaf::TS]));
    let a = fx.write("a.parquet", sorted().row_group(events(&[1, 5], 0)));
    let b = fx.write("b.parquet", sorted().row_group(events(&[10, 20], 2)));
    let out = run(&["plan", a.to_str().unwrap(), b.to_str().unwrap()]);
    let err = stderr(&out);
    assert_eq!(out.status.code(), Some(0), "{err}");
    assert!(err.contains("read 2 input(s): 4 rows"), "{err}");
    assert!(err.contains("sort order ts"), "{err}");
    assert!(err.contains("planned 1 output(s)"), "{err}");
    let manifest = String::from_utf8(out.stdout).unwrap();
    assert!(manifest.starts_with("{\n  \"settings\": {"), "{manifest}");
}

#[test]
fn write_writes_the_outputs_and_prints_the_manifest() {
    let fx = Fixture::new();
    let a = fx.write("a.parquet", events_file().row_group(events(&[1, 5], 0)));
    let out_dir = fx.path("out");
    std::fs::create_dir(&out_dir).unwrap();
    let args = [
        "write",
        "--out-dir",
        out_dir.to_str().unwrap(),
        "--name",
        "p{}.parquet",
        a.to_str().unwrap(),
    ];
    let out = run(&args);
    let err = stderr(&out);
    assert_eq!(out.status.code(), Some(0), "{err}");
    assert!(err.contains("planned 1 output(s)"), "{err}");
    assert!(
        err.contains("wrote p1.parquet (rewritten): 1 row group(s)"),
        "{err}"
    );
    let manifest: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let output = &manifest["outputs"][0];
    assert_eq!(output["how"], "rewritten");
    assert_eq!(output["estimated"], false);
    let bytes = std::fs::metadata(out_dir.join("p1.parquet")).unwrap().len();
    assert_eq!(output["bytes"], bytes);

    // The output exists now: a second run is refused, and changes nothing.
    let out = run(&args);
    assert_eq!(out.status.code(), Some(2), "{}", stderr(&out));
    assert!(stderr(&out).contains("already exist"), "{}", stderr(&out));
    assert!(out.stdout.is_empty());
    assert_eq!(
        std::fs::metadata(out_dir.join("p1.parquet")).unwrap().len(),
        bytes
    );
    assert_eq!(std::fs::read_dir(&out_dir).unwrap().count(), 1);
}

#[test]
fn write_that_resizes_exits_0() {
    let fx = Fixture::new();
    let a = fx.write("a.parquet", events_file().row_group(events(&[1, 5], 0)));
    let out_dir = fx.path("out");
    std::fs::create_dir(&out_dir).unwrap();
    let out = run(&[
        "write",
        "--out-dir",
        out_dir.to_str().unwrap(),
        "--name",
        "p{}.parquet",
        // Far below the row group's size: it is split.
        "--row-group-target",
        "4B",
        "--row-group-min",
        "1",
        a.to_str().unwrap(),
    ]);
    let err = stderr(&out);
    assert_eq!(out.status.code(), Some(0), "{err}");
    assert!(
        err.contains("staged run 1/1 (input 0): 2 row group(s)"),
        "{err}"
    );
    let m: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(m["outputs"][0]["row_groups"], 2);
    assert_eq!(m["outputs"][0]["sources"][0]["mode"], "reencoded");
    let names: Vec<_> = std::fs::read_dir(&out_dir)
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert_eq!(names, ["p1.parquet"]);
}

#[test]
fn resizing_a_codec_with_a_level_needs_compression_exit_2() {
    let fx = Fixture::new();
    let a = fx.write(
        "a.parquet",
        events_file()
            .compression(parquet::basic::Compression::ZSTD(
                parquet::basic::ZstdLevel::try_new(3).unwrap(),
            ))
            .row_group(events(&[1, 5], 0)),
    );
    // The row group is split, and its zstd level is not in the file.
    let out = run(&[
        "plan",
        "--row-group-target",
        "4B",
        "--row-group-min",
        "1",
        a.to_str().unwrap(),
    ]);
    let err = stderr(&out);
    assert_eq!(out.status.code(), Some(2), "{err}");
    assert!(err.contains("pass --compression"), "{err}");
    assert!(out.stdout.is_empty());
}

#[test]
fn plan_and_write_both_refuse_column_orders_the_writer_cant_keep() {
    let fx = Fixture::new();
    let a = fx.write("a.parquet", events_file().row_group(events(&[1, 5], 0)));
    common::tamper::drop_column_orders(&a, 6);
    let out_dir = fx.path("out");
    std::fs::create_dir(&out_dir).unwrap();
    let plan = run(&["plan", "--file-target", "1GiB", a.to_str().unwrap()]);
    let write = run(&[
        "write",
        "--out-dir",
        out_dir.to_str().unwrap(),
        "--name",
        "p{}.parquet",
        a.to_str().unwrap(),
    ]);
    for out in [plan, write] {
        let err = stderr(&out);
        assert_eq!(out.status.code(), Some(3), "{err}");
        assert!(err.contains("declare no column orders"), "{err}");
        assert!(out.stdout.is_empty());
    }
    assert_eq!(std::fs::read_dir(&out_dir).unwrap().count(), 0);
}
