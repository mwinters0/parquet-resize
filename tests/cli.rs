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
fn write_plans_then_stops() {
    let fx = Fixture::new();
    let a = fx.write("a.parquet", events_file().row_group(events(&[1, 5], 0)));
    let out_dir = fx.path("out");
    let out = run(&[
        "write",
        "--out-dir",
        out_dir.to_str().unwrap(),
        "--name",
        "p{}.parquet",
        a.to_str().unwrap(),
    ]);
    let err = stderr(&out);
    assert!(err.contains("planned 1 output(s)"), "{err}");
    assert!(err.contains("writing is not implemented yet"), "{err}");
    assert_eq!(out.status.code(), Some(1), "{err}");
    assert!(out.stdout.is_empty());
}
