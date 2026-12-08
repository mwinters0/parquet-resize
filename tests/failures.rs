//! The spec's failure cases, through the built binary (`docs/spec.md`, "Exit codes" and
//! "Testing" item 2): out-of-order inputs, a schema mismatch, a missing statistic, nulls in a
//! sort column, an existing output name, a run interrupted by a real SIGINT or SIGTERM (while
//! footers are read, in pass 1 and in pass 2, and a second signal), and a full disk, both
//! refused before writing and filling while writing. Each
//! asserts the exit code, that no file is left under a final name, that no temp or staging file
//! is left, and that the inputs are untouched (bytes and mtime). Also through the binary: the
//! verification failures pass 1 can't be made to produce without a fault, and the reflink and
//! byte-copy fallbacks for kept files.
//!
//! The signal, fault and fallback cases drive the binary with its test hooks
//! (`PARQUET_RESIZE_TEST_HOOKS`, `src/test_hooks.rs`), which only debug builds have: under
//! `--release` those tests are ignored. The full-disk cases mount a small tmpfs in a user and
//! mount namespace (`unshare -rm`), rootless; where user namespaces aren't allowed they are
//! skipped with a message, unless `PARQUET_RESIZE_REQUIRE_TMPFS` is set, which makes that a
//! failure.

mod common;

use std::io::{BufRead, BufReader};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use common::{Fixture, ascending, events, events_file, events_opt, leaf};
use parquet_resize::footers::read_inputs;
use parquet_resize::options::SortRequest;

const BIN: &str = env!("CARGO_BIN_EXE_parquet-resize");
const HOOKS: &str = "PARQUET_RESIZE_TEST_HOOKS";
const NAME: &str = "out{:02}.parquet";
/// The longest a run in these tests may take.
const DEADLINE: Duration = Duration::from_secs(60);

fn sorted() -> common::FileBuilder {
    events_file().sorting(ascending(&[leaf::TS]))
}

fn ts(start: i64, end: i64) -> Vec<i64> {
    (start..end).collect()
}

/// A file's bytes and modification time.
type Snapshot = (Vec<u8>, i64, i64);

fn snapshot(path: &Path) -> Snapshot {
    let m = std::fs::metadata(path).unwrap();
    (std::fs::read(path).unwrap(), m.mtime(), m.mtime_nsec())
}

/// The names in `dir`, sorted.
fn listing(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

fn stderr(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}

/// A failure case: its inputs, as they were, and an output and a staging directory.
struct Case {
    fx: Fixture,
    inputs: Vec<PathBuf>,
    before: Vec<Snapshot>,
    out: PathBuf,
    staging: PathBuf,
}

impl Case {
    /// A case over `inputs`, which are in `fx`.
    fn new(fx: Fixture, inputs: Vec<PathBuf>) -> Self {
        let out = fx.path("out");
        let staging = fx.path("staging");
        std::fs::create_dir(&out).unwrap();
        std::fs::create_dir(&staging).unwrap();
        Case {
            before: inputs.iter().map(|p| snapshot(p)).collect(),
            fx,
            inputs,
            out,
            staging,
        }
    }

    /// `write`'s arguments: into `out` and `staging`, with `extra`, over the inputs.
    fn args_into(&self, out: &Path, staging: &Path, extra: &[&str]) -> Vec<String> {
        let mut args: Vec<String> = vec![
            "write".into(),
            "--out-dir".into(),
            out.to_str().unwrap().into(),
            "--staging-dir".into(),
            staging.to_str().unwrap().into(),
            "--name".into(),
            NAME.into(),
            "--threads".into(),
            "2".into(),
        ];
        args.extend(extra.iter().map(|s| s.to_string()));
        args.extend(self.inputs.iter().map(|p| p.to_str().unwrap().to_owned()));
        args
    }

    fn args(&self, extra: &[&str]) -> Vec<String> {
        self.args_into(&self.out, &self.staging, extra)
    }

    /// Runs `write` with `extra` and the test hooks `hooks`, to the end.
    fn run(&self, extra: &[&str], hooks: &str) -> Output {
        let mut command = Command::new(BIN);
        command.args(self.args(extra));
        if !hooks.is_empty() {
            command.env(HOOKS, hooks);
        }
        command.output().expect("run parquet-resize")
    }

    /// Asserts what a failed run leaves: `out` holds only `existing` (files that were there
    /// before), staging is empty, and the inputs are as they were.
    fn assert_clean(&self, existing: &[&str]) {
        assert_eq!(listing(&self.out), existing, "files left in --out-dir");
        assert!(
            listing(&self.staging).is_empty(),
            "files left in --staging-dir: {:?}",
            listing(&self.staging)
        );
        self.assert_inputs_untouched();
    }

    fn assert_inputs_untouched(&self) {
        for (path, before) in self.inputs.iter().zip(&self.before) {
            assert!(snapshot(path) == *before, "{} changed", path.display());
        }
    }

    /// Asserts a run exited `code`, saying `message` on stderr, and left nothing behind.
    fn assert_failed(&self, out: &Output, code: i32, message: &str) {
        let err = stderr(out);
        assert_eq!(out.status.code(), Some(code), "{err}");
        assert!(err.contains(message), "expected {message:?} in: {err}");
        assert!(out.stdout.is_empty(), "a manifest was printed");
        self.assert_clean(&[]);
    }
}

/// Two sorted inputs of four row groups of 1,000 rows each, and file-size options under which
/// neither is kept and each output holds about two row groups.
fn two_inputs() -> (Case, Vec<String>) {
    let fx = Fixture::new();
    let file = |first: i64| {
        sorted().row_groups((0..4).map(|k| {
            events(
                &ts(first + k * 1000, first + (k + 1) * 1000),
                first + k * 1000,
            )
        }))
    };
    let a = fx.write("a.parquet", file(0));
    let b = fx.write("b.parquet", file(4000));
    let inputs = vec![a, b];
    let summary = read_inputs(&inputs, &SortRequest::Declared).unwrap();
    let rg = summary.files[0].row_groups[0].compressed_bytes;
    let sizes = vec![
        "--file-min".to_owned(),
        rg.to_string(),
        "--file-target".to_owned(),
        (2 * rg).to_string(),
        "--file-max".to_owned(),
        (3 * rg).to_string(),
    ];
    (Case::new(fx, inputs), sizes)
}

fn strs(v: &[String]) -> Vec<&str> {
    v.iter().map(String::as_str).collect()
}

// Refusals: nothing is written.

#[test]
fn out_of_order_inputs_exit_3() {
    let fx = Fixture::new();
    let a = fx.write("a.parquet", sorted().row_group(events(&[10, 20], 0)));
    let b = fx.write("b.parquet", sorted().row_group(events(&[1, 5], 2)));
    let case = Case::new(fx, vec![a, b]);
    let out = case.run(&[], "");
    case.assert_failed(&out, 3, "out of order on sort column `ts`");
}

#[test]
fn a_schema_mismatch_exits_3() {
    let fx = Fixture::new();
    let a = fx.write("a.parquet", sorted().row_group(events(&[1, 5], 0)));
    let other = std::sync::Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
        "ts",
        arrow_schema::DataType::Int64,
        false,
    )]));
    let batch = arrow_array::RecordBatch::try_new(
        other.clone(),
        vec![std::sync::Arc::new(arrow_array::Int64Array::from(vec![
            10, 20,
        ]))],
    )
    .unwrap();
    let b = fx.write(
        "b.parquet",
        common::FileBuilder::new(other).row_group(batch),
    );
    let case = Case::new(fx, vec![a, b]);
    let out = case.run(&[], "");
    case.assert_failed(&out, 3, "has a different schema");
}

#[test]
fn a_missing_statistic_exits_3() {
    let fx = Fixture::new();
    let a = fx.write("a.parquet", sorted().row_group(events(&[1, 5], 0)));
    let b = fx.write(
        "b.parquet",
        sorted().no_statistics("ts").row_group(events(&[10, 20], 2)),
    );
    let case = Case::new(fx, vec![a, b]);
    let out = case.run(&[], "");
    case.assert_failed(&out, 3, "sort column `ts` has no min/max statistics");
}

#[test]
fn nulls_in_a_sort_column_exit_3() {
    let fx = Fixture::new();
    let a = fx.write("a.parquet", sorted().row_group(events(&[1, 5], 0)));
    let b = fx.write(
        "b.parquet",
        sorted().row_group(events_opt(&[Some(10), None, Some(20)], 2)),
    );
    let case = Case::new(fx, vec![a, b]);
    let out = case.run(&[], "");
    case.assert_failed(&out, 3, "sort column `ts` has 1 null(s)");
}

#[test]
fn an_existing_output_or_temp_name_exits_2() {
    let (case, sizes) = two_inputs();
    // The third output's final name, then the second's temp name, exists.
    for existing in ["out03.parquet", ".out02.parquet.tmp"] {
        let path = case.out.join(existing);
        std::fs::write(&path, b"theirs").unwrap();
        let out = case.run(&strs(&sizes), "");
        let err = stderr(&out);
        assert_eq!(out.status.code(), Some(2), "{err}");
        assert!(err.contains(existing), "{err}");
        assert!(out.stdout.is_empty());
        case.assert_clean(&[existing]);
        assert_eq!(std::fs::read(&path).unwrap(), b"theirs");
        std::fs::remove_file(&path).unwrap();
    }
}

// Signals: a real SIGINT or SIGTERM sent to the running binary.

/// A running binary whose stderr is read line by line as it comes.
struct Running {
    child: Child,
    lines: mpsc::Receiver<String>,
    stderr: Vec<String>,
}

impl Running {
    fn spawn(args: &[String], hooks: &str) -> Self {
        let mut child = Command::new(BIN)
            .args(args)
            .env(HOOKS, hooks)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("run parquet-resize");
        let err = child.stderr.take().unwrap();
        let (tx, lines) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(err).lines() {
                let Ok(line) = line else { break };
                if tx.send(line).is_err() {
                    break;
                }
            }
        });
        Running {
            child,
            lines,
            stderr: Vec::new(),
        }
    }

    /// Waits for a line of stderr containing `text`.
    fn wait_for(&mut self, text: &str) {
        let started = Instant::now();
        while started.elapsed() < DEADLINE {
            match self.lines.recv_timeout(Duration::from_millis(100)) {
                Ok(line) => {
                    let found = line.contains(text);
                    self.stderr.push(line);
                    if found {
                        return;
                    }
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }
        }
        let _ = self.child.kill();
        panic!("no {text:?} on stderr: {:#?}", self.stderr);
    }

    fn signal(&self, name: &str) {
        let status = Command::new("kill")
            .args(["-s", name, &self.child.id().to_string()])
            .status()
            .expect("run kill");
        assert!(status.success(), "kill -s {name} failed");
    }

    /// Waits for the process to exit, and returns its status and all of its stderr.
    fn finish(mut self) -> (ExitStatus, String) {
        let started = Instant::now();
        let status = loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                break status;
            }
            if started.elapsed() > DEADLINE {
                let _ = self.child.kill();
                panic!("the run didn't exit: {:#?}", self.stderr);
            }
            std::thread::sleep(Duration::from_millis(10));
        };
        // The reader thread ends with the pipe.
        self.stderr.extend(self.lines.iter());
        (status, self.stderr.join("\n"))
    }
}

/// Stops a run with `signal` once it pauses at `stage`, and checks it exits `code` and leaves
/// nothing behind. Returns what was in `out` and staging at the pause.
fn stop_at(stage: &str, signal: &str, code: i32) -> (Vec<String>, Vec<String>) {
    let (case, sizes) = two_inputs();
    let mut args = strs(&sizes);
    // Re-encodes every row group, so pass 1 has work.
    args.extend(["--compression", "snappy"]);
    let mut run = Running::spawn(&case.args(&args), &format!("pause={stage}"));
    run.wait_for(&format!("test hook: paused at {stage}"));
    let at_pause = (listing(&case.out), listing(&case.staging));
    run.signal(signal);
    let (status, err) = run.finish();
    assert_eq!(status.code(), Some(code), "{err}");
    assert!(
        err.contains(&format!("error: interrupted by SIG{signal}")),
        "{err}"
    );
    case.assert_clean(&[]);
    at_pause
}

#[test]
#[cfg_attr(
    not(debug_assertions),
    ignore = "needs the test hooks of a debug build"
)]
fn a_signal_in_pass_1_exits_130_or_143_and_leaves_nothing_behind() {
    for (signal, code) in [("INT", 130), ("TERM", 143)] {
        let (out, staging) = stop_at("pass1", signal, code);
        assert!(out.is_empty(), "{out:?}");
        assert_eq!(staging.len(), 1, "the staging file exists: {staging:?}");
        assert!(staging[0].ends_with(".staging.parquet"), "{staging:?}");
    }
}

#[test]
#[cfg_attr(
    not(debug_assertions),
    ignore = "needs the test hooks of a debug build"
)]
fn a_signal_in_pass_2_exits_130_or_143_and_leaves_nothing_behind() {
    for (signal, code) in [("INT", 130), ("TERM", 143)] {
        let (out, staging) = stop_at("pass2", signal, code);
        // The first output is written and verified, under its temp name; staging files whose
        // rows it holds are gone, the others not yet.
        assert_eq!(out, [".out01.parquet.tmp"]);
        assert!(!staging.is_empty(), "{staging:?}");
    }
}

#[test]
#[cfg_attr(
    not(debug_assertions),
    ignore = "needs the test hooks of a debug build"
)]
fn a_second_signal_exits_at_once() {
    for (signal, code) in [("INT", 130), ("TERM", 143)] {
        let (case, sizes) = two_inputs();
        let mut run = Running::spawn(&case.args(&strs(&sizes)), "pause=pass2,hold");
        run.wait_for("test hook: paused at pass2");
        run.signal(signal);
        // The first signal has set the flag; the hook holds the run where it is.
        run.wait_for("test hook: stop requested, holding");
        run.signal(signal);
        let (status, err) = run.finish();
        assert_eq!(status.code(), Some(code), "{err}");
        // It exited from the handler, not by returning the error.
        assert!(!err.contains("error: interrupted"), "{err}");
        // Files are left behind, as documented; only the exit code is asserted.
        case.assert_inputs_untouched();
    }
}

#[test]
#[cfg_attr(
    not(debug_assertions),
    ignore = "needs the test hooks of a debug build"
)]
fn a_signal_while_footers_are_read_exits_130_or_143() {
    // Before anything is written, in `write` and in `plan` alike.
    for (mode, signal, code) in [("write", "TERM", 143), ("plan", "INT", 130)] {
        let (case, sizes) = two_inputs();
        let mut args = case.args(&strs(&sizes));
        if mode == "plan" {
            args = std::iter::once("plan".to_owned())
                .chain(case.inputs.iter().map(|p| p.to_str().unwrap().to_owned()))
                .collect();
        }
        let mut run = Running::spawn(&args, "pause=read");
        run.wait_for("test hook: paused at read");
        run.signal(signal);
        let (status, err) = run.finish();
        assert_eq!(status.code(), Some(code), "{mode}: {status}: {err}");
        assert!(
            err.contains(&format!("error: interrupted by SIG{signal}")),
            "{err}"
        );
        assert!(!err.contains("planned"), "{mode} went on to plan: {err}");
        case.assert_clean(&[]);
    }
}

// Verification failures in pass 1 (exit 4), reached through faults.

#[test]
#[cfg_attr(
    not(debug_assertions),
    ignore = "needs the test hooks of a debug build"
)]
fn a_staged_row_group_without_the_sort_order_fails_verification() {
    let (case, sizes) = two_inputs();
    let mut args = strs(&sizes);
    args.extend(["--compression", "snappy"]);
    let out = case.run(&args, "fault=sorting-columns");
    case.assert_failed(&out, 4, "declares sorting_columns None");
}

#[test]
#[cfg_attr(
    not(debug_assertions),
    ignore = "needs the test hooks of a debug build"
)]
fn a_resize_cut_inside_a_tie_fails_verification() {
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
    let total = read_inputs(std::slice::from_ref(&a), &SortRequest::Declared)
        .unwrap()
        .files[0]
        .row_groups[0]
        .uncompressed_bytes;
    let case = Case::new(fx, vec![a]);
    let target = (total / 4).to_string();
    let args = ["--file-target", "1GiB", "--row-group-target", &target];
    // Without the fault, the tie holds a row group open (tests/resize.rs).
    let out = case.run(&args, "fault=cut-in-ties");
    case.assert_failed(&out, 4, "doesn't strictly increase");
}

// Kept files: the fallbacks when a hard link isn't possible.

/// Whether `dir`'s filesystem can reflink (`FICLONE`).
fn can_reflink(dir: &Path) -> bool {
    let (a, b) = (dir.join("probe-a"), dir.join("probe-b"));
    std::fs::write(&a, b"probe").unwrap();
    let ok = rustix::fs::ioctl_ficlone(
        std::fs::File::create(&b).unwrap(),
        std::fs::File::open(&a).unwrap(),
    )
    .is_ok();
    std::fs::remove_file(&a).unwrap();
    std::fs::remove_file(&b).unwrap();
    ok
}

#[test]
#[cfg_attr(
    not(debug_assertions),
    ignore = "needs the test hooks of a debug build"
)]
fn kept_files_fall_back_to_a_reflink_then_a_byte_copy() {
    // In the build's target directory, which is on a filesystem with reflinks if the
    // checkout is (btrfs, XFS); /tmp is often tmpfs, which has none.
    let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let a = sorted()
        .row_group(events(&ts(0, 300), 0))
        .write(&dir.path().join("a.parquet"));
    let size = std::fs::metadata(&a).unwrap().len().to_string();
    let reflinks = can_reflink(dir.path());
    let before = snapshot(&a);
    for (hooks, how) in [
        ("no-hardlink", if reflinks { "reflink" } else { "copy" }),
        ("no-hardlink,no-reflink", "copy"),
    ] {
        let out = dir.path().join(format!("out-{how}"));
        std::fs::create_dir(&out).unwrap();
        let run = Command::new(BIN)
            .args(["write", "--out-dir", out.to_str().unwrap(), "--name", NAME])
            .args(["--file-target", &size, a.to_str().unwrap()])
            .env(HOOKS, hooks)
            .output()
            .unwrap();
        let err = stderr(&run);
        assert_eq!(run.status.code(), Some(0), "{err}");
        assert!(
            err.contains(&format!("wrote out01.parquet (kept, {how})")),
            "{err}"
        );
        let manifest: serde_json::Value = serde_json::from_slice(&run.stdout).unwrap();
        assert_eq!(manifest["outputs"][0]["how"], how, "{manifest}");
        let path = out.join("out01.parquet");
        assert_eq!(listing(&out), ["out01.parquet"]);
        let (i, o) = (
            std::fs::metadata(&a).unwrap(),
            std::fs::metadata(&path).unwrap(),
        );
        assert_ne!(i.ino(), o.ino(), "not a hard link");
        assert_eq!(std::fs::read(&path).unwrap(), before.0);
        assert!(snapshot(&a) == before, "the input changed");
    }
}

// A full disk: a small tmpfs, mounted in a user and mount namespace.

/// Whether a tmpfs can be mounted rootless here (`unshare -rm`). If not, says why the caller
/// is skipped, or fails if `PARQUET_RESIZE_REQUIRE_TMPFS` is set.
fn tmpfs_available(fx: &Fixture) -> bool {
    let dir = fx.path("probe");
    std::fs::create_dir(&dir).unwrap();
    let probe = Command::new("unshare")
        .args(["-rm", "sh", "-c", r#"mount -t tmpfs -o size=4k tmpfs "$0""#])
        .arg(&dir)
        .output();
    let why = match probe {
        Ok(out) if out.status.success() => return true,
        Ok(out) => stderr(&out),
        Err(e) => e.to_string(),
    };
    let why = format!("can't mount a tmpfs in a user namespace (`unshare -rm`): {why}");
    if std::env::var_os("PARQUET_RESIZE_REQUIRE_TMPFS").is_some() {
        panic!("{why}");
    }
    eprintln!("skipped: {why}");
    false
}

/// Run by `sh` in a user and mount namespace: mounts a tmpfs of `$SIZE` at `$MNT`, makes `out`
/// and `staging` in it, and runs its arguments, with stdout and stderr to `$LOG.stdout` and
/// `$LOG.stderr`. If `$FILL` is set, it fills the tmpfs once the run pauses at a test hook, then
/// creates `$RESUME` to resume it. Once the run has exited, it prints the exit code and lists
/// what is left in `out` and `staging`: the tmpfs goes with the namespace.
const IN_NAMESPACE: &str = r#"
set -u
mount -t tmpfs -o size="$SIZE" tmpfs "$MNT" || exit 90
mkdir "$MNT/out" "$MNT/staging" || exit 91
# Emptied before the run starts, not by its redirection: the wait below must never see an
# earlier run's pause line before the shell has opened the file for this one.
: >"$LOG.stdout"; : >"$LOG.stderr"
"$@" >>"$LOG.stdout" 2>>"$LOG.stderr" &
pid=$!
if [ -n "$FILL" ]; then
    while ! grep -q 'test hook: paused at' "$LOG.stderr"; do
        kill -0 "$pid" 2>/dev/null || break
        sleep 0.01
    done
    dd if=/dev/zero of="$MNT/fill" bs=4096 2>/dev/null
    : >"$RESUME"
fi
wait "$pid"
code=$?
rm -f "$MNT/fill"
echo "exit $code"
echo "out:"
ls -A "$MNT/out"
echo "staging:"
ls -A "$MNT/staging"
"#;

/// What a run on a tmpfs did and left.
struct OnTmpfs {
    code: i32,
    stderr: String,
    stdout: Vec<u8>,
    out: Vec<String>,
    staging: Vec<String>,
}

/// Runs `write` with `args` and the test hooks `hooks` on a tmpfs of `size` mounted at the
/// case's `mnt` ([`IN_NAMESPACE`]), filling the tmpfs at the hook's pause if `fill`.
fn on_tmpfs(case: &Case, size: &str, args: &[String], hooks: &str, fill: bool) -> OnTmpfs {
    let mnt = case.fx.path("mnt");
    let log = case.fx.path("log");
    let resume = case.fx.path("resume");
    // A resume file left by an earlier run would end the pause before it begins.
    let _ = std::fs::remove_file(&resume);
    let hooks = format!("{hooks},resume={}", resume.display());
    let run = Command::new("unshare")
        .args(["-rm", "sh", "-c", IN_NAMESPACE, "sh", BIN])
        .args(args)
        .env("MNT", &mnt)
        .env("SIZE", size)
        .env("LOG", &log)
        .env("RESUME", &resume)
        .env("FILL", if fill { "1" } else { "" })
        .env(HOOKS, hooks.trim_start_matches(','))
        .output()
        .unwrap();
    let report = String::from_utf8_lossy(&run.stdout).into_owned();
    let stderr = std::fs::read_to_string(log.with_extension("stderr")).unwrap_or_default();
    assert!(
        run.status.success(),
        "the namespace script failed ({}): {}{report}\n{stderr}",
        run.status,
        String::from_utf8_lossy(&run.stderr)
    );
    let mut lines = report.lines();
    let code: i32 = lines
        .next()
        .and_then(|l| l.strip_prefix("exit "))
        .and_then(|c| c.parse().ok())
        .unwrap_or_else(|| panic!("no exit code in {report}"));
    let rest: Vec<&str> = lines.collect();
    let split = rest.iter().position(|l| *l == "staging:").unwrap();
    assert_eq!(rest[0], "out:");
    OnTmpfs {
        code,
        stderr,
        stdout: std::fs::read(log.with_extension("stdout")).unwrap_or_default(),
        out: rest[1..split].iter().map(|s| s.to_string()).collect(),
        staging: rest[split + 1..].iter().map(|s| s.to_string()).collect(),
    }
}

impl OnTmpfs {
    /// Asserts the run exited 5, out of space, saying `message`, and left nothing behind.
    fn assert_out_of_space(&self, case: &Case, message: &str) {
        assert_eq!(self.code, 5, "{}", self.stderr);
        assert!(self.stderr.contains("out of space"), "{}", self.stderr);
        assert!(self.stderr.contains(message), "{}", self.stderr);
        assert!(self.stdout.is_empty(), "a manifest was printed");
        assert!(self.out.is_empty(), "left in --out-dir: {:?}", self.out);
        assert!(
            self.staging.is_empty(),
            "left in staging: {:?}",
            self.staging
        );
        case.assert_inputs_untouched();
    }
}

#[test]
fn too_little_free_space_is_refused_before_writing() {
    let (case, sizes) = two_inputs();
    if !tmpfs_available(&case.fx) {
        return;
    }
    let mnt = case.fx.path("mnt");
    std::fs::create_dir(&mnt).unwrap();
    let (out, staging) = (mnt.join("out"), mnt.join("staging"));
    // The outputs don't fit in --out-dir.
    let run = on_tmpfs(
        &case,
        "64k",
        &case.args_into(&out, &staging, &strs(&sizes)),
        "",
        false,
    );
    run.assert_out_of_space(&case, "--out-dir");
    assert!(run.stderr.contains("the run needs about"), "{}", run.stderr);
    // The staged row groups don't fit in --staging-dir; --out-dir has room.
    let mut args = strs(&sizes);
    args.extend(["--compression", "snappy"]);
    let run = on_tmpfs(
        &case,
        "64k",
        &case.args_into(&case.out, &staging, &args),
        "",
        false,
    );
    run.assert_out_of_space(&case, "--staging-dir");
    assert!(listing(&case.out).is_empty());
}

#[test]
#[cfg_attr(
    not(debug_assertions),
    ignore = "needs the test hooks of a debug build"
)]
fn a_disk_that_fills_while_writing_exits_5_and_leaves_nothing_behind() {
    let (case, sizes) = two_inputs();
    if !tmpfs_available(&case.fx) {
        return;
    }
    let mnt = case.fx.path("mnt");
    std::fs::create_dir(&mnt).unwrap();
    let (out, staging) = (mnt.join("out"), mnt.join("staging"));
    let mut args = strs(&sizes);
    args.extend(["--compression", "snappy"]);
    let args = case.args_into(&out, &staging, &args);
    // The disk fills once the first batch is staged (pass 1), or the first output is written
    // (pass 2), after the free-space check has passed.
    for (stage, message) in [("pass1", "staging.parquet"), ("pass2", "out02.parquet")] {
        let run = on_tmpfs(&case, "16m", &args, &format!("pause={stage}"), true);
        assert!(
            run.stderr.contains(&format!("paused at {stage}")),
            "{}",
            run.stderr
        );
        run.assert_out_of_space(&case, message);
    }
}
