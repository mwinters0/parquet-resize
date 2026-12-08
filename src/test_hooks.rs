//! Test-only hooks (`docs/spec.md`, "Testing"), for the integration tests that drive the built
//! binary: pausing at a known point so a signal or a full disk arrives there, forcing the
//! fallbacks for kept files, and faults that pass 1's own verification must catch.
//!
//! They exist only in debug builds (`cfg(debug_assertions)`, which the test profile has and
//! `--release` hasn't). A release build compiles every function here to nothing, and the
//! environment variable's name is not in its binary.
//!
//! The hooks are read once from `PARQUET_RESIZE_TEST_HOOKS`, a comma-separated list of:
//! - `pause=STAGE`: at `STAGE`, print `parquet-resize: test hook: paused at STAGE` to stderr,
//!   then wait until a stop is requested (a signal, or in pass 1 another run's failure), the
//!   `resume` file exists, or a minute has passed. Stages: `read`, once the inputs' footers
//!   are read (`plan` and `write`); `pass1`, after each batch is encoded into a staging file
//!   (by every decode run in flight); `pass2`, after each output is written and verified.
//! - `resume=PATH`: the file whose existence ends a pause.
//! - `hold`: a stop doesn't end a pause; the hook prints `parquet-resize: test hook: stop
//!   requested, holding` and goes on waiting, so a second signal can be sent.
//! - `no-hardlink`, `no-reflink`: skip that way of placing a kept file, as on a filesystem
//!   without it.
//! - `fault=sorting-columns`: staging files declare no `sorting_columns`.
//! - `fault=cut-in-ties`: resizing may cut between rows that tie on the first sort column.
//! - `fail-run=N`: decode run `N` (0-based) fails with an I/O error on its staging file right
//!   after its first batch is encoded (and after the `pass1` pause there). May be given more
//!   than once.
//! - `panic-run=N`: decode run `N` panics there instead.
//! - `in-flight`: once pass 1 ends, however it ends, print `parquet-resize: test hook: at
//!   most K decode run(s) in flight`.

use crate::signals::Stop;

#[cfg(debug_assertions)]
mod imp {
    use std::path::PathBuf;
    use std::sync::OnceLock;
    use std::time::{Duration, Instant};

    use crate::signals::Stop;

    /// The variable the hooks are read from.
    const VARIABLE: &str = "PARQUET_RESIZE_TEST_HOOKS";

    /// The longest a pause lasts.
    const PAUSE: Duration = Duration::from_secs(60);

    #[derive(Debug, Default)]
    struct Hooks {
        pause: Option<String>,
        resume: Option<PathBuf>,
        hold: bool,
        no_hardlink: bool,
        no_reflink: bool,
        faults: Vec<String>,
        fail_runs: Vec<usize>,
        panic_runs: Vec<usize>,
        in_flight: bool,
    }

    fn hooks() -> &'static Hooks {
        static HOOKS: OnceLock<Hooks> = OnceLock::new();
        HOOKS.get_or_init(|| {
            let mut hooks = Hooks::default();
            let Ok(value) = std::env::var(VARIABLE) else {
                return hooks;
            };
            for item in value.split(',').filter(|s| !s.is_empty()) {
                match item.split_once('=') {
                    Some(("pause", stage)) => hooks.pause = Some(stage.to_owned()),
                    Some(("resume", path)) => hooks.resume = Some(PathBuf::from(path)),
                    Some(("fault", fault)) => hooks.faults.push(fault.to_owned()),
                    Some(("fail-run", run)) => hooks.fail_runs.push(
                        run.parse()
                            .unwrap_or_else(|_| panic!("{VARIABLE}: bad run in `{item}`")),
                    ),
                    Some(("panic-run", run)) => hooks.panic_runs.push(
                        run.parse()
                            .unwrap_or_else(|_| panic!("{VARIABLE}: bad run in `{item}`")),
                    ),
                    None if item == "in-flight" => hooks.in_flight = true,
                    None if item == "hold" => hooks.hold = true,
                    None if item == "no-hardlink" => hooks.no_hardlink = true,
                    None if item == "no-reflink" => hooks.no_reflink = true,
                    _ => panic!("{VARIABLE}: unknown hook `{item}`"),
                }
            }
            hooks
        })
    }

    pub fn pause(stage: &str, stop: &Stop) {
        let hooks = hooks();
        if hooks.pause.as_deref() != Some(stage) {
            return;
        }
        let resumed = || hooks.resume.as_ref().is_some_and(|p| p.exists());
        if resumed() || (stop.stopping() && !hooks.hold) {
            return;
        }
        eprintln!("parquet-resize: test hook: paused at {stage}");
        let started = Instant::now();
        let mut said_held = false;
        while !resumed() && started.elapsed() < PAUSE {
            if stop.stopping() {
                if !hooks.hold {
                    return;
                }
                if !said_held {
                    eprintln!("parquet-resize: test hook: stop requested, holding");
                    said_held = true;
                }
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    pub fn no_hardlink() -> bool {
        hooks().no_hardlink
    }

    pub fn no_reflink() -> bool {
        hooks().no_reflink
    }

    pub fn fault(name: &str) -> bool {
        hooks().faults.iter().any(|f| f == name)
    }

    pub fn fail_run(run: usize) -> bool {
        hooks().fail_runs.contains(&run)
    }

    pub fn panic_run(run: usize) -> bool {
        hooks().panic_runs.contains(&run)
    }

    pub fn in_flight(most: usize) {
        if hooks().in_flight {
            eprintln!("parquet-resize: test hook: at most {most} decode run(s) in flight");
        }
    }
}

#[cfg(not(debug_assertions))]
mod imp {
    use crate::signals::Stop;

    #[inline(always)]
    pub fn pause(_stage: &str, _stop: &Stop) {}

    #[inline(always)]
    pub fn no_hardlink() -> bool {
        false
    }

    #[inline(always)]
    pub fn no_reflink() -> bool {
        false
    }

    #[inline(always)]
    pub fn fault(_name: &str) -> bool {
        false
    }

    #[inline(always)]
    pub fn fail_run(_run: usize) -> bool {
        false
    }

    #[inline(always)]
    pub fn panic_run(_run: usize) -> bool {
        false
    }

    #[inline(always)]
    pub fn in_flight(_most: usize) {}
}

/// Pauses at `stage` if the hooks ask for it (see the module's documentation).
#[inline(always)]
pub(crate) fn pause(stage: &str, stop: &Stop) {
    imp::pause(stage, stop)
}

/// Whether to skip hard-linking kept files.
#[inline(always)]
pub(crate) fn no_hardlink() -> bool {
    imp::no_hardlink()
}

/// Whether to skip reflinking kept files.
#[inline(always)]
pub(crate) fn no_reflink() -> bool {
    imp::no_reflink()
}

/// Whether fault `name` is injected.
#[inline(always)]
pub(crate) fn fault(name: &str) -> bool {
    imp::fault(name)
}

/// Whether decode run `run` is to fail after its first batch.
#[inline(always)]
pub(crate) fn fail_run(run: usize) -> bool {
    imp::fail_run(run)
}

/// Reports the most decode runs pass 1 had in flight at once, if the hooks ask for it.
#[inline(always)]
pub(crate) fn in_flight(most: usize) {
    imp::in_flight(most)
}

/// Whether decode run `run` is to panic after its first batch.
#[inline(always)]
pub(crate) fn panic_run(run: usize) -> bool {
    imp::panic_run(run)
}
