//! `parquet-resize`: rewrite an ordered run of Parquet files into files of a target size.
//!
//! The design is `docs/spec.md`. In outline: read every input's footer ([`footers`], with
//! [`pages`] for the page headers of chunks too large to bound otherwise), plan which files are
//! kept and where the others are cut ([`plan`]), re-encode what must be re-encoded into staging
//! ([`normalize`]), assemble the outputs by byte copy ([`assemble`]), verify them ([`verify`]),
//! and rename them into place all at once ([`mod@write`] runs these, with [`files`] for what
//! touches the filesystem). [`limits`] discovers the memory and CPU limits that re-encoding
//! budgets against, and [`manifest`] reports the plan as JSON. [`cli`] parses the command line
//! into [`Options`], [`sort`] holds the sort order in force and its comparisons, [`hash`] the
//! chunk hashes, [`value_hash`] the hash of decoded values, [`signals`] the stop flag SIGINT and
//! SIGTERM set, and [`error`] the error type and its exit codes. Debug builds also have test
//! hooks, read from `PARQUET_RESIZE_TEST_HOOKS` (`src/test_hooks.rs`); release builds have none.

pub mod assemble;
pub mod cli;
pub mod error;
pub mod files;
pub mod footers;
pub mod hash;
pub mod limits;
pub mod manifest;
pub mod normalize;
pub mod options;
pub mod pages;
pub mod plan;
pub mod signals;
pub mod sort;
pub(crate) mod test_hooks;
pub(crate) mod thrift;
pub mod value_hash;
pub mod verify;
pub mod write;

pub use error::{Error, Result};
pub use options::Options;

/// Runs `plan` or `write` with validated options. The manifest goes to stdout or
/// `--manifest`; progress and warnings go to stderr. Installs the SIGINT and SIGTERM handlers
/// first, so a signal at any point ends the run with its exit code: checked once the footers
/// are read, once the plan is made, and throughout `write`.
pub fn run(options: &Options) -> Result<()> {
    let stop = signals::Stop::install().map_err(|error| Error::Io {
        context: "can't install the SIGINT and SIGTERM handlers".into(),
        error,
    })?;
    let limits = limits::Limits::discover(
        options.memory_limit,
        options.threads.map(std::num::NonZeroUsize::get),
    )
    .map_err(|e| Error::Usage(e.to_string()))?;
    let inputs = footers::read_inputs_bounding_pages(
        &options.inputs,
        &options.sort,
        limits.memory_budget,
        options.compression.map(|c| c.codec),
    )?;
    test_hooks::pause("read", &stop);
    stop.check()?;
    let row_groups = inputs.non_empty_row_groups().count();
    let rows: u64 = inputs.files.iter().map(|f| f.rows).sum();
    let order = match &inputs.order {
        Some(order) => format!("sort order {order}"),
        None => "no sort order".to_owned(),
    };
    eprintln!(
        "parquet-resize: read {} input(s): {rows} rows in {row_groups} non-empty row group(s), \
         {order}",
        inputs.files.len()
    );

    let plan = plan::Plan::estimate(&inputs, options);
    normalize::check_codecs(&inputs, &plan.classification, options)?;
    // `write` refuses inputs whose column orders it can't write; `plan` refuses them too.
    if plan
        .outputs
        .iter()
        .any(|o| matches!(o.kind, plan::OutputKind::Rewritten { .. }))
    {
        assemble::OutputMetadata::new(&inputs)?;
    }
    for w in &plan.warnings {
        eprintln!("parquet-resize: warning: {}", w.detail);
    }
    let kept = plan.kept.iter().filter(|&&k| k).count();
    let decoded: usize = plan
        .classification
        .decode_runs
        .iter()
        .map(|r| r.row_groups.len())
        .sum();
    eprintln!(
        "parquet-resize: planned {} output(s): {kept} kept, {} rewritten; {decoded} row \
         group(s) to re-encode in {} run(s)",
        plan.outputs.len(),
        plan.outputs.len() - kept,
        plan.classification.decode_runs.len(),
    );
    stop.check()?;
    match &options.mode {
        options::Mode::Plan { .. } => {
            manifest::Manifest::from_plan(&plan, &inputs, options, &limits)
                .emit(options.manifest.as_deref())
        }
        options::Mode::Write(w) => {
            let manifest = write::write(&inputs, options, w, &plan, &limits, &stop, &mut |e| {
                eprintln!("parquet-resize: {e}")
            })?;
            let peak = limits::peak_rss().map_or_else(|| "unknown".to_owned(), |b| b.to_string());
            eprintln!(
                "parquet-resize: verified {} output(s) and renamed them into {}; pass 2 peak \
                 RSS {peak}",
                manifest.outputs.len(),
                w.out_dir.display()
            );
            // The outputs are in place by now: say so if the manifest can't be written.
            manifest
                .emit(options.manifest.as_deref())
                .map_err(|e| match e {
                    Error::Io { context, error } => Error::Io {
                        context: format!(
                            "every output is in place in {}, but {context}",
                            w.out_dir.display()
                        ),
                        error,
                    },
                    other => other,
                })
        }
    }
}
