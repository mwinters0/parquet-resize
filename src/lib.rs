//! `parquet-resize`: rewrite an ordered run of Parquet files into files of a target size.
//!
//! The design is `docs/spec.md`. In outline: read every input's footer ([`footers`]), plan which
//! files are kept and where the others are cut ([`plan`]), re-encode what must be re-encoded
//! into staging ([`normalize`]), assemble the outputs by byte copy ([`assemble`]), verify them
//! ([`verify`]), and rename them into place all at once. [`limits`] discovers the memory and
//! CPU limits that re-encoding budgets against, and [`manifest`] reports the plan as JSON.
//! [`cli`] parses the command line into [`Options`], [`sort`] holds the sort order in force and
//! its comparisons, and [`error`] the error type and its exit codes.

pub mod assemble;
pub mod cli;
pub mod error;
pub mod footers;
pub mod limits;
pub mod manifest;
pub mod normalize;
pub mod options;
pub mod plan;
pub mod sort;
pub mod verify;

pub use error::{Error, Result};
pub use options::Options;

/// Runs `plan` or `write` with validated options. The manifest goes to stdout or
/// `--manifest`; progress and warnings go to stderr.
pub fn run(options: &Options) -> Result<()> {
    let inputs = footers::read_inputs(&options.inputs, &options.sort)?;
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
    let limits = limits::Limits::discover(
        options.memory_limit,
        options.threads.map(std::num::NonZeroUsize::get),
    )
    .map_err(|e| Error::Usage(e.to_string()))?;

    let plan = plan::Plan::estimate(&inputs, options);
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
    match options.mode {
        options::Mode::Plan { .. } => {
            manifest::Manifest::from_plan(&plan, &inputs, options, &limits)
                .emit(options.manifest.as_deref())
        }
        options::Mode::Write(_) => Err(Error::NotImplemented("writing")),
    }
}
