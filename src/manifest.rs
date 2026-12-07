//! The JSON manifest `plan` and `write` print (`docs/spec.md`, "Manifest"): the settings in
//! force, every input, every output with where its row groups come from, and the warnings.
//!
//! The types here serialize in the spec's shape, with keys in a fixed order and pretty-printed,
//! so that the same plan prints the same bytes. [`Manifest::from_plan`] fills them from a
//! [`Plan`]; `write` overrides what it learns by writing ([`Manifest::set_written`]: how each
//! kept output was placed, and the exact sizes).

use std::io::Write;
use std::path::Path;

use serde::Serialize;

use crate::error::{Error, Result};
use crate::footers::Inputs;
use crate::limits::Limits;
use crate::options::Options;
use crate::plan::{OutputKind, Plan, PlanUnit, UnitSource, page_bound, union};
use crate::sort::{Bounds, RenderedValue};

/// The whole manifest.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Manifest {
    pub settings: Settings,
    pub inputs: Vec<InputEntry>,
    pub outputs: Vec<OutputEntry>,
    pub warnings: Vec<WarningEntry>,
}

/// The settings in force, after defaults and discovery.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Settings {
    pub file_target: u64,
    pub file_min: u64,
    pub file_max: u64,
    /// `--compression`, e.g. `zstd(15)`; null for the inputs' codecs, unchanged.
    pub compression: Option<String>,
    /// `--recompress`; null without `--compression`.
    pub recompress: Option<String>,
    /// The row-group bounds, with resizing on; null with it off.
    pub row_group_resizing: Option<RowGroupResizing>,
    /// The order in force, most significant first, as `--sort-column` takes it (`path` or
    /// `path:desc`); null with no order in force.
    pub sort_columns: Option<Vec<String>>,
    pub memory_limit: u64,
    /// `--memory-limit`, `cgroup v2`, `cgroup v1` or `/proc/meminfo`.
    pub memory_limit_source: String,
    pub memory_budget: u64,
    pub threads: usize,
}

/// The row-group bounds, uncompressed bytes.
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct RowGroupResizing {
    pub target: u64,
    pub min: u64,
    pub max: u64,
}

/// One input.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct InputEntry {
    pub path: String,
    pub bytes: u64,
    pub rows: u64,
    /// Row groups, empty ones included.
    pub row_groups: usize,
    pub kept: bool,
}

/// How an output came to be.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum How {
    /// Written from copied and re-encoded row groups.
    Rewritten,
    /// A kept input, in `plan`, before `write` knows how it will be placed.
    Kept,
    /// A kept input, hard-linked.
    Hardlink,
    /// A kept input, reflink-copied.
    Reflink,
    /// A kept input, copied byte for byte.
    Copy,
}

/// One output.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct OutputEntry {
    /// The output's name; null in `plan` without `--name`.
    pub name: Option<String>,
    pub how: How,
    /// The file's size on disk.
    pub bytes: u64,
    /// Whether `bytes`, `rows`, `row_groups`, `max_row_group_uncompressed`,
    /// `max_page_uncompressed`, `sort_min`, `sort_max` or `sources` is an estimate.
    pub estimated: bool,
    pub rows: u64,
    pub row_groups: usize,
    pub max_row_group_uncompressed: u64,
    /// The largest uncompressed page that writing the output reads, as well as footers and,
    /// for chunks too large to bound that way, page headers bound it
    /// ([`crate::plan::page_bound`]): of its copied row groups, and of the source row groups
    /// its re-encoded ones are decoded from.
    pub max_page_uncompressed: u64,
    /// The first sort column's minimum, with an order in force.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sort_min: Option<RenderedValue>,
    /// The first sort column's maximum, with an order in force.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sort_max: Option<RenderedValue>,
    pub sources: Vec<SourceEntry>,
}

/// Row groups of one input that an output holds, in order, and how.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct SourceEntry {
    pub input: usize,
    pub row_groups: Vec<usize>,
    pub mode: Mode,
    /// The staging file, for re-encoded row groups once `write` has staged them.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub staging: Option<String>,
}

/// How an output holds a source's row groups.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    /// The whole input file, kept as it is.
    Kept,
    /// Copied byte for byte.
    Copied,
    /// Decoded and re-encoded.
    Reencoded,
}

/// One warning.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct WarningEntry {
    /// `row_group_over_max`, `resized_row_group_over_max` or `output_over_max`.
    pub kind: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub row_group: Option<usize>,
    /// An index into `outputs`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output: Option<usize>,
    pub detail: String,
}

impl Manifest {
    /// The manifest of `plan`, with `how` `kept` for kept inputs.
    pub fn from_plan(plan: &Plan, inputs: &Inputs, options: &Options, limits: &Limits) -> Self {
        Manifest::from_plan_staged(plan, inputs, options, limits, &[])
    }

    /// The manifest of `plan` once pass 1 has staged its decode runs: `staging[r]` is decode
    /// run `r`'s staging file, which the sources it holds name.
    pub fn from_plan_staged(
        plan: &Plan,
        inputs: &Inputs,
        options: &Options,
        limits: &Limits,
        staging: &[String],
    ) -> Self {
        let order = inputs.order.as_ref();
        let settings = Settings {
            file_target: options.file_size.target,
            file_min: options.file_size.min,
            file_max: options.file_size.max,
            compression: options.compression.map(|c| c.codec.to_string()),
            recompress: options.compression.map(|c| c.recompress.to_string()),
            row_group_resizing: options.row_group_size.map(|r| RowGroupResizing {
                target: r.target,
                min: r.min,
                max: r.max,
            }),
            sort_columns: order.map(|o| {
                o.columns()
                    .iter()
                    .map(|c| {
                        if c.descending() {
                            format!("{}:desc", c.path())
                        } else {
                            c.path().to_owned()
                        }
                    })
                    .collect()
            }),
            memory_limit: limits.memory_limit.bytes,
            memory_limit_source: limits.memory_limit.source.as_str().to_owned(),
            memory_budget: limits.memory_budget,
            threads: limits.threads,
        };
        let input_entries = inputs
            .files
            .iter()
            .zip(&plan.kept)
            .map(|(f, &kept)| InputEntry {
                path: f.path.to_string_lossy().into_owned(),
                bytes: f.bytes,
                rows: f.rows,
                row_groups: f.row_groups.len(),
                kept,
            })
            .collect();
        let render = |bounds: Option<Bounds>| match (order, bounds) {
            (Some(o), Some(b)) => (
                Some(o.first().render(&b.min)),
                Some(o.first().render(&b.max)),
            ),
            _ => (None, None),
        };
        let outputs = plan
            .outputs
            .iter()
            .enumerate()
            .map(|(k, output)| {
                let name = options.name().map(|f| f.render(k + 1));
                match &output.kind {
                    OutputKind::Kept { input } => {
                        let f = &inputs.files[*input];
                        let bounds = f
                            .row_groups
                            .iter()
                            .filter_map(|rg| rg.first_sort.clone())
                            .reduce(|a, b| union(&a, &b));
                        let (sort_min, sort_max) = render(bounds);
                        OutputEntry {
                            name,
                            how: How::Kept,
                            bytes: f.bytes,
                            estimated: false,
                            rows: f.rows,
                            row_groups: f.row_groups.len(),
                            max_row_group_uncompressed: f
                                .row_groups
                                .iter()
                                .map(|rg| rg.uncompressed_bytes)
                                .max()
                                .unwrap_or(0),
                            max_page_uncompressed: f
                                .row_groups
                                .iter()
                                .map(page_bound)
                                .max()
                                .unwrap_or(0),
                            sort_min,
                            sort_max,
                            sources: vec![SourceEntry {
                                input: *input,
                                row_groups: (0..f.row_groups.len()).collect(),
                                mode: Mode::Kept,
                                staging: None,
                            }],
                        }
                    }
                    OutputKind::Rewritten { units } => {
                        let units = &plan.units[units.clone()];
                        let bounds = units
                            .iter()
                            .filter_map(|u| u.sort.clone())
                            .reduce(|a, b| union(&a, &b));
                        let (sort_min, sort_max) = render(bounds);
                        OutputEntry {
                            name,
                            how: How::Rewritten,
                            bytes: output.bytes,
                            // The footer and page index are known only once written.
                            estimated: true,
                            rows: units.iter().map(|u| u.rows).sum(),
                            row_groups: units.len(),
                            max_row_group_uncompressed: units
                                .iter()
                                .map(|u| u.uncompressed_bytes)
                                .max()
                                .unwrap_or(0),
                            max_page_uncompressed: units
                                .iter()
                                .map(|u| u.max_page)
                                .max()
                                .unwrap_or(0),
                            sort_min,
                            sort_max,
                            sources: sources(units, staging),
                        }
                    }
                }
            })
            .collect();
        let warnings = plan
            .warnings
            .iter()
            .map(|w| WarningEntry {
                kind: w.kind.as_str(),
                input: w.input,
                row_group: w.row_group,
                output: w.output,
                detail: w.detail.clone(),
            })
            .collect();
        Manifest {
            settings,
            inputs: input_entries,
            outputs,
            warnings,
        }
    }

    /// Records what `write` learnt of output `k` by writing it: how it was placed, and its exact
    /// size. Every figure of an output assembled by byte copy is then exact.
    pub fn set_written(&mut self, k: usize, how: How, bytes: u64) {
        let output = &mut self.outputs[k];
        output.how = how;
        output.bytes = bytes;
        output.estimated = false;
    }

    /// The manifest as pretty-printed JSON, ending in a newline.
    pub fn to_json(&self) -> String {
        let mut s = serde_json::to_string_pretty(self).expect("a manifest always serializes");
        s.push('\n');
        s
    }

    /// Writes the manifest to `path`, or to stdout if `None`.
    pub fn emit(&self, path: Option<&Path>) -> Result<()> {
        let json = self.to_json();
        match path {
            Some(path) => std::fs::write(path, json)
                .map_err(|e| Error::io("writing the manifest to", path, e)),
            None => {
                let mut out = std::io::stdout().lock();
                out.write_all(json.as_bytes())
                    .and_then(|()| out.flush())
                    .map_err(|e| Error::io("writing the manifest to", Path::new("stdout"), e))
            }
        }
    }
}

/// An output's sources: consecutive units from the same input, with the same mode (and, for
/// re-encoded ones, the same decode run), as one entry. A source row group split across staged
/// row groups is listed once per entry. A re-encoded entry names decode run `r`'s staging file,
/// `staging[r]`, if there is one.
fn sources(units: &[PlanUnit], staging: &[String]) -> Vec<SourceEntry> {
    let mut out: Vec<(Option<usize>, SourceEntry)> = Vec::new();
    for u in units {
        let (mode, run) = match u.source {
            UnitSource::Copy(_) => (Mode::Copied, None),
            UnitSource::Staged { run, .. } => (Mode::Reencoded, Some(run)),
        };
        for id in &u.sources {
            match out.last_mut() {
                Some((r, e)) if e.input == id.input && e.mode == mode && *r == run => {
                    if e.row_groups.last() != Some(&id.row_group) {
                        e.row_groups.push(id.row_group);
                    }
                }
                _ => out.push((
                    run,
                    SourceEntry {
                        input: id.input,
                        row_groups: vec![id.row_group],
                        mode,
                        staging: run.and_then(|r| staging.get(r).cloned()),
                    },
                )),
            }
        }
    }
    out.into_iter().map(|(_, e)| e).collect()
}
