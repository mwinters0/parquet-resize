//! Choosing the outputs (`docs/spec.md`, "Planning"): which inputs are kept as they are, which
//! row groups are copied or re-encoded, and where each run of the other inputs is cut.
//!
//! Three steps, each its own module or function:
//! 1. [`classify()`]: from footers alone, which inputs are keepable, and each row group's mode
//!    (copied, re-encoded in a [`DecodeRun`], or empty and left out). Pass 1 (`normalize`)
//!    executes the decode runs.
//! 2. The units: every non-empty row group as a copied unit, except that each decode run
//!    contributes its staged row groups instead ([`StagedUnit`]). `plan` estimates those
//!    ([`estimate_staged`]); `write` takes them from pass 1.
//! 3. [`pieces::arrange`]: kept inputs stay, each run of the others is cut by the dynamic
//!    program, and the floor merges a run that is too small into a kept neighbour.
//!
//! [`Plan::estimate`] does all three for `plan`. [`Plan::new`] does steps 2 and 3 from a
//! classification and the staged units, for `write` after pass 1.

pub mod classify;
pub mod pieces;

use std::cmp::Ordering;
use std::ops::Range;

pub use classify::{Classification, DecodeKind, DecodeRun, RowGroupMode, classify};
pub use pieces::{Arrangement, Piece, Slot, Unit, arrange, cut};

use crate::footers::{Inputs, RowGroupId, RowGroupSummary};
use crate::options::{Options, format_size};
use crate::sort::Bounds;

/// Where a unit's rows come from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnitSource {
    /// A source row group, copied byte for byte.
    Copy(RowGroupId),
    /// Row group `index` of what decode run `run` writes into staging.
    Staged { run: usize, index: usize },
}

/// A row group that pass 1 writes into staging, as `plan` estimates it or as pass 1 reports
/// it.
#[derive(Debug, Clone, PartialEq)]
pub struct StagedUnit {
    /// Compressed bytes (Σ of its chunks' `total_compressed_size`).
    pub bytes: u64,
    /// Its `total_byte_size`.
    pub uncompressed_bytes: u64,
    pub rows: u64,
    /// The source row groups its rows come from, in data order. A source row group split by
    /// resizing appears in each staged row group that holds some of its rows.
    pub sources: Vec<RowGroupId>,
    /// The first sort column's bounds, with an order in force.
    pub sort: Option<Bounds>,
    /// The largest uncompressed page decoded to write it: [`page_bound`] over its sources.
    pub max_page: u64,
    /// Whether resizing would have ended it sooner but for a tie in the first sort column.
    pub tie_held: bool,
}

/// One unit of the plan, in data order: a copied row group, or a staged one.
#[derive(Debug, Clone, PartialEq)]
pub struct PlanUnit {
    pub source: UnitSource,
    /// The input its (first) source row group is in.
    pub input: usize,
    /// Compressed bytes: what it adds to an output, before the footer and page index.
    pub bytes: u64,
    /// Uncompressed bytes (`total_byte_size`).
    pub uncompressed_bytes: u64,
    pub rows: u64,
    /// The source row groups its rows come from, in data order.
    pub sources: Vec<RowGroupId>,
    /// The first sort column's bounds, with an order in force.
    pub sort: Option<Bounds>,
    /// For a copied row group, its largest page's uncompressed size as well as footers bound it
    /// ([`page_bound`]); for a staged one, the largest page decoded to write it.
    pub max_page: u64,
    /// Whether its sizes, rows, sources and bounds are estimates (a staged unit in `plan`).
    pub estimated: bool,
    /// Whether an output may begin with it, after the unit before it.
    pub cut_before: bool,
}

/// What an output is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutputKind {
    /// Input `input`, kept as it is.
    Kept { input: usize },
    /// A new file holding these units ([`Plan::units`] indices).
    Rewritten { units: Range<usize> },
}

/// One output, in data order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Output {
    pub kind: OutputKind,
    /// The file's size: exact for a kept input, an estimate for a rewritten one
    /// ([`estimate_file_bytes`]).
    pub bytes: u64,
}

/// A warning for the manifest and stderr.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Warning {
    pub kind: WarningKind,
    /// The input concerned, if one is.
    pub input: Option<usize>,
    /// The row group concerned, within `input`, if one is.
    pub row_group: Option<usize>,
    /// The output concerned (an index into the outputs), if one is.
    pub output: Option<usize>,
    /// What happened, in words.
    pub detail: String,
}

/// Which kind of warning.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WarningKind {
    /// A row group over `--row-group-max` holds a single row, so it can't be split.
    RowGroupOverMax,
    /// A row group resizing wrote is over `--row-group-max`, though it has several rows: the
    /// first sort column ties across the rows where it would have been cut.
    ResizedRowGroupOverMax,
    /// An output is larger than `--file-max`.
    OutputOverMax,
}

impl WarningKind {
    /// The manifest's `kind`.
    pub fn as_str(self) -> &'static str {
        match self {
            WarningKind::RowGroupOverMax => "row_group_over_max",
            WarningKind::ResizedRowGroupOverMax => "resized_row_group_over_max",
            WarningKind::OutputOverMax => "output_over_max",
        }
    }
}

/// The whole plan.
#[derive(Debug, Clone, PartialEq)]
pub struct Plan {
    pub classification: Classification,
    /// Every unit, in data order, kept inputs' row groups included.
    pub units: Vec<PlanUnit>,
    /// Per input: whether it is kept. A keepable input the floor merged into a run is not.
    pub kept: Vec<bool>,
    /// The outputs, in data order. Output `k` is named with index `k + 1`.
    pub outputs: Vec<Output>,
    pub warnings: Vec<Warning>,
}

impl Plan {
    /// The plan `plan` prints: [`classify()`], [`estimate_staged`], then [`Plan::new`].
    pub fn estimate(inputs: &Inputs, options: &Options) -> Plan {
        let classification = classify(inputs, options);
        let staged = estimate_staged(inputs, &classification);
        Plan::new(inputs, options, classification, staged, true)
    }

    /// The plan from a classification and each decode run's staged row groups (`staged[r]` for
    /// run `r`, in order). `estimated` says whether they are `plan`'s estimates or pass 1's
    /// exact results.
    pub fn new(
        inputs: &Inputs,
        options: &Options,
        classification: Classification,
        staged: Vec<Vec<StagedUnit>>,
        estimated: bool,
    ) -> Plan {
        assert_eq!(staged.len(), classification.decode_runs.len());
        let resized_warnings = if estimated {
            Vec::new()
        } else {
            resized_over_max(inputs, options, &classification, &staged)
        };
        let (units, slots) = build_units(inputs, &classification, staged, estimated);
        let planner_units: Vec<Unit> = units
            .iter()
            .map(|u| Unit {
                bytes: u.bytes,
                cut_before: u.cut_before,
            })
            .collect();
        let arrangement = arrange(&slots, &planner_units, &options.file_size);
        let mut kept = classification.keepable.clone();
        for &i in &arrangement.merged {
            kept[i] = false;
        }
        let overhead = Overhead::new(inputs);
        let outputs: Vec<Output> = arrangement
            .pieces
            .into_iter()
            .map(|piece| match piece {
                Piece::Kept(input) => Output {
                    kind: OutputKind::Kept { input },
                    bytes: inputs.files[input].bytes,
                },
                Piece::Units(range) => Output {
                    bytes: overhead.file_bytes(&units[range.clone()]),
                    kind: OutputKind::Rewritten { units: range },
                },
            })
            .collect();

        let mut warnings = Vec::new();
        if let Some(bounds) = &options.row_group_size {
            for id in &classification.single_row_over_max {
                let rg = inputs.row_group(*id);
                warnings.push(Warning {
                    kind: WarningKind::RowGroupOverMax,
                    input: Some(id.input),
                    row_group: Some(id.row_group),
                    output: None,
                    detail: format!(
                        "input {} ({}), row group {}: {} uncompressed, over --row-group-max {}, \
                         in a single row, which can't be split; it is {}",
                        id.input,
                        inputs.files[id.input].path.display(),
                        id.row_group,
                        show(rg.uncompressed_bytes),
                        show(bounds.max),
                        match classification.mode(*id) {
                            RowGroupMode::Decode { .. } => "re-encoded one to one",
                            _ => "copied",
                        }
                    ),
                });
            }
        }
        warnings.extend(resized_warnings);
        for (k, output) in outputs.iter().enumerate() {
            let OutputKind::Rewritten { units: range } = &output.kind else {
                continue;
            };
            if output.bytes <= options.file_size.max {
                continue;
            }
            warnings.push(over_max_warning(
                inputs,
                &units,
                range.clone(),
                k,
                output.bytes,
                options,
            ));
        }

        Plan {
            classification,
            units,
            kept,
            outputs,
            warnings,
        }
    }
}

/// Renders a size for messages.
fn show(bytes: u64) -> String {
    format!("{} ({bytes} bytes)", format_size(bytes))
}

/// The warnings for row groups resizing wrote over `--row-group-max` (`staged[r]` being decode
/// run `r`'s): one holding a single row, which can't be split, or several, which a tie in the
/// first sort column kept together, or whose sizes were measured below what the writer counted.
fn resized_over_max(
    inputs: &Inputs,
    options: &Options,
    classification: &Classification,
    staged: &[Vec<StagedUnit>],
) -> Vec<Warning> {
    let Some(bounds) = &options.row_group_size else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for (run, units) in classification.decode_runs.iter().zip(staged) {
        if !matches!(run.kind, DecodeKind::Resize { .. }) {
            continue;
        }
        for u in units.iter().filter(|u| u.uncompressed_bytes > bounds.max) {
            let first = u.sources[0];
            let from = format!(
                "a row group resized from input {} ({}), row group {}",
                first.input,
                inputs.files[first.input].path.display(),
                first.row_group
            );
            let (kind, why) = if u.rows == 1 {
                (
                    WarningKind::RowGroupOverMax,
                    "in a single row, which can't be split".to_owned(),
                )
            } else if u.tie_held {
                (
                    WarningKind::ResizedRowGroupOverMax,
                    format!(
                        "in {} rows: the first sort column ties across the rows where it would                          have been cut, and a row group ends only where it strictly increases",
                        u.rows
                    ),
                )
            } else {
                (
                    WarningKind::ResizedRowGroupOverMax,
                    format!(
                        "in {} rows: their sizes, measured from their values, came to less than                          the writer counted",
                        u.rows
                    ),
                )
            };
            out.push(Warning {
                kind,
                input: Some(first.input),
                row_group: Some(first.row_group),
                output: None,
                detail: format!(
                    "{from}: {} uncompressed, over --row-group-max {}, {why}",
                    show(u.uncompressed_bytes),
                    show(bounds.max)
                ),
            });
        }
    }
    out
}

/// The warning for rewritten output `k`, of `bytes`, which is over `--file-max`: why it is.
fn over_max_warning(
    inputs: &Inputs,
    units: &[PlanUnit],
    range: Range<usize>,
    k: usize,
    bytes: u64,
    options: &Options,
) -> Warning {
    let max = options.file_size.max;
    let piece = &units[range.clone()];
    let largest = piece
        .iter()
        .max_by_key(|u| u.bytes)
        .expect("an output has units");
    let (input, row_group, why) = if largest.bytes > max {
        let first = largest.sources[0];
        let what = match largest.source {
            UnitSource::Copy(id) => format!(
                "row group {} of input {} ({})",
                id.row_group,
                id.input,
                inputs.files[id.input].path.display()
            ),
            UnitSource::Staged { .. } => format!(
                "a re-encoded row group from input {}, row group {}",
                first.input, first.row_group
            ),
        };
        (
            Some(first.input),
            Some(first.row_group),
            format!(
                "{what} is {} by itself, larger than --file-max",
                show(largest.bytes)
            ),
        )
    } else if piece.len() == 1 || piece[1..].iter().all(|u| !u.cut_before) {
        (
            None,
            None,
            "none of its row-group boundaries is an eligible cut: the first sort column \
             doesn't strictly increase across any of them"
                .to_owned(),
        )
    } else {
        (
            None,
            None,
            "every cut at its eligible boundaries would leave outputs further from \
             --file-target, or below --file-min"
                .to_owned(),
        )
    };
    Warning {
        kind: WarningKind::OutputOverMax,
        input,
        row_group,
        output: Some(k),
        detail: format!(
            "output {} is about {}, over --file-max {}: {why}",
            k + 1,
            show(bytes),
            show(max)
        ),
    }
}

/// The units in data order, and each input's slot for [`arrange`].
fn build_units(
    inputs: &Inputs,
    classification: &Classification,
    staged: Vec<Vec<StagedUnit>>,
    estimated: bool,
) -> (Vec<PlanUnit>, Vec<Slot>) {
    let mut staged: Vec<Option<Vec<StagedUnit>>> = staged.into_iter().map(Some).collect();
    let mut units = Vec::new();
    let mut slots = Vec::with_capacity(inputs.files.len());
    // The last non-empty row group so far, in data order.
    let mut previous: Option<RowGroupId> = None;
    let eligible_after =
        |previous: Option<RowGroupId>, id| previous.is_none_or(|p| inputs.cut_eligible(p, id));
    for (i, file) in inputs.files.iter().enumerate() {
        let start = units.len();
        for (r, rg) in file.row_groups.iter().enumerate() {
            let id = RowGroupId {
                input: i,
                row_group: r,
            };
            match classification.modes[i][r] {
                RowGroupMode::Empty => continue,
                RowGroupMode::Copy => units.push(PlanUnit {
                    source: UnitSource::Copy(id),
                    input: i,
                    bytes: rg.compressed_bytes,
                    uncompressed_bytes: rg.uncompressed_bytes,
                    rows: rg.rows,
                    sources: vec![id],
                    sort: rg.first_sort.clone(),
                    max_page: page_bound(rg),
                    estimated: false,
                    cut_before: eligible_after(previous, id),
                }),
                RowGroupMode::Decode { run } => {
                    let decode = &classification.decode_runs[run];
                    if decode.row_groups[0] == id {
                        let rows = staged[run].take().expect("each run is staged once");
                        for (index, s) in rows.into_iter().enumerate() {
                            let cut_before = match (index, decode.kind) {
                                (0, _) => eligible_after(previous, id),
                                (_, DecodeKind::Resize { .. }) => true,
                                (_, DecodeKind::Recompress) => inputs.cut_eligible(
                                    decode.row_groups[index - 1],
                                    decode.row_groups[index],
                                ),
                            };
                            units.push(PlanUnit {
                                source: UnitSource::Staged { run, index },
                                input: i,
                                bytes: s.bytes,
                                uncompressed_bytes: s.uncompressed_bytes,
                                rows: s.rows,
                                sources: s.sources,
                                sort: s.sort,
                                max_page: s.max_page,
                                estimated,
                                cut_before,
                            });
                        }
                    }
                }
            }
            previous = Some(id);
        }
        slots.push(Slot {
            keep: classification.keepable[i],
            bytes: file.bytes,
            units: start..units.len(),
        });
    }
    (units, slots)
}

/// An upper bound on the uncompressed size of any page in row group `rg`: the largest of its
/// chunks' page bounds ([`crate::footers::ChunkSummary::max_page`]). A chunk's bound is its
/// `total_uncompressed_size`, which for a chunk of one page is that page's size give or take
/// its header and a dictionary page, unless that bound times three exceeds the memory budget,
/// in which case it is the largest `uncompressed_page_size` its page headers give.
pub fn page_bound(rg: &RowGroupSummary) -> u64 {
    rg.chunks.iter().map(|c| c.max_page).max().unwrap_or(0)
}

/// `plan`'s estimate of what each decode run writes into staging:
/// - a codec change: one row group per source row group, with the source's sizes;
/// - resizing into n row groups ([`DecodeKind::Resize`]): the run's compressed bytes,
///   uncompressed bytes and rows split evenly over n, each holding the source row groups its
///   share of the rows falls in, with their bounds and page bounds combined.
///
/// Compressed sizes are the sources', whatever the new codec does to them.
pub fn estimate_staged(inputs: &Inputs, classification: &Classification) -> Vec<Vec<StagedUnit>> {
    classification
        .decode_runs
        .iter()
        .map(|run| match run.kind {
            DecodeKind::Recompress => run
                .row_groups
                .iter()
                .map(|&id| {
                    let rg = inputs.row_group(id);
                    StagedUnit {
                        bytes: rg.compressed_bytes,
                        uncompressed_bytes: rg.uncompressed_bytes,
                        rows: rg.rows,
                        sources: vec![id],
                        sort: rg.first_sort.clone(),
                        max_page: page_bound(rg),
                        tie_held: false,
                    }
                })
                .collect(),
            DecodeKind::Resize { row_groups: n } => estimate_resized(inputs, &run.row_groups, n),
        })
        .collect()
}

/// Share `k` of `total` split evenly into `n`: the shares are whole numbers that sum to
/// `total`.
fn share(total: u64, k: u64, n: u64) -> u64 {
    let at = |k: u64| (u128::from(total) * u128::from(k) / u128::from(n)) as u64;
    at(k + 1) - at(k)
}

fn estimate_resized(inputs: &Inputs, sources: &[RowGroupId], n: u64) -> Vec<StagedUnit> {
    let rgs: Vec<&RowGroupSummary> = sources.iter().map(|&id| inputs.row_group(id)).collect();
    let total = |f: fn(&RowGroupSummary) -> u64| rgs.iter().map(|rg| f(rg)).sum::<u64>();
    let (bytes, uncompressed, rows) = (
        total(|rg| rg.compressed_bytes),
        total(|rg| rg.uncompressed_bytes),
        total(|rg| rg.rows),
    );
    // Each source's first row, counted from the run's start.
    let mut first_row = Vec::with_capacity(rgs.len());
    let mut at = 0u64;
    for rg in &rgs {
        first_row.push(at);
        at += rg.rows;
    }
    let mut row = 0u64;
    (0..n)
        .map(|k| {
            let r = share(rows, k, n);
            let span = row..row + r;
            row += r;
            let held: Vec<usize> = (0..rgs.len())
                .filter(|&s| first_row[s] < span.end && span.start < first_row[s] + rgs[s].rows)
                .collect();
            StagedUnit {
                bytes: share(bytes, k, n),
                uncompressed_bytes: share(uncompressed, k, n),
                rows: r,
                sources: held.iter().map(|&s| sources[s]).collect(),
                sort: held
                    .iter()
                    .filter_map(|&s| rgs[s].first_sort.clone())
                    .reduce(|a, b| union(&a, &b)),
                max_page: held.iter().map(|&s| page_bound(rgs[s])).max().unwrap_or(0),
                tie_held: false,
            }
        })
        .collect()
}

/// The bounds covering both `a` and `b`.
pub fn union(a: &Bounds, b: &Bounds) -> Bounds {
    let (min, min_exact) = match b.min.compare(&a.min) {
        Some(Ordering::Less) => (b.min.clone(), b.min_exact),
        _ => (a.min.clone(), a.min_exact),
    };
    let (max, max_exact) = match b.max.compare(&a.max) {
        Some(Ordering::Greater) => (b.max.clone(), b.max_exact),
        _ => (a.max.clone(), a.max_exact),
    };
    Bounds {
        min,
        max,
        min_exact,
        max_exact,
    }
}

/// What a file holds besides its chunks, estimated from the inputs, for
/// [`estimate_file_bytes`].
struct Overhead {
    /// The magic numbers, and the footer's part that doesn't grow with row groups: the schema
    /// and key-value metadata.
    fixed: u64,
    /// Per input: its other bytes (the footer's row groups, the page index, bloom filters)
    /// divided by its row groups.
    per_row_group: Vec<u64>,
}

impl Overhead {
    fn new(inputs: &Inputs) -> Overhead {
        let fl = &inputs.file_level;
        let key_values: u64 = fl
            .key_value_metadata
            .iter()
            .flatten()
            .map(|kv| (kv.key.len() + kv.value.as_ref().map_or(0, String::len) + 8) as u64)
            .sum();
        let schema: u64 = (0..fl.schema.num_columns())
            .map(|i| (fl.schema.column(i).path().string().len() + 16) as u64)
            .sum();
        let footer_fixed = key_values + schema;
        let fixed = 4 + 8 + footer_fixed;
        let per_row_group = inputs
            .files
            .iter()
            .map(|f| {
                let chunks: u64 = f.row_groups.iter().map(|rg| rg.compressed_bytes).sum();
                let other = f.bytes.saturating_sub(chunks).saturating_sub(fixed);
                other / (f.row_groups.len().max(1) as u64)
            })
            .collect();
        Overhead {
            fixed,
            per_row_group,
        }
    }

    fn file_bytes(&self, units: &[PlanUnit]) -> u64 {
        units.iter().fold(self.fixed, |sum, u| {
            sum.saturating_add(u.bytes)
                .saturating_add(self.per_row_group[u.input])
        })
    }
}

/// The estimated size of a file holding `units`: their chunk bytes, plus the magic numbers and
/// the footer's fixed part (the key-value metadata and about 16 bytes a leaf column plus its
/// path), plus, for each unit, its input's other bytes per row group (that input's footer
/// row-group entries, page index and bloom filters, averaged over its row groups).
pub fn estimate_file_bytes(inputs: &Inputs, units: &[PlanUnit]) -> u64 {
    Overhead::new(inputs).file_bytes(units)
}
