//! Classifying the inputs and their row groups from footers alone (`docs/spec.md`, "Planning",
//! step 1, and "Re-encoding"): which inputs may be kept, which row groups are copied, and which
//! are re-encoded, grouped into the decode runs pass 1 executes.
//!
//! Every decision here is deterministic and reads only the footer summaries.

use crate::footers::{Inputs, RowGroupId, RowGroupSummary};
use crate::options::{Options, SizeRange};

/// What happens to one row group when its input is rewritten.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowGroupMode {
    /// It has no rows, and is left out.
    Empty,
    /// It is copied byte for byte.
    Copy,
    /// It is decoded and re-encoded as part of decode run `run`, an index into
    /// [`Classification::decode_runs`].
    Decode { run: usize },
}

/// Row groups decoded together in pass 1, and how they are re-encoded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodeRun {
    /// The row groups, non-empty and consecutive in data order (empty row groups between them
    /// are skipped). A [`DecodeKind::Resize`] run may span inputs; a
    /// [`DecodeKind::Recompress`] run lies within one input.
    pub row_groups: Vec<RowGroupId>,
    pub kind: DecodeKind,
}

/// How a decode run is re-encoded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecodeKind {
    /// A codec change: each row group is re-encoded into one, so the boundaries stay where they
    /// are.
    Recompress,
    /// Row-group resizing: the run's rows are re-encoded into row groups aiming at
    /// `--row-group-target`, with boundaries only where the first sort column strictly
    /// increases. `row_groups` is how many the plan expects ([`resized_count`]); pass 1 may
    /// write a different number.
    Resize { row_groups: u64 },
}

/// The classification of every input and row group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Classification {
    /// Per input: whether it meets every condition for being kept. The floor may still merge
    /// it into a run (`plan::pieces::arrange`).
    pub keepable: Vec<bool>,
    /// Per input, per row group: what happens to it if the input is rewritten. A keepable
    /// input's row groups are all [`RowGroupMode::Copy`] or [`RowGroupMode::Empty`].
    pub modes: Vec<Vec<RowGroupMode>>,
    /// The decode runs, in data order.
    pub decode_runs: Vec<DecodeRun>,
    /// With row-group resizing on: row groups over `--row-group-max` that hold a single row, so
    /// can't be split. They count as within the bounds, and are copied (or, for a codec change,
    /// re-encoded one to one).
    pub single_row_over_max: Vec<RowGroupId>,
}

impl Classification {
    /// The mode of row group `id`.
    pub fn mode(&self, id: RowGroupId) -> RowGroupMode {
        self.modes[id.input][id.row_group]
    }
}

/// How a row group stands against the row-group bounds, with resizing on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fit {
    Within,
    Outside,
    /// Over the maximum with a single row: it can't be split.
    SingleRowOver,
}

fn fit(rg: &RowGroupSummary, bounds: &SizeRange) -> Fit {
    if bounds.contains(rg.uncompressed_bytes) {
        Fit::Within
    } else if rg.rows == 1 && rg.uncompressed_bytes > bounds.max {
        Fit::SingleRowOver
    } else {
        Fit::Outside
    }
}

/// Whether row group `rg` must be re-encoded for a codec change: any chunk without the
/// requested codec.
fn needs_codec_change(rg: &RowGroupSummary, options: &Options) -> bool {
    options
        .compression
        .is_some_and(|c| rg.chunks.iter().any(|chunk| !c.satisfied_by(chunk.codec)))
}

/// How many row groups resizing a run of `uncompressed` bytes and `rows` rows aims at: the
/// target count rounded to the nearest whole number, raised so that none is over the maximum,
/// and at least 1 and at most one per row.
pub fn resized_count(uncompressed: u64, rows: u64, bounds: &SizeRange) -> u64 {
    let u = u128::from(uncompressed);
    let nearest = (u + u128::from(bounds.target) / 2) / u128::from(bounds.target);
    let within_max = u.div_ceil(u128::from(bounds.max));
    let n = nearest.max(within_max).max(1).min(u128::from(rows.max(1)));
    u64::try_from(n).unwrap_or(u64::MAX)
}

/// Classifies every input and row group.
///
/// An input is keepable if it has rows, its size is within the file range, every chunk has
/// the requested codec, with resizing on every non-empty row group is within the row-group
/// bounds (or over the maximum with a single row), and with an order in force the boundaries
/// before and after it (between consecutive non-empty row groups) are eligible cuts.
///
/// In the other inputs, with resizing on, each maximal run of consecutive non-empty row groups
/// outside the bounds is a resize run; it may cross input boundaries, but never a keepable
/// input, whose row groups are within the bounds. A run of one row group that would be
/// re-encoded into one (one below the minimum, say) is not resized, since nothing would
/// change. Every other row group that needs a codec change is re-encoded one to one, in runs
/// of consecutive such row groups within one input. The rest are copied.
pub fn classify(inputs: &Inputs, options: &Options) -> Classification {
    let seq: Vec<RowGroupId> = inputs.non_empty_row_groups().map(|(id, _)| id).collect();
    let resizing = options.row_group_size;
    let fits: Vec<Fit> = seq
        .iter()
        .map(|&id| match &resizing {
            Some(bounds) => fit(inputs.row_group(id), bounds),
            None => Fit::Within,
        })
        .collect();
    let codec: Vec<bool> = seq
        .iter()
        .map(|&id| needs_codec_change(inputs.row_group(id), options))
        .collect();

    // Each input's first and last position in `seq`.
    let mut span: Vec<Option<(usize, usize)>> = vec![None; inputs.files.len()];
    for (p, id) in seq.iter().enumerate() {
        let s = &mut span[id.input];
        *s = Some(s.map_or((p, p), |(first, _)| (first, p)));
    }

    let keepable: Vec<bool> = inputs
        .files
        .iter()
        .enumerate()
        .map(|(i, file)| {
            let Some((first, last)) = span[i] else {
                return false;
            };
            options.file_size.contains(file.bytes)
                && options.compression.is_none_or(|c| {
                    file.row_groups
                        .iter()
                        .flat_map(|rg| &rg.chunks)
                        .all(|chunk| c.satisfied_by(chunk.codec))
                })
                && fits[first..=last].iter().all(|f| *f != Fit::Outside)
                && (first == 0 || inputs.cut_eligible(seq[first - 1], seq[first]))
                && (last + 1 == seq.len() || inputs.cut_eligible(seq[last], seq[last + 1]))
        })
        .collect();

    let mut decode_runs: Vec<(usize, DecodeRun)> = Vec::new();
    let mut decoded = vec![false; seq.len()];
    if let Some(bounds) = &resizing {
        let mut p = 0;
        while p < seq.len() {
            if fits[p] != Fit::Outside {
                p += 1;
                continue;
            }
            let start = p;
            while p < seq.len() && fits[p] == Fit::Outside {
                p += 1;
            }
            let (uncompressed, rows) = seq[start..p].iter().fold((0u64, 0u64), |(u, r), &id| {
                let rg = inputs.row_group(id);
                (
                    u.saturating_add(rg.uncompressed_bytes),
                    r.saturating_add(rg.rows),
                )
            });
            let n = resized_count(uncompressed, rows, bounds);
            if p - start == 1 && n == 1 {
                continue;
            }
            decoded[start..p].fill(true);
            decode_runs.push((
                start,
                DecodeRun {
                    row_groups: seq[start..p].to_vec(),
                    kind: DecodeKind::Resize { row_groups: n },
                },
            ));
        }
    }
    let mut p = 0;
    while p < seq.len() {
        if decoded[p] || !codec[p] {
            p += 1;
            continue;
        }
        let start = p;
        while p < seq.len() && !decoded[p] && codec[p] && seq[p].input == seq[start].input {
            p += 1;
        }
        decode_runs.push((
            start,
            DecodeRun {
                row_groups: seq[start..p].to_vec(),
                kind: DecodeKind::Recompress,
            },
        ));
    }
    decode_runs.sort_by_key(|(start, _)| *start);
    let decode_runs: Vec<DecodeRun> = decode_runs.into_iter().map(|(_, r)| r).collect();

    let mut modes: Vec<Vec<RowGroupMode>> = inputs
        .files
        .iter()
        .map(|f| {
            f.row_groups
                .iter()
                .map(|rg| {
                    if rg.is_empty() {
                        RowGroupMode::Empty
                    } else {
                        RowGroupMode::Copy
                    }
                })
                .collect()
        })
        .collect();
    for (run, r) in decode_runs.iter().enumerate() {
        for id in &r.row_groups {
            modes[id.input][id.row_group] = RowGroupMode::Decode { run };
        }
    }

    let single_row_over_max = seq
        .iter()
        .zip(&fits)
        .filter(|(_, f)| **f == Fit::SingleRowOver)
        .map(|(id, _)| *id)
        .collect();

    Classification {
        keepable,
        modes,
        decode_runs,
        single_row_over_max,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resized_counts_round_to_the_target_and_respect_the_max() {
        let b = SizeRange {
            min: 25,
            target: 100,
            max: 200,
        };
        assert_eq!(resized_count(10, 5, &b), 1);
        assert_eq!(resized_count(149, 500, &b), 1);
        assert_eq!(resized_count(150, 500, &b), 2);
        assert_eq!(resized_count(1000, 500, &b), 10);
        assert_eq!(resized_count(1000, 3, &b), 3);
        // Rounding to 1 would leave 130 over a max of 120.
        let tight = SizeRange {
            min: 25,
            target: 100,
            max: 120,
        };
        assert_eq!(resized_count(130, 500, &tight), 2);
    }
}
