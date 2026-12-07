//! The planner proper (`docs/spec.md`, "Planning", steps 2–4): where to cut a sequence of
//! units into outputs, and which kept files the floor merges into a neighbouring run.
//!
//! Both functions are pure, and know nothing of Parquet: a [`Unit`] is a size in compressed
//! bytes and whether a cut may fall before it. `plan` runs them over estimated units, and `write`
//! over the exact units pass 1 leaves.
//!
//! **The objective.** [`cut`] minimises Σ (size − target)² over the pieces, which is
//! Σ (size / target − 1)² scaled by target², computed in exact integers (`u128`) so that ties
//! and the result never depend on floating point. Ties go to fewer pieces, then to the plan
//! whose last cut is earliest, then whose cut before that is earliest, and so on.
//!
//! **The floor** is a hard constraint: a piece smaller than `min` is allowed only when it is the
//! whole sequence and the sequence's total is below `min`. A sequence whose total is at least
//! `min` always has a plan (one piece), so the only case left is a run whose total is below the
//! floor, which [`arrange`] merges with a kept neighbour.
//!
//! **Linear time.** In an optimal plan, no piece holds an eligible cut with at least `target`
//! bytes on each side: cutting there lowers the cost by 2ab − target² > 0 (with a and b the two
//! sides) and leaves two pieces of at least `target ≥ min` bytes. So for a piece ending at `e`,
//! let k be the latest eligible cut with at least `target` bytes after it. The piece starts at k
//! or later, or less than `target` bytes before k. The dynamic program looks only at those
//! starts, which the planner would never beat by looking further, so the result equals the full
//! O(B²) program's (a test checks this). Each end looks at the eligible cuts within two windows of
//! `target` bytes, which is linear in the unit count for any fixed ratio of target to unit size.

use std::ops::Range;

use crate::options::SizeRange;

/// One unit the planner places: a copied row group, or a row group re-encoded into staging.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Unit {
    /// Compressed bytes: the sum of its chunks' `total_compressed_size`.
    pub bytes: u64,
    /// Whether an output may begin with this unit, after the unit before it. Ignored for the
    /// first unit of a sequence, which always begins a piece.
    pub cut_before: bool,
}

/// The cost of a piece of `size` bytes: (size − target)², saturating.
fn piece_cost(size: u128, target: u128) -> u128 {
    let d = size.abs_diff(target);
    d.saturating_mul(d)
}

/// The objective's value for `pieces` of `units`: Σ (size − target)², saturating at
/// `u128::MAX` (which only sizes above 2⁶⁴ bytes reach).
pub fn cost(units: &[Unit], pieces: &[Range<usize>], target: u64) -> u128 {
    pieces
        .iter()
        .map(|p| {
            let size: u128 = units[p.clone()].iter().map(|u| u128::from(u.bytes)).sum();
            piece_cost(size, target.into())
        })
        .fold(0u128, u128::saturating_add)
}

/// The best plan found so far for the units before a cut.
#[derive(Debug, Clone, Copy)]
struct Best {
    cost: u128,
    pieces: u32,
    /// Where its last piece starts.
    start: usize,
}

/// Cuts `units` into consecutive pieces, minimising Σ (size − `range.target`)² with no piece
/// below `range.min` (see the module documentation for the tie rule and the floor). Returns the
/// pieces in order; they cover every unit. No units, no pieces.
pub fn cut(units: &[Unit], range: &SizeRange) -> Vec<Range<usize>> {
    let n = units.len();
    if n == 0 {
        return Vec::new();
    }
    let target = u128::from(range.target);
    let min = u128::from(range.min.min(range.target));
    let mut prefix = Vec::with_capacity(n + 1);
    prefix.push(0u128);
    for u in units {
        prefix.push(prefix.last().unwrap() + u128::from(u.bytes));
    }
    if prefix[n] < min {
        return std::iter::once(0..n).collect();
    }

    // Where a piece may start: the beginning, and every eligible cut.
    let starts: Vec<usize> = std::iter::once(0)
        .chain((1..n).filter(|&j| units[j].cut_before))
        .collect();
    let mut best: Vec<Option<Best>> = vec![None; n + 1];
    best[0] = Some(Best {
        cost: 0,
        pieces: 0,
        start: 0,
    });
    for (count, &end) in starts[1..].iter().chain(std::iter::once(&n)).enumerate() {
        // The starts before `end` are `starts[..=count]`. Those leaving fewer than `min` bytes
        // can't start the last piece; skipping them can't skip the anchor, as `target ≥ min`.
        let feasible = starts[..=count].partition_point(|&s| prefix[end] - prefix[s] >= min);
        let mut found: Option<Best> = None;
        // P[k] for the latest eligible cut with at least `target` bytes after it, once seen.
        let mut anchor: Option<u128> = None;
        for &start in starts[..feasible].iter().rev() {
            if anchor.is_some_and(|k| k - prefix[start] >= target) {
                break;
            }
            let size = prefix[end] - prefix[start];
            if let Some(before) = best[start] {
                let candidate = Best {
                    cost: before.cost.saturating_add(piece_cost(size, target)),
                    pieces: before.pieces + 1,
                    start,
                };
                // Starts come latest first, so `<=` lets an equal plan with an earlier last cut
                // replace a later one.
                if found.is_none_or(|f| (candidate.cost, candidate.pieces) <= (f.cost, f.pieces)) {
                    found = Some(candidate);
                }
            }
            if anchor.is_none() && size >= target {
                anchor = Some(prefix[start]);
            }
        }
        best[end] = found;
    }

    let mut pieces = Vec::new();
    let mut end = n;
    while end > 0 {
        let b = best[end].expect("a sequence of at least `min` bytes always has a plan");
        pieces.push(b.start..end);
        end = b.start;
    }
    pieces.reverse();
    pieces
}

/// One input, as [`arrange`] sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Slot {
    /// Whether the input may be kept as it is (`docs/spec.md`, "Planning", step 1).
    pub keep: bool,
    /// Its size on disk: which of two kept neighbours is smaller.
    pub bytes: u64,
    /// Its units, as indices into the unit sequence. Slots' units are consecutive and in order:
    /// each slot's range starts where the previous one's ends. A kept slot has its row groups
    /// here too, as copied units, for when the floor merges it into a run.
    pub units: Range<usize>,
}

/// One output: a kept input, or a piece of the unit sequence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Piece {
    /// Input `.0`, kept as it is.
    Kept(usize),
    /// These units, written into a new file.
    Units(Range<usize>),
}

/// The outputs, in data order, and which inputs that could have been kept the floor merged
/// into a run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Arrangement {
    pub pieces: Vec<Piece>,
    /// Inputs that could have been kept but are rewritten, in the order the floor merged them.
    pub merged: Vec<usize>,
}

/// Plans every input: kept slots stay as they are, and each maximal run of the other slots is
/// cut by [`cut`] on its own.
///
/// **The floor across runs.** A run whose units total less than `range.min` (and more than
/// nothing) can't meet the floor by itself. It is merged with its smaller kept neighbour by file
/// size (the one before it on a tie): that neighbour is no longer kept, so it and any run on its
/// other side join this run, and its row groups become copied units. This repeats, the first such
/// run in data order each time, until no run is below the floor or one has no kept neighbour,
/// which means it is the whole input. Each round un-keeps one slot, so it ends.
pub fn arrange(slots: &[Slot], units: &[Unit], range: &SizeRange) -> Arrangement {
    for pair in slots.windows(2) {
        assert_eq!(pair[0].units.end, pair[1].units.start, "slots out of order");
    }
    let mut keep: Vec<bool> = slots.iter().map(|s| s.keep).collect();
    let mut merged = Vec::new();
    let run_units = |run: &Range<usize>| slots[run.start].units.start..slots[run.end - 1].units.end;
    loop {
        let short = runs(&keep).into_iter().find_map(|run| {
            let total: u128 = units[run_units(&run)]
                .iter()
                .map(|u| u128::from(u.bytes))
                .sum();
            let before = run.start.checked_sub(1);
            let after = (run.end < slots.len()).then_some(run.end);
            if total == 0 || total >= u128::from(range.min) {
                return None;
            }
            match (before, after) {
                (None, None) => None,
                (Some(b), None) => Some(b),
                (None, Some(a)) => Some(a),
                (Some(b), Some(a)) => Some(if slots[a].bytes < slots[b].bytes {
                    a
                } else {
                    b
                }),
            }
        });
        match short {
            Some(slot) => {
                keep[slot] = false;
                merged.push(slot);
            }
            None => break,
        }
    }

    let mut pieces = Vec::new();
    let mut runs = runs(&keep).into_iter().peekable();
    let mut i = 0;
    while i < slots.len() {
        if keep[i] {
            pieces.push(Piece::Kept(i));
            i += 1;
            continue;
        }
        let run = runs.next().expect("a run starts at every slot not kept");
        debug_assert_eq!(run.start, i);
        let at = run_units(&run);
        pieces.extend(
            cut(&units[at.clone()], range)
                .into_iter()
                .map(|p| Piece::Units(p.start + at.start..p.end + at.start)),
        );
        i = run.end;
    }
    Arrangement { pieces, merged }
}

/// The maximal runs of slots not kept, in order.
fn runs(keep: &[bool]) -> Vec<Range<usize>> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < keep.len() {
        if keep[i] {
            i += 1;
            continue;
        }
        let start = i;
        while i < keep.len() && !keep[i] {
            i += 1;
        }
        out.push(start..i);
    }
    out
}

#[cfg(test)]
#[allow(clippy::single_range_in_vec_init)]
mod tests {
    use super::*;
    use crate::options::MIB;
    use proptest::prelude::*;

    fn range(min: u64, target: u64, max: u64) -> SizeRange {
        SizeRange { min, target, max }
    }

    fn units(sizes: &[u64]) -> Vec<Unit> {
        sizes
            .iter()
            .map(|&bytes| Unit {
                bytes,
                cut_before: true,
            })
            .collect()
    }

    fn sizes(units: &[Unit], pieces: &[Range<usize>]) -> Vec<u64> {
        pieces
            .iter()
            .map(|p| units[p.clone()].iter().map(|u| u.bytes).sum())
            .collect()
    }

    /// Every set of eligible cuts, each plan's pieces.
    fn all_plans(units: &[Unit]) -> Vec<Vec<Range<usize>>> {
        let eligible: Vec<usize> = (1..units.len()).filter(|&j| units[j].cut_before).collect();
        (0u32..1 << eligible.len())
            .map(|mask| {
                let mut bounds = vec![0];
                bounds.extend(
                    eligible
                        .iter()
                        .enumerate()
                        .filter(|(b, _)| mask & (1 << b) != 0)
                        .map(|(_, &j)| j),
                );
                bounds.push(units.len());
                bounds.windows(2).map(|w| w[0]..w[1]).collect()
            })
            .collect()
    }

    /// The plan [`cut`] must return, by enumerating every eligible cut set: the feasible plan
    /// with the least cost, then the fewest pieces, then the earliest cuts from the last one
    /// back.
    fn brute_force(units: &[Unit], range: &SizeRange) -> Vec<Range<usize>> {
        if units.is_empty() {
            return Vec::new();
        }
        let total: u64 = units.iter().map(|u| u.bytes).sum();
        all_plans(units)
            .into_iter()
            .filter(|plan| {
                let s = sizes(units, plan);
                s.iter().all(|&x| x >= range.min) || (plan.len() == 1 && total < range.min)
            })
            .min_by_key(|plan| {
                let reversed_cuts: Vec<usize> = plan.iter().rev().map(|p| p.start).collect();
                (cost(units, plan, range.target), plan.len(), reversed_cuts)
            })
            .unwrap()
    }

    /// The same program as [`cut`], looking at every start: the reference the window must
    /// match.
    fn full_dp(units: &[Unit], range: &SizeRange) -> Vec<Range<usize>> {
        let n = units.len();
        if n == 0 {
            return Vec::new();
        }
        let size = |a: usize, b: usize| units[a..b].iter().map(|u| u128::from(u.bytes)).sum();
        let total: u128 = size(0, n);
        if total < u128::from(range.min) {
            return vec![0..n];
        }
        let ends: Vec<usize> = (1..n).filter(|&j| units[j].cut_before).chain([n]).collect();
        let mut best: Vec<Option<(u128, u32, usize)>> = vec![None; n + 1];
        best[0] = Some((0, 0, 0));
        for &e in &ends {
            for s in (0..e).filter(|&s| s == 0 || units[s].cut_before) {
                let sz: u128 = size(s, e);
                if sz < u128::from(range.min) {
                    continue;
                }
                if let Some((c, p, _)) = best[s] {
                    let cand = (c + piece_cost(sz, range.target.into()), p + 1, s);
                    if best[e].is_none_or(|b| (cand.0, cand.1, cand.2) < (b.0, b.1, b.2)) {
                        best[e] = Some(cand);
                    }
                }
            }
        }
        let mut out = Vec::new();
        let mut e = n;
        while e > 0 {
            let s = best[e].unwrap().2;
            out.push(s..e);
            e = s;
        }
        out.reverse();
        out
    }

    #[test]
    fn a_large_row_group_absorbs_its_small_neighbours() {
        // The spec's example: 10 + 202 + 10 MiB with a target of 150 is one 222 MiB file.
        let u = units(&[10 * MIB, 202 * MIB, 10 * MIB]);
        let r = range(75 * MIB, 150 * MIB, 300 * MIB);
        let pieces = cut(&u, &r);
        assert_eq!(sizes(&u, &pieces), [222 * MIB]);
        // Even with no floor, cutting the small ones off costs more.
        let r = range(1, 150 * MIB, 300 * MIB);
        assert_eq!(sizes(&u, &cut(&u, &r)), [222 * MIB]);
    }

    #[test]
    fn a_small_total_is_one_piece() {
        let u = units(&[MIB, 2 * MIB, 3 * MIB]);
        let r = range(75 * MIB, 150 * MIB, 300 * MIB);
        assert_eq!(cut(&u, &r), [0..3]);
        assert_eq!(cut(&[], &r), Vec::<Range<usize>>::new());
    }

    #[test]
    fn the_objective_picks_the_count() {
        let u = units(&[50 * MIB; 9]);
        let r = range(75 * MIB, 150 * MIB, 300 * MIB);
        assert_eq!(sizes(&u, &cut(&u, &r)), [150 * MIB; 3]);
        // [100][100] costs 2 × 50², [200] costs 50².
        let u = units(&[100, 100]);
        let r = range(1, 150, 300);
        assert_eq!(cut(&u, &r), [0..2]);
    }

    #[test]
    fn ties_go_to_fewer_pieces_then_earlier_cuts() {
        // Target 10, units 5, 10, 5: [5 10][5], [5][10 5] and [5][10][5] all cost 50, and
        // [5 10 5] costs 100. Two pieces beat three, and the earlier last cut wins.
        let u = units(&[5, 10, 5]);
        let r = range(1, 10, 100);
        assert_eq!(cut(&u, &r), [0..1, 1..3]);
        assert_eq!(cut(&u, &r), brute_force(&u, &r));
    }

    #[test]
    fn cuts_only_where_allowed() {
        let mut u = units(&[100; 6]);
        for unit in &mut u[1..] {
            unit.cut_before = false;
        }
        u[3].cut_before = true;
        let r = range(10, 100, 200);
        assert_eq!(cut(&u, &r), [0..3, 3..6]);
    }

    #[test]
    fn the_floor_is_a_hard_constraint() {
        // Target 10, units 10 and 6: [10][6] costs 16 and [16] costs 36, so only the floor
        // (min 8) makes it one piece.
        let u = units(&[10, 6]);
        assert_eq!(cut(&u, &range(1, 10, 100)), [0..1, 1..2]);
        assert_eq!(cut(&u, &range(8, 10, 100)), [0..2]);
    }

    #[test]
    fn plans_twenty_thousand_units_quickly() {
        // Row groups from a few KiB to twice the target, every fifth boundary a tie.
        let target = 150 * MIB;
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let mixed: Vec<Unit> = (0..20_000)
            .map(|i| Unit {
                bytes: 4096 + next() % (2 * target),
                cut_before: i % 5 != 0,
            })
            .collect();
        // Thousands of tiny row groups per target.
        let tiny: Vec<Unit> = (0..20_000)
            .map(|i| Unit {
                bytes: 64 * 1024 + next() % (64 * 1024),
                cut_before: i % 7 != 0,
            })
            .collect();
        let r = range(target / 2, target, target * 2);
        for u in [&mixed, &tiny] {
            let started = std::time::Instant::now();
            let pieces = cut(u, &r);
            let took = started.elapsed();
            assert_eq!(pieces.first().unwrap().start, 0);
            assert_eq!(pieces.last().unwrap().end, u.len());
            assert!(took.as_secs_f64() < 5.0, "took {took:?}");
        }
    }

    fn arb_units(max_len: usize, max_bytes: u64) -> impl Strategy<Value = Vec<Unit>> {
        prop::collection::vec(
            (1..=max_bytes, prop::bool::weighted(0.7))
                .prop_map(|(bytes, cut_before)| Unit { bytes, cut_before }),
            0..=max_len,
        )
    }

    fn arb_range(max_target: u64) -> impl Strategy<Value = SizeRange> {
        (1..=max_target)
            .prop_flat_map(|target| (1..=target, Just(target)))
            .prop_map(|(min, target)| SizeRange {
                min,
                target,
                max: target * 2,
            })
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(2000))]

        #[test]
        fn pieces_cover_every_unit_in_order(u in arb_units(40, 100), r in arb_range(300)) {
            let pieces = cut(&u, &r);
            let mut at = 0;
            for p in &pieces {
                prop_assert_eq!(p.start, at);
                prop_assert!(p.end > p.start);
                at = p.end;
            }
            prop_assert_eq!(at, u.len());
        }

        #[test]
        fn cuts_fall_only_at_eligible_boundaries(u in arb_units(40, 100), r in arb_range(300)) {
            for p in cut(&u, &r).iter().skip(1) {
                prop_assert!(u[p.start].cut_before, "cut before unit {}", p.start);
            }
        }

        #[test]
        fn no_piece_is_below_the_floor_unless_the_total_is(
            u in arb_units(40, 100), r in arb_range(300)
        ) {
            let pieces = cut(&u, &r);
            let total: u64 = u.iter().map(|x| x.bytes).sum();
            if total < r.min {
                prop_assert!(pieces.len() <= 1);
            } else {
                for s in sizes(&u, &pieces) {
                    prop_assert!(s >= r.min, "{s} < {}", r.min);
                }
            }
        }

        #[test]
        fn planning_is_deterministic(u in arb_units(40, 100), r in arb_range(300)) {
            prop_assert_eq!(cut(&u, &r), cut(&u.clone(), &r));
        }

        #[test]
        fn small_inputs_match_brute_force(u in arb_units(10, 60), r in arb_range(150)) {
            prop_assert_eq!(cut(&u, &r), brute_force(&u, &r));
        }

        #[test]
        fn the_window_matches_the_full_program(u in arb_units(200, 100), r in arb_range(400)) {
            prop_assert_eq!(cut(&u, &r), full_dp(&u, &r));
        }
    }

    fn slot(keep: bool, bytes: u64, units: Range<usize>) -> Slot {
        Slot { keep, bytes, units }
    }

    #[test]
    fn a_short_run_merges_into_its_smaller_kept_neighbour() {
        let r = range(75 * MIB, 150 * MIB, 300 * MIB);
        // kept 150 | 5 + 2 | kept 140: the run merges into the 140 after it.
        let u = units(&[150 * MIB, 5 * MIB, 2 * MIB, 140 * MIB]);
        let slots = [
            slot(true, 150 * MIB, 0..1),
            slot(false, 5 * MIB, 1..2),
            slot(false, 2 * MIB, 2..3),
            slot(true, 140 * MIB, 3..4),
        ];
        let a = arrange(&slots, &u, &r);
        assert_eq!(a.pieces, [Piece::Kept(0), Piece::Units(1..4)]);
        assert_eq!(a.merged, [3]);
        // kept 150 | 5 + 2 | kept 150: a tie goes to the neighbour before.
        let mut slots = slots;
        slots[3].bytes = 150 * MIB;
        let a = arrange(&slots, &u, &r);
        assert_eq!(a.pieces, [Piece::Units(0..3), Piece::Kept(3)]);
        assert_eq!(a.merged, [0]);
    }

    #[test]
    fn merging_joins_the_runs_on_both_sides() {
        let r = range(75 * MIB, 150 * MIB, 300 * MIB);
        // 5 | kept 100 | 200: the 5 merges into the 100, which joins the 200 after it.
        let u = units(&[5 * MIB, 100 * MIB, 200 * MIB]);
        let slots = [
            slot(false, 5 * MIB, 0..1),
            slot(true, 100 * MIB, 1..2),
            slot(false, 200 * MIB, 2..3),
        ];
        let a = arrange(&slots, &u, &r);
        assert_eq!(a.merged, [1]);
        assert_eq!(a.pieces, [Piece::Units(0..2), Piece::Units(2..3)]);
    }

    #[test]
    fn a_whole_input_below_the_floor_is_one_output() {
        let r = range(75 * MIB, 150 * MIB, 300 * MIB);
        let u = units(&[MIB, MIB]);
        let slots = [slot(false, MIB, 0..1), slot(false, MIB, 1..2)];
        let a = arrange(&slots, &u, &r);
        assert_eq!(a.pieces, [Piece::Units(0..2)]);
        assert!(a.merged.is_empty());
    }

    #[test]
    fn runs_without_units_write_nothing() {
        let r = range(75 * MIB, 150 * MIB, 300 * MIB);
        let u = units(&[150 * MIB, 150 * MIB]);
        let slots = [
            slot(true, 150 * MIB, 0..1),
            slot(false, 0, 1..1),
            slot(true, 150 * MIB, 1..2),
        ];
        let a = arrange(&slots, &u, &r);
        assert_eq!(a.pieces, [Piece::Kept(0), Piece::Kept(2)]);
        assert!(a.merged.is_empty());
        assert!(arrange(&[], &[], &r).pieces.is_empty());
    }

    #[test]
    fn merging_repeats_until_the_floor_holds() {
        let r = range(75 * MIB, 150 * MIB, 300 * MIB);
        // A kept file whose chunks are below the floor by themselves (its footer is large):
        // 1 | kept (70 of chunks, 80 on disk) | kept 200. The 1 merges into the 80, still
        // short at 71, so the 200 joins too.
        let u = units(&[MIB, 70 * MIB, 200 * MIB]);
        let slots = [
            slot(false, MIB, 0..1),
            slot(true, 80 * MIB, 1..2),
            slot(true, 200 * MIB, 2..3),
        ];
        let a = arrange(&slots, &u, &r);
        assert_eq!(a.merged, [1, 2]);
        // [1 70][200] would leave 71 below the floor, so it is one piece.
        assert_eq!(a.pieces, [Piece::Units(0..3)]);
    }
}
