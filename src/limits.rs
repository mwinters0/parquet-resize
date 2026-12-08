//! Discovering the memory limit and CPU quota (cgroup v2 and v1, `/proc/meminfo`) that
//! re-encoding budgets against, and the memory budget derived from the limit (`docs/spec.md`,
//! "Memory and threads").
//!
//! [`Limits::discover`] is the entry point. It reads the real filesystem.
//! [`Limits::discover_in`] reads the same paths joined onto another root, so tests can point it
//! at a fixture tree (`tests/data/runtime/`, and trees built in `limits/tests.rs`). A root of `/`
//! is the real reading.
//!
//! **Memory limit.** `/proc/self/cgroup` says which hierarchy holds the `memory` controller: a
//! v1 line whose controller list contains `memory`, else the v2 `0::` line. The limit is the
//! smallest value of `memory.max` and `memory.high` (v2) or `memory.limit_in_bytes` (v1) at the
//! process's cgroup and at every ancestor up to the mount. With no cgroup limit, it is half of
//! `/proc/meminfo`'s `MemAvailable`.
//!
//! **CPU quota.** The same walk over `cpu.max` (v2) or `cpu.cfs_quota_us` /
//! `cpu.cfs_period_us` (v1), each level's quota divided by its period and rounded down, the
//! minimum taken, and at least 1: the rule `std::thread::available_parallelism` follows. The
//! thread count is that quota, capped by the CPUs in `/proc/self/status`'s
//! `Cpus_allowed_list`.
//!
//! **Attribution.** The cgroup and `/proc/meminfo` reading is adapted from pgdt
//! (<https://github.com/mwinters0/pgdt>, `crates/pgdt-io/src/memory.rs` and
//! `crates/pgdt-io/src/cores.rs`), Copyright 2026 Michael Winters, licensed under the Apache
//! License, Version 2.0. The facts it relies on are pgdt's `docs/design/runtime-invariants.md`,
//! RT1–RT8. Changes from pgdt: the hierarchy lookup, mount lookup and ancestor walk are shared
//! between the `memory` and `cpu` controllers; the CPU quota is read here rather than through
//! `available_parallelism`, so fixture trees can drive it; the budget keeps pgdt's reserve and
//! margin but none of its worker-pool arithmetic.

use std::fmt;
use std::path::{Path, PathBuf};

/// What the budget always leaves of a memory limit, in bytes: the memory the process holds
/// that the budget does not count. That is the binary, thread stacks, the allocator's
/// per-thread state and retained memory, footers and plan, and the copy buffer.
///
/// pgdt's value, fitted there as the smallest reserve under which its worst run stayed inside
/// [`MEMORY_MARGIN_PERCENT`] of the limit. It binds below `5 × (MEMORY_RESERVE −
/// MEMORY_UNPOOLED_BOUND)`, 640 MiB; above that the margin does.
pub const MEMORY_RESERVE: u64 = 384 << 20;

/// The share of a memory limit, in percent, that the process's predicted peak (the budget
/// plus [`MEMORY_UNPOOLED_BOUND`]) leaves unused, so that a cgroup's OOM killer reading the
/// peak still sees room. A judgement, taken from pgdt.
///
/// A constant reserve alone leaves a shrinking share of the limit as the limit grows, so the
/// margin is what keeps the headroom proportional on a large limit.
pub const MEMORY_MARGIN_PERCENT: u64 = 20;

/// A bound on what the process holds outside the budget, in bytes, used with
/// [`MEMORY_MARGIN_PERCENT`]: the budget plus this must stay within `(100 − margin)%` of the
/// limit. pgdt's value, read off its measurements.
pub const MEMORY_UNPOOLED_BOUND: u64 = 256 << 20;

/// A cgroup v1 `memory.limit_in_bytes` at or above this reads as no limit.
///
/// v1 spells "unlimited" as `PAGE_COUNTER_MAX × PAGE_SIZE`, which depends on the page size and
/// the word width, so this is a threshold and not an equality test. 4 TiB is below every such
/// value and above any memory a cgroup is given. It applies to the v2 files too, where `max`
/// spells "unlimited" and a stated value above 4 TiB is the only thing it could misread.
const NO_LIMIT_AT_OR_ABOVE: u64 = 1 << 42;

/// What the run may use: the memory limit, the budget derived from it, and the thread count.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Limits {
    /// The memory limit, and where it came from.
    pub memory_limit: MemoryLimit,
    /// What decoding and encoding may hold, in bytes ([`memory_budget`]).
    pub memory_budget: u64,
    /// The threads column encoding may use: `--threads`, else the CPU quota.
    pub threads: usize,
}

impl Limits {
    /// The limits this process runs under, with `--memory-limit` (`memory_limit`, in bytes)
    /// and `--threads` (`threads`) overriding discovery. An override skips that discovery.
    pub fn discover(
        memory_limit: Option<u64>,
        threads: Option<usize>,
    ) -> Result<Limits, LimitsError> {
        Limits::discover_in(Path::new("/"), memory_limit, threads)
    }

    /// [`Limits::discover`], reading every path joined onto `root` instead of `/`.
    pub fn discover_in(
        root: &Path,
        memory_limit: Option<u64>,
        threads: Option<usize>,
    ) -> Result<Limits, LimitsError> {
        let memory_limit = match memory_limit {
            Some(bytes) => MemoryLimit {
                bytes,
                source: MemorySource::Stated,
                read_from: None,
            },
            None => discover_memory_limit_in(root)
                .or_else(|| half_available_memory_in(root))
                .ok_or(LimitsError::NoMemoryLimit)?,
        };
        let threads = match threads {
            Some(0) => return Err(LimitsError::ZeroThreads),
            Some(n) => n,
            None => discover_threads_in(root),
        };
        let memory_budget = memory_budget(&memory_limit);
        Ok(Limits {
            memory_limit,
            memory_budget,
            threads,
        })
    }
}

/// Why [`Limits::discover`] has no answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LimitsError {
    /// No cgroup memory limit, and no `MemAvailable` in `/proc/meminfo`: the caller must state
    /// one with `--memory-limit`.
    NoMemoryLimit,
    /// `--threads 0`.
    ZeroThreads,
}

impl fmt::Display for LimitsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LimitsError::NoMemoryLimit => f.write_str(
                "no memory limit found (no cgroup limit, and no MemAvailable in /proc/meminfo); \
                 pass --memory-limit",
            ),
            LimitsError::ZeroThreads => f.write_str("--threads must be at least 1"),
        }
    }
}

impl std::error::Error for LimitsError {}

/// A memory limit, where it came from, and the file that stated it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryLimit {
    /// The limit, in bytes.
    pub bytes: u64,
    /// Where it came from.
    pub source: MemorySource,
    /// The file that stated it, under the root discovery read from; `None` for `--memory-limit`.
    /// For a cgroup limit, this is the smallest of every file at every level, which may be an
    /// ancestor's, or `memory.high` where `memory.max` was larger.
    pub read_from: Option<PathBuf>,
}

/// Where a [`MemoryLimit`] came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemorySource {
    /// `--memory-limit`.
    Stated,
    /// The cgroup v2 hierarchy: `memory.max` or `memory.high`.
    CgroupV2,
    /// A cgroup v1 hierarchy: `memory.limit_in_bytes`.
    CgroupV1,
    /// No cgroup limit: half of `/proc/meminfo`'s `MemAvailable`.
    MemAvailable,
}

impl MemorySource {
    /// The manifest's `memory_limit_source`: `--memory-limit`, `cgroup v2`, `cgroup v1` or
    /// `/proc/meminfo`.
    pub fn as_str(self) -> &'static str {
        match self {
            MemorySource::Stated => "--memory-limit",
            MemorySource::CgroupV2 => "cgroup v2",
            MemorySource::CgroupV1 => "cgroup v1",
            MemorySource::MemAvailable => "/proc/meminfo",
        }
    }
}

impl fmt::Display for MemorySource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The budget decoding and encoding may hold under `limit`, in bytes.
///
/// For a limit that is enforced (a cgroup's, or `--memory-limit`), it is the smaller of
/// - the limit less [`MEMORY_RESERVE`], and
/// - [`MEMORY_MARGIN_PERCENT`] off the limit, less [`MEMORY_UNPOOLED_BOUND`]: `80% × limit −
///   256 MiB`,
///
/// and zero when the limit is smaller than either deduction. The reserve binds below 640 MiB
/// and the margin above, so an 8 GiB limit gives a budget of about 6.15 GiB. The process holds
/// memory the budget doesn't count (the binary, thread stacks, the allocator's retained memory,
/// footers, the copy buffer), and a cgroup kills at its limit, so the budget leaves both a
/// fixed reserve and a proportional margin.
///
/// Half of `MemAvailable` is the budget as it is. No limit is enforced there, and the halving
/// is already the margin: `MemAvailable` is the host's estimate, and two processes reading it
/// each see all of it.
pub fn memory_budget(limit: &MemoryLimit) -> u64 {
    match limit.source {
        MemorySource::MemAvailable => limit.bytes,
        MemorySource::Stated | MemorySource::CgroupV2 | MemorySource::CgroupV1 => {
            let capped = limit.bytes.saturating_sub(MEMORY_RESERVE);
            // Rounding the fraction down, so the budget errs small.
            let margined = (limit.bytes / 100)
                .saturating_mul(100 - MEMORY_MARGIN_PERCENT)
                .saturating_sub(MEMORY_UNPOOLED_BOUND);
            capped.min(margined)
        }
    }
}

/// The cgroup memory limit this process runs under, or `None` where no cgroup limits it.
///
/// `None` means no limit is enforced, which is a complete statement, unlike "are we in a
/// container", which nothing answers on every runtime.
pub fn discover_memory_limit() -> Option<MemoryLimit> {
    discover_memory_limit_in(Path::new("/"))
}

/// [`discover_memory_limit`], reading every path joined onto `root`.
pub fn discover_memory_limit_in(root: &Path) -> Option<MemoryLimit> {
    let cgroups = std::fs::read_to_string(root.join("proc/self/cgroup")).ok()?;
    let (mount, path, files, source): (_, _, &[&str], _) = match hierarchy(&cgroups, "memory")? {
        Hierarchy::V1(path) => (
            v1_mount(root, "memory"),
            path,
            &["memory.limit_in_bytes"],
            MemorySource::CgroupV1,
        ),
        Hierarchy::V2(path) => (
            root.join("sys/fs/cgroup"),
            path,
            &["memory.max", "memory.high"],
            MemorySource::CgroupV2,
        ),
    };
    // Every level, and both v2 files: an ancestor's limit binds a descendant and is invisible
    // in the descendant's own file, and nothing orders `memory.high` against `memory.max`.
    // `memory.high` throttles where `memory.max` kills; either is a limit to plan under.
    let mut smallest: Option<MemoryLimit> = None;
    for dir in cgroup_dirs(&mount, path) {
        for file in files {
            let at = dir.join(file);
            if let Some(bytes) = read_limit_file(&at)
                && smallest.as_ref().is_none_or(|seen| bytes < seen.bytes)
            {
                smallest = Some(MemoryLimit {
                    bytes,
                    source,
                    read_from: Some(at),
                });
            }
        }
    }
    smallest
}

/// Half of `/proc/meminfo`'s `MemAvailable` under `root`, as a [`MemoryLimit`]: the limit to
/// plan under when no cgroup states one.
///
/// `/proc/meminfo` is the host's even inside a container, so it is read only once the cgroups
/// have answered `None`. `MemAvailable`, not `MemFree`, which leaves out reclaimable page cache
/// and under-reports on any machine that has read a large file. It is an estimate that moves
/// from second to second, and two processes reading it at once each see all of it, so the
/// limit is half of it.
fn half_available_memory_in(root: &Path) -> Option<MemoryLimit> {
    let at = root.join("proc/meminfo");
    let text = std::fs::read_to_string(&at).ok()?;
    let line = text
        .lines()
        .find_map(|line| line.strip_prefix("MemAvailable:"))?;
    let mut fields = line.split_whitespace();
    let value = fields.next()?.parse::<u64>().ok()?;
    let bytes = match fields.next() {
        // The kernel prints every size in kB; a bare number is accepted too.
        Some("kB") => value.saturating_mul(1024),
        None => value,
        Some(_) => return None,
    };
    Some(MemoryLimit {
        bytes: bytes / 2,
        source: MemorySource::MemAvailable,
        read_from: Some(at),
    })
}

/// The thread count this process may use: the cgroup CPU quota, capped by the CPUs its
/// affinity allows, and at least 1.
pub fn discover_threads() -> usize {
    discover_threads_in(Path::new("/"))
}

/// [`discover_threads`], reading every path joined onto `root`.
///
/// Where `/proc/self/status` can't be read, the CPU count is `available_parallelism`'s, which
/// is the real machine's whatever the root.
pub fn discover_threads_in(root: &Path) -> usize {
    let cpus = cpus_allowed_in(root).unwrap_or_else(|| {
        std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get)
    });
    let threads = match cpu_quota_in(root) {
        Some(quota) => cpus.min(quota),
        None => cpus,
    };
    threads.max(1)
}

/// The cgroup CPU quota under `root`, as whole CPUs, or `None` where no quota is set.
///
/// Each level's quota is divided by its period and rounded down, the smallest over the
/// process's cgroup and every ancestor is taken, and the result is at least 1. v2 reads
/// `cpu.max`, `<quota> <period>` with `max` for no quota. v1 reads `cpu.cfs_quota_us`, `-1`
/// for no quota, over `cpu.cfs_period_us`. This is a quota, not a share: `cpu.weight` and
/// `cpu.shares` are not read.
pub fn cpu_quota_in(root: &Path) -> Option<usize> {
    let cgroups = std::fs::read_to_string(root.join("proc/self/cgroup")).ok()?;
    let (mount, path, read): (_, _, fn(&Path) -> Option<u64>) = match hierarchy(&cgroups, "cpu")? {
        Hierarchy::V1(path) => (v1_mount(root, "cpu"), path, cpu_quota_v1),
        Hierarchy::V2(path) => (root.join("sys/fs/cgroup"), path, cpu_quota_v2),
    };
    let quota = cgroup_dirs(&mount, path)
        .iter()
        .filter_map(|dir| read(dir))
        .min()?;
    Some(usize::try_from(quota).unwrap_or(usize::MAX).max(1))
}

/// One v2 level's `cpu.max` as whole CPUs, rounded down; `None` for `max` or no file.
fn cpu_quota_v2(dir: &Path) -> Option<u64> {
    let text = std::fs::read_to_string(dir.join("cpu.max")).ok()?;
    let mut fields = text.split_whitespace();
    let quota = fields.next()?.parse::<u64>().ok()?;
    let period = fields.next()?.parse::<u64>().ok()?;
    quota.checked_div(period)
}

/// One v1 level's `cpu.cfs_quota_us / cpu.cfs_period_us`, rounded down; `None` for `-1` or no
/// file.
fn cpu_quota_v1(dir: &Path) -> Option<u64> {
    let read = |name| {
        std::fs::read_to_string(dir.join(name))
            .ok()?
            .trim()
            .parse::<u64>()
            .ok()
    };
    read("cpu.cfs_quota_us")?.checked_div(read("cpu.cfs_period_us")?)
}

/// How many CPUs `/proc/self/status`'s `Cpus_allowed_list` names under `root`, or `None` where
/// it can't be read.
pub fn cpus_allowed_in(root: &Path) -> Option<usize> {
    let status = std::fs::read_to_string(root.join("proc/self/status")).ok()?;
    let allowed = status
        .lines()
        .find_map(|line| line.strip_prefix("Cpus_allowed_list:"))?;
    let count = cpu_list_len(allowed.trim())?;
    (count > 0).then_some(count)
}

/// The number of CPUs in a kernel CPU list such as `0-3,8,10-11`; `None` where a part is not a
/// CPU or a range of them.
fn cpu_list_len(list: &str) -> Option<usize> {
    let mut count = 0usize;
    for part in list.split(',') {
        let (first, last): (u32, u32) = match part.split_once('-') {
            Some((first, last)) => (first.parse().ok()?, last.parse().ok()?),
            None => {
                let cpu = part.parse().ok()?;
                (cpu, cpu)
            }
        };
        if first > last {
            return None;
        }
        count += (last - first) as usize + 1;
    }
    Some(count)
}

/// Which cgroup hierarchy holds a controller, and the process's path within it.
enum Hierarchy<'a> {
    /// A v1 hierarchy carrying the controller, at this path within its own mount.
    V1(&'a str),
    /// The v2 unified hierarchy, at this path under `/sys/fs/cgroup`.
    V2(&'a str),
}

/// Which hierarchy holds `controller`, from the body of `/proc/self/cgroup`; `None` where no
/// line names one, as with no cgroups at all.
///
/// A controller lives in exactly one hierarchy, so a v1 line whose controller list contains it
/// settles the question, and the `0::` line counts only when there is none. The v2 line is
/// found by its shape, an empty controller field, never by its position or its hierarchy id,
/// which the kernel hands out cyclically. The controller field is a comma-separated list,
/// matched by membership: a v1 hierarchy carrying only a name reads `name=memory` and holds no
/// controller, and `cpuset` is not `cpu`. A dead cgroup's path ends in ` (deleted)`, which is not
/// part of the directory name.
fn hierarchy<'a>(cgroups: &'a str, controller: &str) -> Option<Hierarchy<'a>> {
    let mut unified = None;
    for line in cgroups.lines() {
        let mut fields = line.splitn(3, ':');
        let (Some(_id), Some(controllers), Some(path)) =
            (fields.next(), fields.next(), fields.next())
        else {
            continue;
        };
        let path = path.strip_suffix(" (deleted)").unwrap_or(path);
        if controllers.is_empty() {
            unified.get_or_insert(path);
        } else if controllers.split(',').any(|c| c == controller) {
            return Some(Hierarchy::V1(path));
        }
    }
    unified.map(Hierarchy::V2)
}

/// Where the v1 hierarchy carrying `controller` is mounted, from `/proc/self/mountinfo` under
/// `root`; `sys/fs/cgroup/<controller>` under `root` where that file lists no such mount.
///
/// A line's mount point is its fifth field. After the ` - ` separator come the filesystem
/// type, the source and the super options, which is where a v1 cgroup mount names its
/// controllers. Mountinfo's `\040` escaping of spaces is not undone, as `std` doesn't either:
/// a cgroup mounted under a path with a space is looked for where nothing is, so no limit is
/// found.
fn v1_mount(root: &Path, controller: &str) -> PathBuf {
    let conventional = root.join("sys/fs/cgroup").join(controller);
    let Ok(text) = std::fs::read_to_string(root.join("proc/self/mountinfo")) else {
        return conventional;
    };
    for line in text.lines() {
        let Some((before, after)) = line.split_once(" - ") else {
            continue;
        };
        let mut tail = after.split_whitespace();
        if tail.next() != Some("cgroup") {
            continue;
        }
        let _source = tail.next();
        if !tail
            .next()
            .unwrap_or("")
            .split(',')
            .any(|o| o == controller)
        {
            continue;
        }
        if let Some(point) = before.split_whitespace().nth(4) {
            return root.join(point.trim_start_matches('/'));
        }
    }
    conventional
}

/// The directory of the cgroup at `cgroup_path` under `mount`, then each ancestor's, ending
/// with `mount` itself.
///
/// The walk stops at the mount, not at a count of separators: inside a cgroup namespace the
/// namespace's root is what is mounted, so the walk never leaves it. Limits set above the
/// namespace still bind, and can't be read.
fn cgroup_dirs(mount: &Path, cgroup_path: &str) -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    let mut rel = cgroup_path.trim_matches('/');
    loop {
        dirs.push(if rel.is_empty() {
            mount.to_path_buf()
        } else {
            mount.join(rel)
        });
        match rel.rfind('/') {
            Some(at) => rel = &rel[..at],
            None if rel.is_empty() => return dirs,
            None => rel = "",
        }
    }
}

/// One memory limit file's value in bytes, or `None` where it states no limit: v2's literal
/// `max`, a value at [`NO_LIMIT_AT_OR_ABOVE`], or no file at all.
///
/// An absent file is "no limit here", not an error. The hierarchy's root has no `memory.max`,
/// and nor does a cgroup whose parent hasn't enabled the controller.
fn read_limit_file(path: &Path) -> Option<u64> {
    let text = std::fs::read_to_string(path).ok()?;
    let value = text.trim().parse::<u64>().ok()?;
    (value < NO_LIMIT_AT_OR_ABOVE).then_some(value)
}

/// The most memory this process has held resident since it started, or since the last
/// [`reset_peak_rss`]: `VmHWM` in `/proc/self/status`, in bytes. `None` where it can't be read.
///
/// What pass 1 reports beside the memory it planned for each decode run (`docs/spec.md`,
/// "Memory and threads"), so the plan can be checked against what the process really held.
pub fn peak_rss() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let line = status.lines().find(|l| l.starts_with("VmHWM:"))?;
    let kib: u64 = line
        .trim_start_matches("VmHWM:")
        .trim()
        .trim_end_matches("kB")
        .trim()
        .parse()
        .ok()?;
    kib.checked_mul(1024)
}

/// Resets [`peak_rss`] to what the process holds now, by writing `5` to `/proc/self/clear_refs`
/// (Linux ≥ 4.0). Returns whether it could.
pub fn reset_peak_rss() -> bool {
    std::fs::write("/proc/self/clear_refs", "5").is_ok()
}

#[cfg(test)]
mod tests;
