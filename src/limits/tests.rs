//! Discovery driven against filesystem roots shaped like a Linux one.
//!
//! The reader's cases build their trees in a temporary directory ([`FakeRoot`]). The committed
//! roots under `tests/data/runtime/` pin what a run with no overrides resolves to, in the
//! environments no single machine has at once:
//!
//! | Root | What it states |
//! |---|---|
//! | `v2-limit/` | cgroup v2: 8 GiB `memory.max` at the leaf, `cpu.max` of 8 CPUs, 24 CPUs allowed |
//! | `v1-limit/` | cgroup v1, mounts found through `mountinfo`: 512 MiB `memory.limit_in_bytes`, a CFS quota of 2.5 CPUs |
//! | `no-limit/` | every limit `max`: half of ~19 GiB `MemAvailable`, 24 CPUs allowed |
//! | `below-reserve/` | a 256 MiB `memory.max`, which the reserve leaves nothing of; no CPU quota, 4 CPUs allowed |
//!
//! A tree shows that the reader handles the shape it states, not that a kernel still produces
//! it.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;

const MIB: u64 = 1 << 20;
const GIB: u64 = 1 << 30;

/// A filesystem root in a fresh temporary directory, removed on drop.
struct FakeRoot(PathBuf);

impl FakeRoot {
    fn new() -> FakeRoot {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "parquet-resize-limits-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        FakeRoot(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }

    /// Write `body` at `rel`, creating the directories above it.
    fn write(&self, rel: &str, body: &str) -> &FakeRoot {
        let at = self.0.join(rel);
        std::fs::create_dir_all(at.parent().unwrap()).unwrap();
        std::fs::write(&at, body).unwrap();
        self
    }

    /// The `0::` line for a v2 process at `cgroup`.
    fn v2(&self, cgroup: &str) -> &FakeRoot {
        self.write("proc/self/cgroup", &format!("0::{cgroup}\n"))
    }

    /// A v2 cgroup directory's file `name`.
    fn v2_file(&self, cgroup: &str, name: &str, body: &str) -> &FakeRoot {
        let dir = format!("sys/fs/cgroup{cgroup}");
        let dir = dir.trim_end_matches('/');
        self.write(&format!("{dir}/{name}"), &format!("{body}\n"))
    }

    /// A v2 cgroup directory's two memory limit files, each `None` for absent.
    fn v2_limits(&self, cgroup: &str, max: Option<&str>, high: Option<&str>) -> &FakeRoot {
        if let Some(max) = max {
            self.v2_file(cgroup, "memory.max", max);
        }
        if let Some(high) = high {
            self.v2_file(cgroup, "memory.high", high);
        }
        self
    }

    /// `/proc/self/status` with `Cpus_allowed_list` set to `list`.
    fn cpus_allowed(&self, list: &str) -> &FakeRoot {
        self.write(
            "proc/self/status",
            &format!("Name:\ttest\nCpus_allowed_list:\t{list}\n"),
        )
    }
}

impl Drop for FakeRoot {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn limit_bytes(root: &FakeRoot) -> Option<u64> {
    discover_memory_limit_in(root.path()).map(|l| l.bytes)
}

fn committed(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/data/runtime")
        .join(name)
}

// The memory limit.

/// The `0::` line is found by its shape, and a dead cgroup's ` (deleted)` suffix is not part
/// of the directory name.
#[test]
fn the_unified_line_is_found_by_shape_and_stripped_of_a_deleted_suffix() {
    let root = FakeRoot::new();
    root.write(
        "proc/self/cgroup",
        "7:name=probe:/somewhere\n0::/leaf (deleted)\n",
    )
    .v2_limits("/leaf", Some("536870912"), None);
    assert_eq!(limit_bytes(&root), Some(536870912));
}

/// A v1 hierarchy carrying only a name reads `name=memory`, and holds no memory controller.
#[test]
fn a_hierarchy_merely_named_memory_is_not_the_memory_controller() {
    let root = FakeRoot::new();
    root.write("proc/self/cgroup", "3:name=memory:/decoy\n0::/leaf\n")
        .v2_limits("/leaf", Some("268435456"), None);
    assert_eq!(limit_bytes(&root), Some(268435456));
}

/// `max` at one level is not "unlimited" for the process, and an absent file is "no limit
/// here": the walk climbs past both to the ancestor that binds.
#[test]
fn an_ancestors_limit_binds_where_the_leaf_states_max() {
    let root = FakeRoot::new();
    root.v2("/job/child")
        .v2_limits("/job/child", Some("max"), Some("max"))
        .v2_limits("/job", Some("268435456"), None);
    assert_eq!(limit_bytes(&root), Some(268435456));
}

/// `memory.high` and `memory.max` are minimised together, across levels and across files.
#[test]
fn the_smallest_of_every_limit_at_every_level_is_what_binds() {
    let root = FakeRoot::new();
    root.v2("/a/b/c")
        .v2_limits("/a/b/c", Some("2147483648"), None)
        .v2_limits("/a/b", None, Some("134217728"))
        .v2_limits("/a", Some("1073741824"), None);
    assert_eq!(limit_bytes(&root), Some(134217728));
}

/// The limit names the file that stated it, which may be an ancestor's `memory.high`.
#[test]
fn a_discovered_limit_names_the_file_that_stated_it() {
    let root = FakeRoot::new();
    root.v2("/a/b")
        .v2_limits("/a/b", Some("2147483648"), None)
        .v2_limits("/a", None, Some("134217728"));
    let limit = discover_memory_limit_in(root.path()).expect("a limit binds here");
    assert_eq!(limit.bytes, 134217728);
    assert_eq!(limit.source, MemorySource::CgroupV2);
    assert_eq!(
        limit.read_from,
        Some(root.path().join("sys/fs/cgroup/a/memory.high"))
    );
}

/// Every file `max` and no cgroup file at all both read as no cgroup limit.
#[test]
fn an_unlimited_hierarchy_and_a_missing_one_both_read_as_no_limit() {
    let root = FakeRoot::new();
    root.v2("/leaf")
        .v2_limits("/leaf", Some("max"), Some("max"));
    assert_eq!(limit_bytes(&root), None);
    assert_eq!(limit_bytes(&FakeRoot::new()), None);
}

/// A v1 hierarchy is read from its own mount, found through `mountinfo`, and its "unlimited"
/// is a large number, read by a threshold. The v2 files are not consulted: the memory
/// controller lives in one hierarchy, here the v1 one.
#[test]
fn the_v1_arm_reads_its_own_mount_and_treats_a_huge_value_as_no_limit() {
    let root = FakeRoot::new();
    root.write("proc/self/cgroup", "5:memory:/svc\n0::/leaf\n")
        .write(
            "proc/self/mountinfo",
            "31 24 0:27 / /elsewhere/memory rw,nosuid - cgroup cgroup rw,memory\n",
        )
        .write("elsewhere/memory/svc/memory.limit_in_bytes", "536870912\n")
        .v2_limits("/leaf", Some("104857600"), None);
    let limit = discover_memory_limit_in(root.path()).expect("the v1 limit");
    assert_eq!(limit.bytes, 536870912);
    assert_eq!(limit.source, MemorySource::CgroupV1);

    let unset = FakeRoot::new();
    unset
        .write("proc/self/cgroup", "5:memory:/\n")
        .write(
            "proc/self/mountinfo",
            "31 24 0:27 / /sys/fs/cgroup/memory rw - cgroup cgroup rw,memory\n",
        )
        // 32-bit `PAGE_COUNTER_MAX × PAGE_SIZE`, the smallest shape "unlimited" takes.
        .write(
            "sys/fs/cgroup/memory/memory.limit_in_bytes",
            "8796093018112\n",
        );
    assert_eq!(limit_bytes(&unset), None);
}

/// With no cgroup mount in `mountinfo`, v1 reads the conventional `/sys/fs/cgroup/memory`.
#[test]
fn the_v1_arm_falls_back_to_the_conventional_mount() {
    let root = FakeRoot::new();
    root.write("proc/self/cgroup", "5:cpu,memory,cpuacct:/svc\n")
        .write(
            "sys/fs/cgroup/memory/svc/memory.limit_in_bytes",
            "268435456\n",
        );
    assert_eq!(limit_bytes(&root), Some(268435456));
}

/// With no cgroup limit, the limit is half of `MemAvailable`, converted from kB. `MemFree`
/// is in the same file and is not read.
#[test]
fn with_no_cgroup_limit_the_limit_is_half_of_memavailable() {
    let root = FakeRoot::new();
    root.v2("/")
        .v2_limits("/", Some("max"), None)
        .cpus_allowed("0")
        .write(
            "proc/meminfo",
            "MemTotal:       32774304 kB\nMemFree:         1489828 kB\n\
             MemAvailable:   20002184 kB\n",
        );
    let limits = Limits::discover_in(root.path(), None, None).unwrap();
    assert_eq!(limits.memory_limit.bytes, 20002184 * 1024 / 2);
    assert_eq!(limits.memory_limit.source, MemorySource::MemAvailable);
    assert_eq!(
        limits.memory_limit.read_from,
        Some(root.path().join("proc/meminfo"))
    );

    let bare = FakeRoot::new();
    bare.write("proc/meminfo", "MemAvailable: 1000\n");
    assert_eq!(
        half_available_memory_in(bare.path()).map(|l| l.bytes),
        Some(500)
    );
    let odd_unit = FakeRoot::new();
    odd_unit.write("proc/meminfo", "MemAvailable: 1000 MB\n");
    assert_eq!(half_available_memory_in(odd_unit.path()), None);
}

/// Nothing found anywhere is an error naming the remedy, not a guess.
#[test]
fn no_limit_and_no_meminfo_is_an_error() {
    let root = FakeRoot::new();
    root.cpus_allowed("0-1");
    assert_eq!(
        Limits::discover_in(root.path(), None, None),
        Err(LimitsError::NoMemoryLimit)
    );
    assert!(
        LimitsError::NoMemoryLimit
            .to_string()
            .contains("--memory-limit")
    );
}

// The budget.

/// An 8 GiB limit, the first workload's production pod, leaves 80% less 256 MiB.
#[test]
fn an_8_gib_limit_leaves_the_margin() {
    let limit = MemoryLimit {
        bytes: 8 * GIB,
        source: MemorySource::CgroupV2,
        read_from: None,
    };
    assert_eq!(memory_budget(&limit), (8 * GIB / 100) * 80 - 256 * MIB);
    assert_eq!(memory_budget(&limit), 6_603_512_144);
}

/// The reserve binds below `5 × (MEMORY_RESERVE − MEMORY_UNPOOLED_BOUND)` and the margin
/// above it. Both lines are arithmetic between the constants, and this notices one of them
/// moving past the other.
#[test]
fn the_reserve_binds_below_the_crossover_and_the_margin_above() {
    let crossover = 5 * (MEMORY_RESERVE - MEMORY_UNPOOLED_BOUND);
    assert_eq!(crossover, 640 * MIB);
    let stated = |bytes| MemoryLimit {
        bytes,
        source: MemorySource::Stated,
        read_from: None,
    };

    let below = crossover - 64 * MIB;
    assert_eq!(memory_budget(&stated(below)), below - MEMORY_RESERVE);
    let above = crossover + 64 * MIB;
    assert_eq!(
        memory_budget(&stated(above)),
        (above / 100) * 80 - MEMORY_UNPOOLED_BOUND
    );
    assert!(memory_budget(&stated(above)) < above - MEMORY_RESERVE);
}

/// A limit at or below the reserve leaves nothing, rather than wrapping.
#[test]
fn a_limit_below_the_reserve_leaves_no_budget() {
    for bytes in [0, MIB, MEMORY_RESERVE] {
        let limit = MemoryLimit {
            bytes,
            source: MemorySource::CgroupV1,
            read_from: None,
        };
        assert_eq!(memory_budget(&limit), 0, "{bytes}");
    }
}

/// Half of `MemAvailable` is the budget as it stands: the halving is its margin.
#[test]
fn half_of_memavailable_is_not_carved_again() {
    let limit = MemoryLimit {
        bytes: 4 * GIB,
        source: MemorySource::MemAvailable,
        read_from: None,
    };
    assert_eq!(memory_budget(&limit), 4 * GIB);
}

// Overrides.

/// `--memory-limit` and `--threads` skip discovery: an empty root still answers.
#[test]
fn overrides_skip_discovery() {
    let root = FakeRoot::new();
    let limits = Limits::discover_in(root.path(), Some(8 * GIB), Some(3)).unwrap();
    assert_eq!(
        limits,
        Limits {
            memory_limit: MemoryLimit {
                bytes: 8 * GIB,
                source: MemorySource::Stated,
                read_from: None
            },
            memory_budget: 6_603_512_144,
            threads: 3,
        }
    );
    assert_eq!(limits.memory_limit.source.as_str(), "--memory-limit");
}

/// `--threads 0` is refused.
#[test]
fn zero_threads_is_refused() {
    let root = FakeRoot::new();
    assert_eq!(
        Limits::discover_in(root.path(), Some(GIB), Some(0)),
        Err(LimitsError::ZeroThreads)
    );
}

// The CPU quota.

/// `cpu.max` is `<quota> <period>`, divided and rounded down, at least 1; `max` is no quota.
#[test]
fn a_v2_quota_is_divided_rounded_down_and_floored_at_one() {
    for (cpu_max, quota) in [
        ("200000 100000", Some(2)),
        ("350000 100000", Some(3)),
        ("50000 100000", Some(1)),
        ("800000 50000", Some(16)),
        ("max 100000", None),
    ] {
        let root = FakeRoot::new();
        root.v2("/job").v2_file("/job", "cpu.max", cpu_max);
        assert_eq!(cpu_quota_in(root.path()), quota, "{cpu_max}");
    }
}

/// The smallest quota over the cgroup and every ancestor binds, past a leaf's `max`.
#[test]
fn the_smallest_quota_at_any_level_binds() {
    let root = FakeRoot::new();
    root.v2("/a/b/c")
        .v2_file("/a/b/c", "cpu.max", "max 100000")
        .v2_file("/a/b", "cpu.max", "400000 100000")
        .v2_file("/a", "cpu.max", "150000 100000");
    assert_eq!(cpu_quota_in(root.path()), Some(1));

    let unset = FakeRoot::new();
    unset.v2("/a/b").v2_file("/a/b", "cpu.max", "max 100000");
    assert_eq!(cpu_quota_in(unset.path()), None);
    assert_eq!(cpu_quota_in(FakeRoot::new().path()), None);
}

/// v1 divides `cpu.cfs_quota_us` by `cpu.cfs_period_us` at the `cpu` controller's mount,
/// found through `mountinfo`; `-1` is no quota. `cpuset` is not `cpu`.
#[test]
fn a_v1_cfs_quota_is_read_from_the_cpu_controllers_mount() {
    let root = FakeRoot::new();
    root.write(
        "proc/self/cgroup",
        "6:cpuset:/decoy\n4:cpu,cpuacct:/svc/leaf\n0::/\n",
    )
    .write(
        "proc/self/mountinfo",
        "30 24 0:26 / /sys/fs/cgroup/cpuset rw - cgroup cgroup rw,cpuset\n\
             31 24 0:27 / /sys/fs/cgroup/cpu,cpuacct rw - cgroup cgroup rw,cpu,cpuacct\n",
    )
    .write(
        "sys/fs/cgroup/cpu,cpuacct/svc/leaf/cpu.cfs_quota_us",
        "-1\n",
    )
    .write(
        "sys/fs/cgroup/cpu,cpuacct/svc/leaf/cpu.cfs_period_us",
        "100000\n",
    )
    .write("sys/fs/cgroup/cpu,cpuacct/svc/cpu.cfs_quota_us", "250000\n")
    .write(
        "sys/fs/cgroup/cpu,cpuacct/svc/cpu.cfs_period_us",
        "100000\n",
    );
    assert_eq!(cpu_quota_in(root.path()), Some(2));

    let unset = FakeRoot::new();
    unset
        .write("proc/self/cgroup", "4:cpu,cpuacct:/\n")
        .write("sys/fs/cgroup/cpu/cpu.cfs_quota_us", "-1\n")
        .write("sys/fs/cgroup/cpu/cpu.cfs_period_us", "100000\n");
    assert_eq!(cpu_quota_in(unset.path()), None);
}

/// The thread count is the quota capped by the CPUs allowed, or the CPUs allowed with no
/// quota.
#[test]
fn threads_are_the_quota_capped_by_the_cpus_allowed() {
    let root = FakeRoot::new();
    root.v2("/job")
        .v2_file("/job", "cpu.max", "800000 100000")
        .cpus_allowed("0-3");
    assert_eq!(discover_threads_in(root.path()), 4);

    let roomy = FakeRoot::new();
    roomy
        .v2("/job")
        .v2_file("/job", "cpu.max", "300000 100000")
        .cpus_allowed("0-23");
    assert_eq!(discover_threads_in(roomy.path()), 3);

    let free = FakeRoot::new();
    free.v2("/job").cpus_allowed("0-3,8,10-11");
    assert_eq!(discover_threads_in(free.path()), 7);
}

/// A kernel CPU list counts its CPUs; anything else is unreadable.
#[test]
fn cpu_lists_are_counted_and_malformed_ones_refused() {
    assert_eq!(cpu_list_len("0"), Some(1));
    assert_eq!(cpu_list_len("0-23"), Some(24));
    assert_eq!(cpu_list_len("0-3,8,10-11"), Some(7));
    assert_eq!(cpu_list_len("3-1"), None);
    assert_eq!(cpu_list_len("0-x"), None);
    assert_eq!(cpu_list_len(""), None);
}

// The committed roots: what a run with no overrides resolves to.

#[test]
fn the_v2_root_resolves_to_its_limit_and_quota() {
    let root = committed("v2-limit");
    let limits = Limits::discover_in(&root, None, None).unwrap();
    assert_eq!(limits.memory_limit.bytes, 8 * GIB);
    assert_eq!(limits.memory_limit.source.as_str(), "cgroup v2");
    assert_eq!(
        limits.memory_limit.read_from,
        Some(root.join("sys/fs/cgroup/job/memory.max"))
    );
    assert_eq!(limits.memory_budget, 6_603_512_144);
    assert_eq!(limits.threads, 8);
}

#[test]
fn the_v1_root_resolves_to_its_limit_and_quota() {
    let root = committed("v1-limit");
    let limits = Limits::discover_in(&root, None, None).unwrap();
    assert_eq!(limits.memory_limit.bytes, 512 * MIB);
    assert_eq!(limits.memory_limit.source.as_str(), "cgroup v1");
    assert_eq!(limits.memory_budget, 512 * MIB - MEMORY_RESERVE);
    assert_eq!(limits.threads, 2);
}

#[test]
fn the_unlimited_root_resolves_to_half_of_memavailable() {
    let root = committed("no-limit");
    let limits = Limits::discover_in(&root, None, None).unwrap();
    assert_eq!(limits.memory_limit.bytes, 20002184 * 1024 / 2);
    assert_eq!(limits.memory_limit.source.as_str(), "/proc/meminfo");
    assert_eq!(limits.memory_budget, limits.memory_limit.bytes);
    assert_eq!(limits.threads, 24);
}

#[test]
fn the_below_reserve_root_resolves_to_no_budget() {
    let root = committed("below-reserve");
    let limits = Limits::discover_in(&root, None, None).unwrap();
    assert_eq!(limits.memory_limit.bytes, 256 * MIB);
    assert_eq!(limits.memory_budget, 0);
    assert_eq!(limits.threads, 4);
}

/// The real root answers something, whatever this machine is: at least one thread, and a
/// limit wherever `/proc/meminfo` exists.
#[test]
fn the_real_root_answers() {
    assert!(discover_threads() >= 1);
    if Path::new("/proc/meminfo").exists() {
        let limits = Limits::discover(None, None).unwrap();
        assert!(limits.memory_limit.bytes > 0);
        assert!(limits.memory_budget <= limits.memory_limit.bytes);
    }
}

#[test]
fn peak_rss_counts_what_was_touched_and_resets() {
    let Some(before) = peak_rss() else {
        eprintln!("no VmHWM in /proc/self/status; skipped");
        return;
    };
    assert!(before > 0);
    // Touch 64 MiB, so the peak is at least that much above nothing.
    let mut block = vec![0u8; 64 << 20];
    for page in block.chunks_mut(4096) {
        page[0] = 1;
    }
    std::hint::black_box(&block);
    let touched = peak_rss().expect("read once");
    assert!(touched >= 64 << 20, "VmHWM {touched} after touching 64 MiB");
    drop(block);
    if reset_peak_rss() {
        // Freed to the OS (a block this large is its own mapping), so the reset peak is lower.
        assert!(peak_rss().expect("read once") < touched);
    }
}
