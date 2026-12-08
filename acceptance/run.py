#!/usr/bin/env -S uv run --script
# /// script
# requires-python = "==3.14.7"
# dependencies = ["pyarrow==26.0.1", "duckdb==2.0.1"]
#
# [tool.uv]
# exclude-newer = "2026-12-07T00:00:00Z"
# ///
"""Acceptance runs of parquet-resize over the datanommer pipeline's data (docs/spec.md, "Testing",
item 3). Run by hand or as `mise run acceptance -- …`, never in CI.

Each run is one month of one table: its files, in name order (the pipeline's order), go through
`parquet-resize write` inside `bin/contained` (8 GiB, 8 CPUs; inputs read-only), into a fresh
directory under --scratch. Then:

- the exit code is 0, and the manifest agrees with the files: names, sizes, rows, row groups,
  nothing estimated, nothing left in the out or staging directory but the outputs;
- the pipeline's own checks pass, copied from its `src/dnp/checks.py` and `coalesce.py`: columns
  against its expected schema, rows, no NULL or missing statistic in a sort key, rows never
  descending across the files in order, each file's first key above the previous file's, and an
  equal row-multiset hash of inputs and outputs (DuckDB, `sum(hash(*COLUMNS(*)))`);
- pyarrow reads every output's footer: the Arrow schema is the inputs' (`string_view` columns
  included), every row group declares the inputs' `sorting_columns`, and every chunk has a column
  and an offset index. DuckDB reads every value of every output (the hash);
- with --pgdt-image, pgdt (DataFusion, contained) declares the outputs' order with `CREATE
  EXTERNAL TABLE … WITH ORDER`, and an `EXPLAIN` of an ordered scan must hold no `SortExec`.

Wall time, CPU-seconds, memory (anon max and memory.peak, from bin/contained) and output sizes go
to a summary: a table on stdout, and JSON in --summary.

Runs:
- `--month TABLE:YYYY-MM` runs from the daily files under --daily, a reflink copy of the
  pipeline's daily export (`<root>/<table>/year=<Y>/month=<M>/`), read in place, read-only.
- `--rerun TABLE:YYYY-MM` runs from a coalesced month under --coalesced, adding `--recompress
  mismatch`. The month's files are first reflink-copied (`cp --reflink=auto`) into the run's
  directory and the run reads the copy, so nothing under --coalesced is opened for writing.
- With neither, the spec's table runs: its six months from daily files, and 2022-07 and 2026-10
  of `messages` again from their coalesced output.

The DuckDB hash runs in this process, held to --hash-memory and --hash-threads; the tool and
pgdt run contained. --scratch must lie outside --daily and --coalesced.

    mise run release-build      # the binary this runs by default
    mise run acceptance -- --daily <daily v1 copy> --coalesced <v1 tree> --scratch <dir>
    mise run acceptance -- --daily <dir> --scratch <dir> --month messages:2014-06
"""

import argparse
import json
import os
import re
import shutil
import statistics
import subprocess
import sys
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

REPO = Path(__file__).resolve().parent.parent
CONTAINED = REPO / "bin" / "contained"

# The spec's table ("Testing", item 3).
MONTHS = ["messages:2022-07", "messages:2022-09", "messages:2026-10", "messages:2025-05",
          "messages:2014-06", "users_messages:2026-09"]
RERUNS = ["messages:2022-07", "messages:2026-10"]

PGDT_IMAGE = "ghcr.io/mwinters0/pgdt:0.5.0@sha256:8ff855206e5f0f657e090d310fed24d03ed1b6497a5292e240d6def5dd850a2e"

# The pipeline's tables and sort keys (its `src/dnp/layout.py`, TABLES).
SORT_KEYS = {
    "messages": ("timestamp", "id"),
    "users_messages": ("msg_timestamp", "msg_id", "user_id"),
    "packages_messages": ("msg_timestamp", "msg_id", "package_id"),
}


def _cols(*spec: str) -> list[dict]:
    out = []
    for s in spec:
        name, physical, logical = s.split(":", 2)
        out.append({"name": name, "physical": physical, "logical": logical})
    return out


_TS = "Timestamp(microseconds, isAdjustedToUTC=false)"
_FK = ("msg_id:INT32:None", f"msg_timestamp:INT64:{_TS}")
# Each file's columns (name, physical type, logical type): the pipeline's `schema/expected.json`,
# key `parquet`.
EXPECTED = {
    "messages": _cols(
        "id:INT32:None", "msg_id:BYTE_ARRAY:String", "i:INT32:None", "topic:BYTE_ARRAY:String",
        f"timestamp:INT64:{_TS}", "certificate:BYTE_ARRAY:String", "signature:BYTE_ARRAY:String",
        "category:BYTE_ARRAY:String", "agent_name:BYTE_ARRAY:String", "crypto:BYTE_ARRAY:String",
        "source_name:BYTE_ARRAY:String", "source_version:BYTE_ARRAY:String",
        "msg:BYTE_ARRAY:String", "headers:BYTE_ARRAY:String"),
    "users_messages": _cols("user_id:INT32:None", *_FK),
    "packages_messages": _cols("package_id:INT32:None", *_FK),
}


def log(msg: str) -> None:
    print(f"acceptance: {msg}", file=sys.stderr, flush=True)


def mib(n: int | float) -> str:
    return f"{n / (1 << 20):,.1f} MiB"


# ---- the pipeline's checks (its src/dnp/checks.py, without the per-file time ranges) -----------

def logical(c) -> str:
    lt = json.loads(c.logical_type.to_json())
    if lt["Type"] == "Timestamp":
        return f"Timestamp({lt['timeUnit']}, isAdjustedToUTC={str(lt['isAdjustedToUTC']).lower()})"
    return lt["Type"]


def file_columns(md) -> list[dict]:
    s = md.schema
    return [{"name": s.column(i).name, "physical": s.column(i).physical_type, "logical": logical(s.column(i))}
            for i in range(len(s))]


def descents(a: list[pa.Array], b: list[pa.Array]) -> int:
    """Rows i where key a[i] > key b[i] lexicographically (no NULLs: checked separately)."""
    n = len(b[0])
    if n == 0:
        return 0
    undecided = pa.array([True] * n)
    bad = pa.array([False] * n)
    for x, y in zip(a, b):
        gt, lt = pc.greater(x, y), pc.less(x, y)
        bad = pc.or_(bad, pc.and_(undecided, gt))
        undecided = pc.and_(undecided, pc.invert(pc.or_(gt, lt)))
    return pc.sum(bad).as_py() or 0


def pipeline_check(files: list[Path], table: str, rows: int) -> list[str]:
    """The pipeline's `checks.check` over the outputs in order: columns, rows, sort-key statistics
    and NULLs, rows never descending across the files. Each file's first key lies above the
    previous file's (spec, "Verifying"), in place of the pipeline's per-file ranges."""
    problems: list[str] = []
    want = EXPECTED.get(table)
    keys = list(SORT_KEYS[table])
    total = bad = 0
    prev: list[pa.Array] | None = None
    prev_max = None
    for f in files:
        pf = pq.ParquetFile(f)
        md = pf.metadata
        cols = file_columns(md)
        if want is not None and cols != want:
            problems.append(f"{f.name}: columns {cols}, expected {want}")
        names = [c["name"] for c in cols]
        if not all(k in names for k in keys):
            problems.append(f"{f.name}: sort keys {keys} not all in {names}")
            break
        ki = [names.index(k) for k in keys]
        fmin = fmax = None
        for g in range(md.num_row_groups):
            rg = md.row_group(g)
            if rg.num_rows == 0:
                continue
            for k, i in zip(keys, ki):
                st = rg.column(i).statistics
                if st is None or not st.has_min_max:
                    problems.append(f"{f.name} row group {g}: no statistics for {k}")
                elif st.null_count:
                    problems.append(f"{f.name} row group {g}: {st.null_count} NULL {k}")
            st = rg.column(ki[0]).statistics
            if st is not None and st.has_min_max:
                fmin = st.min if fmin is None else min(fmin, st.min)
                fmax = st.max if fmax is None else max(fmax, st.max)
        for batch in pf.iter_batches(columns=keys, batch_size=1 << 20):
            m = batch.num_rows
            if m == 0:
                continue
            cur = [batch.column(k) for k in keys]
            if prev is None:
                bad += descents([c.slice(0, m - 1) for c in cur], [c.slice(1) for c in cur])
            else:
                bad += descents([pa.concat_arrays([p, c.slice(0, m - 1)]) for p, c in zip(prev, cur)], cur)
            prev = [c.slice(m - 1) for c in cur]
        if fmin is not None:
            if prev_max is not None and not fmin > prev_max:
                problems.append(f"{f.name}: {keys[0]} starts at {fmin}, not after the previous file's {prev_max}")
            prev_max = fmax
        total += md.num_rows
    if bad:
        problems.append(f"{bad} rows descend on {keys}")
    if total != rows:
        problems.append(f"files hold {total} rows, expected {rows}")
    return problems


# ---- what readers see --------------------------------------------------------------------------

def reader_check(outputs: list[Path], inputs: list[Path]) -> tuple[list[str], dict]:
    """pyarrow over every output's footer: the inputs' Arrow schema, the inputs' `sorting_columns`
    on every row group, a column and an offset index on every chunk."""
    problems: list[str] = []
    first = pq.ParquetFile(inputs[0])
    want_schema = first.schema_arrow.remove_metadata()
    want_sort = next((first.metadata.row_group(g).sorting_columns for g in range(first.metadata.num_row_groups)
                      if first.metadata.row_group(g).num_rows), None)
    views = [f.name for f in want_schema if f.type == pa.string_view()]
    for f in outputs:
        pf = pq.ParquetFile(f)
        md = pf.metadata
        got = pf.schema_arrow.remove_metadata()
        if not got.equals(want_schema):
            problems.append(f"{f.name}: Arrow schema {got}, expected the inputs' {want_schema}")
        for g in range(md.num_row_groups):
            rg = md.row_group(g)
            if not rg.sorting_columns or rg.sorting_columns != want_sort:
                problems.append(f"{f.name} row group {g}: sorting_columns {rg.sorting_columns}, expected {want_sort}")
            for c in range(rg.num_columns):
                ch = rg.column(c)
                if not (ch.has_column_index and ch.has_offset_index):
                    problems.append(f"{f.name} row group {g} column {ch.path_in_schema}: column index "
                                    f"{ch.has_column_index}, offset index {ch.has_offset_index}")
    return problems[:20], {"string_view_columns": len(views), "sorting_columns": str(want_sort)}


def sql_list(paths: list[Path]) -> str:
    return "[" + ", ".join("'" + str(p).replace("'", "''") + "'" for p in paths) + "]"


def content_hash(inputs: list[Path], outputs: list[Path], tmp: Path, memory: str, threads: int) -> dict:
    """Rows and the sum of DuckDB's row hash over each side (the pipeline's `coalesce.content_hash`).
    `hive_partitioning = false`: the inputs' paths would otherwise add year/month columns."""
    con = duckdb.connect(config={"memory_limit": memory, "threads": threads, "temp_directory": str(tmp),
                                 "preserve_insertion_order": False})
    q = lambda fs: (f"SELECT count(*), sum(hash(*COLUMNS(*))::HUGEINT) "
                    f"FROM read_parquet({sql_list(fs)}, hive_partitioning = false)")
    out = {}
    for side, fs in (("input", inputs), ("output", outputs)):
        n, h = con.execute(q(fs)).fetchone()
        out[side] = [int(n), str(h)]
    con.close()
    return out


def explain(image: str, outdir: Path, table: str, run: Path) -> list[str]:
    """pgdt (DataFusion) over the outputs as one table declaring their order: its plan for an
    ordered scan must not sort (spec, "Declared sort order"; the pipeline's `coalesce.sorts`)."""
    keys = ", ".join(f'"{k}"' for k in SORT_KEYS[table])
    asc = ", ".join(f'"{k}" ASC' for k in SORT_KEYS[table])
    stmts = ["SET datafusion.execution.target_partitions = 1",
             "SET datafusion.explain.format = 'indent'",
             f"CREATE EXTERNAL TABLE m STORED AS PARQUET LOCATION '{outdir}/' WITH ORDER ({asc})",
             f"EXPLAIN SELECT * FROM m ORDER BY {keys}"]
    args = [str(CONTAINED), "pgdt", "sql", "--format", "csv"]
    for s in stmts:
        args += ["-c", s]
    env = dict(os.environ, PR_IMAGE=image, PR_RO_MOUNTS=str(outdir), PR_MEMREPORT=str(run / "pgdt-mem.tsv"))
    p = subprocess.run(args, env=env, capture_output=True, text=True)
    (run / "explain.out").write_text(p.stdout)
    (run / "explain.err").write_text(p.stderr)
    if p.returncode != 0:
        return [f"pgdt exited {p.returncode}: {tail(p.stderr)}"]
    # The CSV's physical_plan row runs to the end of the output (the logical plan says `Sort:`
    # whatever the physical plan does).
    physical = p.stdout.partition("\nphysical_plan,")[2]
    if "DataSourceExec" not in physical:
        return [f"pgdt printed no physical plan; see {run / 'explain.out'}"]
    if "SortExec" in physical or "output_ordering=" not in physical:
        return [f"the plan sorts (the declared order was dropped); see {run / 'explain.out'}"]
    return []


def tail(text: str, n: int = 3) -> str:
    """The last lines of a run's stderr, without bin/contained's report."""
    return "; ".join([x for x in text.strip().splitlines() if not x.startswith("contained:")][-n:])


# ---- one run -----------------------------------------------------------------------------------

@dataclass
class Result:
    label: str
    table: str
    month: str
    source: str                       # daily | coalesced
    args: list[str] = field(default_factory=list)
    exit: int | None = None
    secs: float | None = None
    cpu_secs: float | None = None
    anon_max: int | None = None
    memory_peak: int | None = None
    oom_kill: int | None = None
    inputs: int = 0
    input_bytes: int = 0
    rows: int = 0
    outputs: int = 0
    output_bytes: int = 0
    kept: int = 0
    sizes_mib: list[float] = field(default_factory=list)   # min, median, max
    warnings: list[str] = field(default_factory=list)
    checks: dict[str, str] = field(default_factory=dict)
    facts: dict = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        return self.exit == 0 and bool(self.checks) and all(v in ("ok", "skipped") for v in self.checks.values())


def month_dir(root: Path, table: str, ym: str) -> Path:
    y, m = ym.split("-")
    return root / table / f"year={int(y)}" / f"month={int(m)}"


def parquet_files(d: Path) -> list[Path]:
    """The month's files in name order, the order the pipeline reads them in; names starting
    with `.` or `_` are invisible to its readers."""
    return sorted(p for p in d.iterdir() if p.suffix == ".parquet" and not p.name.startswith((".", "_")))


def last_report(path: Path) -> list[str] | None:
    try:
        lines = path.read_text().splitlines()
    except FileNotFoundError:
        return None
    return lines[-1].split("\t") if lines else None


def run_one(a, table: str, ym: str, source: str) -> Result:
    label = f"{table}-{ym}-{source}" + (f"-{a.tag}" if a.tag else "")
    r = Result(label, table, ym, source)
    run = a.scratch / label
    if run.exists():
        shutil.rmtree(run)
    out, staging, duck_tmp = run / "out", run / "staging", run / "duckdb"
    for d in (out, staging, duck_tmp):
        d.mkdir(parents=True)

    if source == "daily":
        src = month_dir(a.daily, table, ym)
        if not src.is_dir():
            r.checks["inputs"] = f"FAILED: no directory {src}"
            return r
        inputs = parquet_files(src)
    else:
        src = month_dir(a.coalesced, table, ym)
        if not src.is_dir():
            r.checks["inputs"] = f"FAILED: no directory {src}"
            return r
        files = parquet_files(src)
        pat = re.compile(rf"datanommer-{re.escape(table)}-{ym}-data\d{{4}}\.parquet")
        if not files or not all(pat.fullmatch(f.name) for f in files):
            r.checks["inputs"] = f"FAILED: {src} does not hold a coalesced month"
            return r
        copy = run / "inputs"
        copy.mkdir()
        subprocess.run(["cp", "--reflink=auto", "--", *map(str, files), str(copy)], check=True)
        src, inputs = copy, parquet_files(copy)
    if not inputs:
        r.checks["inputs"] = f"FAILED: no parquet files in {src}"
        return r
    r.inputs = len(inputs)
    r.input_bytes = sum(f.stat().st_size for f in inputs)
    r.rows = sum(pq.ParquetFile(f).metadata.num_rows for f in inputs)

    name = f"datanommer-{table}-{ym}-data{{:04}}.parquet"
    manifest = run / "manifest.json"
    args = ["write", "--file-target", a.file_target]
    if a.compression != "none":
        args += ["--compression", a.compression]
        if source == "coalesced":
            args += ["--recompress", "mismatch"]
    args += a.extra
    r.args = list(args)
    args += ["--out-dir", str(out), "--staging-dir", str(staging), "--name", name, "--manifest", str(manifest),
             *map(str, inputs)]
    log(f"{label}: {len(inputs)} input(s), {mib(r.input_bytes)}, {r.rows:,} rows: parquet-resize {' '.join(r.args)}")
    env = dict(os.environ, PR_MOUNTS=str(run), PR_RO_MOUNTS=str(src), PR_MEMREPORT=str(run / "mem.tsv"),
               PR_NAME=f"pr-acceptance-{label}")
    with open(run / "stdout", "w") as so, open(run / "stderr", "w") as se:
        p = subprocess.Popen([str(CONTAINED), str(a.binary), *args], env=env, stdout=so,
                             stderr=subprocess.PIPE, text=True)
        assert p.stderr is not None
        for line in p.stderr:
            se.write(line)
            print(f"  {line}", end="", file=sys.stderr, flush=True)
        r.exit = p.wait()
    rep = last_report(run / "mem.tsv")
    if rep:
        r.secs, r.anon_max, r.oom_kill = float(rep[1]), int(rep[3]), int(rep[5])
        r.memory_peak = int(rep[4]) if rep[4].isdigit() else None
        r.cpu_secs = float(rep[6]) if re.fullmatch(r"[\d.]+", rep[6]) else None
    if r.exit != 0:
        r.checks["exit"] = f"FAILED: exit {r.exit}: {tail((run / 'stderr').read_text(), 2)}"
        return r
    r.checks["exit"] = "ok"

    # The manifest against the files.
    problems = []
    try:
        man = json.loads(manifest.read_text())
    except (OSError, ValueError) as e:
        r.checks["manifest"] = f"FAILED: {e}"
        return r
    outputs = [out / o["name"] for o in man["outputs"]]
    if [Path(i["path"]).name for i in man["inputs"]] != [f.name for f in inputs]:
        problems.append("the manifest's inputs are not the inputs in order")
    if sum(i["rows"] for i in man["inputs"]) != r.rows:
        problems.append(f"the manifest's inputs hold {sum(i['rows'] for i in man['inputs'])} rows, the footers {r.rows}")
    if sorted(p.name for p in out.iterdir()) != sorted(p.name for p in outputs):
        problems.append(f"the out directory holds {sorted(p.name for p in out.iterdir())}, "
                        f"the manifest names {[p.name for p in outputs]}")
    if any(staging.iterdir()):
        problems.append(f"the staging directory is not empty: {sorted(p.name for p in staging.iterdir())[:5]}")
    for o, f in zip(man["outputs"], outputs):
        if not f.is_file():
            continue
        md = pq.ParquetFile(f).metadata
        if o["estimated"] or o["bytes"] != f.stat().st_size or o["rows"] != md.num_rows \
                or o["row_groups"] != md.num_row_groups:
            problems.append(f"{f.name}: manifest {o['bytes']} bytes, {o['rows']} rows, {o['row_groups']} row "
                            f"groups, estimated {o['estimated']}; file {f.stat().st_size}, {md.num_rows}, "
                            f"{md.num_row_groups}")
    if sum(o["rows"] for o in man["outputs"]) != r.rows:
        problems.append(f"the outputs hold {sum(o['rows'] for o in man['outputs'])} rows, the inputs {r.rows}")
    want_codec = None if a.compression == "none" else a.compression
    if man["settings"]["compression"] != want_codec:
        problems.append(f"settings.compression {man['settings']['compression']}, expected {want_codec}")
    r.checks["manifest"] = "ok" if not problems else "FAILED: " + "; ".join(problems[:5])
    r.warnings = [f"{w['kind']}: {w['detail']}" for w in man.get("warnings", [])]
    r.outputs = len(outputs)
    r.kept = sum(o["how"] != "rewritten" for o in man["outputs"])
    r.facts["how"] = sorted({o["how"] for o in man["outputs"]})
    existing = [f for f in outputs if f.is_file()]
    if not existing:
        return r
    sizes = [f.stat().st_size for f in existing]
    r.output_bytes = sum(sizes)
    r.sizes_mib = [round(x / (1 << 20), 1) for x in (min(sizes), statistics.median(sizes), max(sizes))]

    t = time.monotonic()
    problems = pipeline_check(existing, table, r.rows)
    r.checks["pipeline"] = "ok" if not problems else "FAILED: " + "; ".join(problems[:5])
    problems, facts = reader_check(existing, inputs)
    r.facts.update(facts)
    r.checks["pyarrow"] = "ok" if not problems else "FAILED: " + "; ".join(problems[:5])
    r.facts["check_secs"] = round(time.monotonic() - t, 1)

    t = time.monotonic()
    h = content_hash(inputs, existing, duck_tmp, a.hash_memory, a.hash_threads)
    r.facts["hash"] = h
    r.facts["hash_secs"] = round(time.monotonic() - t, 1)
    r.checks["hash"] = "ok" if h["input"] == h["output"] else f"FAILED: input {h['input']}, output {h['output']}"

    if a.pgdt_image:
        problems = explain(a.pgdt_image, out, table, run)
        r.checks["pgdt"] = "ok" if not problems else "FAILED: " + "; ".join(problems)
    else:
        r.checks["pgdt"] = "skipped"
    shutil.rmtree(duck_tmp, ignore_errors=True)
    return r


# ---- main --------------------------------------------------------------------------------------

def unit(s: str) -> tuple[str, str]:
    m = re.fullmatch(r"([a-z_]+):(\d{4}-\d{2})", s)
    if not m or m.group(1) not in SORT_KEYS:
        raise argparse.ArgumentTypeError(f"not TABLE:YYYY-MM with a table of {sorted(SORT_KEYS)}: {s!r}")
    return m.group(1), m.group(2)


def default_binary() -> Path | None:
    found = sorted(REPO.glob("dist/parquet-resize-v*-x86_64-unknown-linux-gnu/parquet-resize"))
    return found[-1] if found else None


def inside(p: Path, root: Path | None) -> bool:
    return root is not None and (p == root or root in p.parents)


def main() -> int:
    env = os.environ.get
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0],
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--daily", type=Path, default=env("PR_DAILY"),
                    help="a reflink copy of the pipeline's daily export, <root>/<table>/year=Y/month=M/ (env PR_DAILY)")
    ap.add_argument("--coalesced", type=Path, default=env("PR_COALESCED"),
                    help="a v1 tree holding the coalesced months to rerun; only read (env PR_COALESCED)")
    ap.add_argument("--scratch", type=Path, default=env("PR_SCRATCH"), required=env("PR_SCRATCH") is None,
                    help="where each run's directory goes, replaced if present (env PR_SCRATCH)")
    ap.add_argument("--binary", type=Path, default=default_binary(),
                    help="the parquet-resize binary (default: the one `mise run release-build` left in dist/)")
    ap.add_argument("--month", type=unit, action="append", default=[], help="TABLE:YYYY-MM from daily files")
    ap.add_argument("--rerun", type=unit, action="append", default=[],
                    help="TABLE:YYYY-MM from coalesced files, with --recompress mismatch")
    ap.add_argument("--file-target", default="150MiB")
    ap.add_argument("--compression", default="zstd(15)", help="'none' passes no --compression (copy only)")
    ap.add_argument("--extra", action="append", default=[], help="another argument for parquet-resize write")
    ap.add_argument("--tag", default="", help="appended to each run's label, which names its directory and "
                    "container, so runs of one month with other --extra can share --scratch or run at once")
    ap.add_argument("--pgdt-image", default=env("PR_PGDT_IMAGE", PGDT_IMAGE),
                    help="pgdt's release image for the EXPLAIN check; '' skips it (env PR_PGDT_IMAGE)")
    ap.add_argument("--hash-memory", default="4GB", help="DuckDB's memory_limit for the content hash")
    ap.add_argument("--hash-threads", type=int, default=2)
    ap.add_argument("--summary", type=Path, help="the JSON summary (default: <scratch>/summary.json)")
    a = ap.parse_args()

    if a.binary is None or not a.binary.is_file():
        ap.error(f"no binary at {a.binary}: run `mise run release-build`, or pass --binary")
    a.binary = a.binary.resolve()
    if not a.month and not a.rerun:
        a.month, a.rerun = [unit(s) for s in MONTHS], [unit(s) for s in RERUNS]
    if a.month and a.daily is None:
        ap.error("--month needs --daily")
    if a.rerun and a.coalesced is None:
        ap.error("--rerun needs --coalesced")
    a.scratch = a.scratch.resolve()
    a.daily = a.daily.resolve() if a.daily else None
    a.coalesced = a.coalesced.resolve() if a.coalesced else None
    for root in (a.daily, a.coalesced):
        if root is not None and (inside(a.scratch, root) or inside(root, a.scratch)):
            ap.error(f"--scratch {a.scratch} and {root} must not contain one another")
    a.scratch.mkdir(parents=True, exist_ok=True)
    summary = a.summary or a.scratch / "summary.json"

    plan = [(t, ym, "daily") for t, ym in a.month] + [(t, ym, "coalesced") for t, ym in a.rerun]
    results = []
    for table, ym, source in plan:
        r = run_one(a, table, ym, source)
        results.append(r)
        log(f"{r.label}: {'ok' if r.ok else 'FAILED'}: " + ", ".join(f"{k} {v}" for k, v in r.checks.items()))
        summary.write_text(json.dumps({"binary": str(a.binary), "runs": [asdict(x) | {"ok": x.ok} for x in results]},
                                      indent=2) + "\n")

    print("| Run | Exit | Wall | CPU | Anon max | memory.peak | In | Out (files, kept) | min / median / max | Result |")
    print("|---|---|---|---|---|---|---|---|---|---|")
    gib = lambda n: f"{n / (1 << 30):.2f} GiB" if n is not None else "?"
    for r in results:
        size = " / ".join(f"{x:,.1f}" for x in r.sizes_mib) + " MiB" if r.sizes_mib else ""
        bad = [f"{k}: {v}" for k, v in r.checks.items() if v not in ("ok", "skipped")]
        print(f"| {r.label} | {r.exit} | {r.secs if r.secs is not None else '?'} s | "
              f"{r.cpu_secs if r.cpu_secs is not None else '?'} s | {gib(r.anon_max)} | "
              f"{gib(r.memory_peak)} | {mib(r.input_bytes)} ({r.inputs}) | {mib(r.output_bytes)} "
              f"({r.outputs}, {r.kept}) | {size} | {'ok' if r.ok else '; '.join(bad)} |")
    log(f"summary in {summary}")
    return 0 if all(r.ok for r in results) else 1


if __name__ == "__main__":
    sys.exit(main())
