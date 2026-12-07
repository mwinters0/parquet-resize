//! The command line (`docs/spec.md`, "Interface" and "Options"). [`Cli`] is what clap parses;
//! [`Cli::into_options`] checks the options against each other and returns the plain
//! [`Options`] the rest of the crate takes.

use std::num::NonZeroUsize;
use std::path::PathBuf;

use clap::{Args, Parser, Subcommand, ValueEnum};

use crate::error::{Error, Result};
use crate::options::{
    BloomSizing, Codec, CompressionRequest, DEFAULT_FILE_TARGET, Mode, NameFormat, Options,
    Recompress, SizeRange, SortColumnRequest, SortRequest, WriteOptions, format_size, parse_size,
};

/// Rewrite an ordered run of Parquet files into files within a size range, copying row groups
/// byte for byte where it can. Rows are never reordered.
#[derive(Debug, Parser)]
#[command(name = "parquet-resize", version, about)]
pub struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Read the inputs' footers and print the manifest `write` would produce, without writing
    /// anything.
    Plan {
        #[command(flatten)]
        common: CommonArgs,
        /// Output-name format, to name the outputs in the manifest: one integer field for the
        /// 1-based output index, `{}` or `{:0N}`, e.g. `part{:04}.parquet`.
        #[arg(long, value_name = "FORMAT", value_parser = parse_name)]
        name: Option<NameFormat>,
    },
    /// Write every output, verify it, then rename all of them into place.
    Write {
        #[command(flatten)]
        common: CommonArgs,
        /// Directory the outputs are written to.
        #[arg(long, value_name = "DIR")]
        out_dir: PathBuf,
        /// Output-name format: one integer field for the 1-based output index, `{}` or
        /// `{:0N}`, e.g. `part{:04}.parquet`. Outputs in index order are in data order.
        #[arg(long, value_name = "FORMAT", value_parser = parse_name)]
        name: NameFormat,
        /// Directory re-encoded row groups are staged in [default: --out-dir].
        #[arg(long, value_name = "DIR")]
        staging_dir: Option<PathBuf>,
    },
}

#[derive(Debug, Args)]
struct CommonArgs {
    /// The output size the planner aims at, in compressed bytes (units: B, KiB, MiB, GiB, TiB,
    /// KB, MB, GB, TB) [default: 256MiB].
    #[arg(long, value_name = "B", value_parser = parse_size)]
    file_target: Option<u64>,
    /// Smallest output size in range: an input in range with the requested codec is kept
    /// [default: target / 2].
    #[arg(long, value_name = "B", value_parser = parse_size)]
    file_min: Option<u64>,
    /// Largest output size in range [default: target × 2].
    #[arg(long, value_name = "B", value_parser = parse_size)]
    file_max: Option<u64>,
    /// Output codec with its level, e.g. `zstd(15)`, `gzip(6)`, `brotli(5)`, `snappy`,
    /// `lz4_raw`, `uncompressed` [default: the inputs' codec, unchanged].
    #[arg(long, value_name = "CODEC", value_parser = parse_codec)]
    compression: Option<Codec>,
    /// With --compression: re-encode every chunk, or only chunks whose codec differs (a file
    /// records its codec but not the level) [default: always].
    #[arg(long, value_name = "WHEN", requires = "compression")]
    recompress: Option<RecompressArg>,
    /// Turn on row-group resizing, aiming at this many uncompressed bytes per row group.
    #[arg(long, value_name = "B", value_parser = parse_size)]
    row_group_target: Option<u64>,
    /// With resizing on: smallest row group copied as is [default: target / 4].
    #[arg(long, value_name = "B", value_parser = parse_size, requires = "row_group_target")]
    row_group_min: Option<u64>,
    /// With resizing on: largest row group copied as is [default: target × 2].
    #[arg(long, value_name = "B", value_parser = parse_size, requires = "row_group_target")]
    row_group_max: Option<u64>,
    /// The sort order to keep, overriding the inputs' `sorting_columns`: leaf columns by dotted
    /// path, each optionally suffixed `:desc`, comma-separated or repeated.
    #[arg(
        long,
        value_name = "C",
        value_delimiter = ',',
        conflicts_with = "no_sort_order"
    )]
    sort_column: Vec<SortColumnRequest>,
    /// Keep no sort order, even if the inputs declare one; any row-group boundary may be cut.
    #[arg(long)]
    no_sort_order: bool,
    /// False-positive probability for recomputed bloom filters [default: sized from the
    /// source filters].
    #[arg(long, value_name = "P", value_parser = parse_fpp)]
    bloom_fpp: Option<f64>,
    /// Distinct values to size recomputed bloom filters for [default: sized from the source
    /// filters].
    #[arg(long, value_name = "N", value_parser = parse_ndv)]
    bloom_ndv: Option<u64>,
    /// Memory limit, overriding the one discovered from the cgroup or /proc/meminfo.
    #[arg(long, value_name = "B", value_parser = parse_size)]
    memory_limit: Option<u64>,
    /// Threads, overriding the CPU quota discovered from the cgroup.
    #[arg(long, value_name = "N", value_parser = parse_threads)]
    threads: Option<NonZeroUsize>,
    /// Write the manifest here instead of to stdout.
    #[arg(long, value_name = "PATH")]
    manifest: Option<PathBuf>,
    /// The input files, in data order. They are never reordered.
    #[arg(required = true, value_name = "INPUT")]
    inputs: Vec<PathBuf>,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum RecompressArg {
    Always,
    Mismatch,
}

fn parse_name(s: &str) -> Result<NameFormat, String> {
    s.parse()
}

fn parse_codec(s: &str) -> Result<Codec, String> {
    s.parse()
}

fn parse_fpp(s: &str) -> Result<f64, String> {
    match s.parse::<f64>() {
        Ok(p) if p > 0.0 && p < 1.0 => Ok(p),
        _ => Err(format!(
            "`{s}`: expected a probability between 0 and 1, exclusive"
        )),
    }
}

fn parse_ndv(s: &str) -> Result<u64, String> {
    match s.parse::<u64>() {
        Ok(n) if n > 0 => Ok(n),
        _ => Err(format!("`{s}`: expected a positive whole number")),
    }
}

fn parse_threads(s: &str) -> Result<NonZeroUsize, String> {
    s.parse()
        .map_err(|_| format!("`{s}`: expected a positive whole number"))
}

impl Cli {
    /// Checks the options against each other, and returns them as plain [`Options`]. Every
    /// failure is a usage error.
    pub fn into_options(self) -> Result<Options> {
        let (common, mode) = match self.command {
            Command::Plan { common, name } => (common, Mode::Plan { name }),
            Command::Write {
                common,
                out_dir,
                name,
                staging_dir,
            } => {
                let staging_dir = staging_dir.unwrap_or_else(|| out_dir.clone());
                let write = WriteOptions {
                    out_dir,
                    name,
                    staging_dir,
                };
                (common, Mode::Write(write))
            }
        };

        let file_target = common.file_target.unwrap_or(DEFAULT_FILE_TARGET);
        let file_size = range(
            "--file",
            file_target,
            common.file_min.unwrap_or(file_target / 2),
            common.file_max.unwrap_or(file_target.saturating_mul(2)),
        )?;

        let row_group_size = common
            .row_group_target
            .map(|target| {
                range(
                    "--row-group",
                    target,
                    common.row_group_min.unwrap_or(target / 4),
                    common.row_group_max.unwrap_or(target.saturating_mul(2)),
                )
            })
            .transpose()?;

        let compression = common.compression.map(|codec| CompressionRequest {
            codec,
            recompress: match common.recompress {
                None | Some(RecompressArg::Always) => Recompress::Always,
                Some(RecompressArg::Mismatch) => Recompress::Mismatch,
            },
        });

        let sort = if common.no_sort_order {
            SortRequest::Unordered
        } else if common.sort_column.is_empty() {
            SortRequest::Declared
        } else {
            let columns = common.sort_column;
            for (i, c) in columns.iter().enumerate() {
                if columns[..i].iter().any(|d| d.path == c.path) {
                    return Err(Error::Usage(format!(
                        "--sort-column names `{}` twice",
                        c.path
                    )));
                }
            }
            SortRequest::Columns(columns)
        };

        if common.memory_limit == Some(0) {
            return Err(Error::Usage("--memory-limit must be more than 0".into()));
        }

        Ok(Options {
            mode,
            inputs: common.inputs,
            file_size,
            compression,
            row_group_size,
            sort,
            bloom: BloomSizing {
                fpp: common.bloom_fpp,
                ndv: common.bloom_ndv,
            },
            memory_limit: common.memory_limit,
            threads: common.threads,
            manifest: common.manifest,
        })
    }
}

/// Checks `0 < min <= target <= max` for the options `{prefix}-min`, `-target` and `-max`.
fn range(prefix: &str, target: u64, min: u64, max: u64) -> Result<SizeRange> {
    let show = |n| format!("{} ({n} bytes)", format_size(n));
    if target == 0 {
        return Err(Error::Usage(format!("{prefix}-target must be more than 0")));
    }
    if min == 0 {
        return Err(Error::Usage(format!(
            "{prefix}-min must be more than 0 (it is {})",
            show(min)
        )));
    }
    if min > target {
        return Err(Error::Usage(format!(
            "{prefix}-min {} is larger than {prefix}-target {}",
            show(min),
            show(target)
        )));
    }
    if target > max {
        return Err(Error::Usage(format!(
            "{prefix}-target {} is larger than {prefix}-max {}",
            show(target),
            show(max)
        )));
    }
    Ok(SizeRange { min, target, max })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::options::MIB;

    fn parse(args: &[&str]) -> Result<Options> {
        let cli =
            Cli::try_parse_from(std::iter::once("parquet-resize").chain(args.iter().copied()))
                .map_err(|e| Error::Usage(e.to_string()))?;
        cli.into_options()
    }

    fn usage_error(args: &[&str]) -> String {
        match parse(args) {
            Err(Error::Usage(msg)) => msg,
            other => panic!("{args:?}: expected a usage error, got {other:?}"),
        }
    }

    #[test]
    fn plan_takes_defaults() {
        let o = parse(&["plan", "a.parquet", "b.parquet"]).unwrap();
        assert_eq!(o.mode, Mode::Plan { name: None });
        assert_eq!(
            o.inputs,
            vec![PathBuf::from("a.parquet"), PathBuf::from("b.parquet")]
        );
        assert_eq!(
            o.file_size,
            SizeRange {
                min: 128 * MIB,
                target: 256 * MIB,
                max: 512 * MIB
            }
        );
        assert_eq!(o.compression, None);
        assert_eq!(o.row_group_size, None);
        assert_eq!(o.sort, SortRequest::Declared);
        assert_eq!(o.bloom, BloomSizing::default());
        assert_eq!(o.memory_limit, None);
        assert_eq!(o.threads, None);
        assert!(o.name().is_none());
    }

    #[test]
    fn inputs_keep_their_order() {
        let o = parse(&["plan", "z", "a", "m"]).unwrap();
        assert_eq!(o.inputs, ["z", "a", "m"].map(PathBuf::from));
    }

    #[test]
    fn write_takes_every_option() {
        let o = parse(&[
            "write",
            "--out-dir",
            "/out",
            "--name",
            "x{:04}.parquet",
            "--staging-dir",
            "/stage",
            "--manifest",
            "/m.json",
            "--file-target",
            "150MiB",
            "--file-min",
            "100MiB",
            "--file-max",
            "225MiB",
            "--compression",
            "zstd(15)",
            "--recompress",
            "mismatch",
            "--row-group-target",
            "128MiB",
            "--row-group-min",
            "16MiB",
            "--row-group-max",
            "256MiB",
            "--sort-column",
            "ts,id:desc",
            "--sort-column",
            "x.y",
            "--bloom-fpp",
            "0.01",
            "--bloom-ndv",
            "1000",
            "--memory-limit",
            "8GiB",
            "--threads",
            "8",
            "in1",
            "in2",
        ])
        .unwrap();
        let Mode::Write(w) = &o.mode else {
            panic!("not write")
        };
        assert_eq!(w.out_dir, PathBuf::from("/out"));
        assert_eq!(w.staging_dir, PathBuf::from("/stage"));
        assert_eq!(o.manifest, Some(PathBuf::from("/m.json")));
        assert_eq!(w.name.render(2), "x0002.parquet");
        assert_eq!(
            o.file_size,
            SizeRange {
                min: 100 * MIB,
                target: 150 * MIB,
                max: 225 * MIB
            }
        );
        let c = o.compression.unwrap();
        assert_eq!(c.codec.to_string(), "zstd(15)");
        assert_eq!(c.recompress, Recompress::Mismatch);
        assert_eq!(
            o.row_group_size,
            Some(SizeRange {
                min: 16 * MIB,
                target: 128 * MIB,
                max: 256 * MIB
            })
        );
        let SortRequest::Columns(cols) = &o.sort else {
            panic!("no sort columns")
        };
        let cols: Vec<_> = cols
            .iter()
            .map(|c| (c.path.as_str(), c.descending))
            .collect();
        assert_eq!(cols, [("ts", false), ("id", true), ("x.y", false)]);
        assert_eq!(
            o.bloom,
            BloomSizing {
                fpp: Some(0.01),
                ndv: Some(1000)
            }
        );
        assert_eq!(o.memory_limit, Some(8 << 30));
        assert_eq!(o.threads, NonZeroUsize::new(8));
        assert_eq!(o.inputs, ["in1", "in2"].map(PathBuf::from));
    }

    #[test]
    fn staging_defaults_to_out_dir_and_recompress_to_always() {
        let o = parse(&[
            "write",
            "--out-dir",
            "/out",
            "--name",
            "{}",
            "--compression",
            "snappy",
            "a",
        ])
        .unwrap();
        let Mode::Write(w) = &o.mode else {
            panic!("not write")
        };
        assert_eq!(w.staging_dir, PathBuf::from("/out"));
        assert_eq!(o.compression.unwrap().recompress, Recompress::Always);
    }

    #[test]
    fn file_range_derives_from_the_target() {
        let o = parse(&["plan", "--file-target", "150MiB", "a"]).unwrap();
        assert_eq!(
            o.file_size,
            SizeRange {
                min: 75 * MIB,
                target: 150 * MIB,
                max: 300 * MIB
            }
        );
        let o = parse(&["plan", "--row-group-target", "128MiB", "a"]).unwrap();
        assert_eq!(
            o.row_group_size,
            Some(SizeRange {
                min: 32 * MIB,
                target: 128 * MIB,
                max: 256 * MIB
            })
        );
    }

    #[test]
    fn plan_accepts_a_name_and_a_manifest_path() {
        let o = parse(&["plan", "--name", "p{:02}", "--manifest", "m.json", "a"]).unwrap();
        assert_eq!(o.name().unwrap().render(1), "p01");
        assert_eq!(o.manifest, Some(PathBuf::from("m.json")));
        assert_eq!(parse(&["plan", "a"]).unwrap().manifest, None);
    }

    #[test]
    fn inconsistent_ranges_are_usage_errors() {
        let msg = usage_error(&[
            "plan",
            "--file-target",
            "100MiB",
            "--file-min",
            "200MiB",
            "a",
        ]);
        assert!(msg.contains("--file-min 200MiB"), "{msg}");
        usage_error(&[
            "plan",
            "--file-target",
            "300MiB",
            "--file-max",
            "200MiB",
            "a",
        ]);
        usage_error(&["plan", "--file-target", "0", "a"]);
        usage_error(&["plan", "--file-target", "1", "a"]); // min = target / 2 = 0
        usage_error(&["plan", "--file-min", "0", "a"]);
        usage_error(&[
            "plan",
            "--row-group-target",
            "10MiB",
            "--row-group-min",
            "20MiB",
            "a",
        ]);
        usage_error(&[
            "plan",
            "--row-group-target",
            "10MiB",
            "--row-group-max",
            "5MiB",
            "a",
        ]);
    }

    #[test]
    fn options_that_need_another_are_usage_errors() {
        let msg = usage_error(&["plan", "--recompress", "mismatch", "a"]);
        assert!(msg.contains("--compression"), "{msg}");
        let msg = usage_error(&["plan", "--row-group-min", "1MiB", "a"]);
        assert!(msg.contains("--row-group-target"), "{msg}");
        usage_error(&["plan", "--row-group-max", "1MiB", "a"]);
        usage_error(&["plan", "--sort-column", "ts", "--no-sort-order", "a"]);
    }

    #[test]
    fn bad_values_are_usage_errors() {
        for args in [
            &["plan"][..],
            &["plan", "--file-target", "lots", "a"],
            &["plan", "--compression", "zstd", "a"],
            &[
                "plan",
                "--recompress",
                "sometimes",
                "--compression",
                "snappy",
                "a",
            ],
            &["plan", "--bloom-fpp", "1.5", "a"],
            &["plan", "--bloom-fpp", "0", "a"],
            &["plan", "--bloom-ndv", "0", "a"],
            &["plan", "--threads", "0", "a"],
            &["plan", "--memory-limit", "0", "a"],
            &["plan", "--name", "noindex.parquet", "a"],
            &["plan", "--sort-column", "ts,ts", "a"],
            &["write", "--name", "{}", "a"],
            &["write", "--out-dir", "/o", "a"],
            &["frobnicate", "a"],
        ] {
            usage_error(args);
        }
    }
}
