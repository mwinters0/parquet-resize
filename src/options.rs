//! The validated settings of a run, independent of how the command line was parsed
//! (`docs/spec.md`, "Interface" and "Options"), and the parsers for the option values: sizes,
//! codecs and output-name formats.

use std::fmt;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::str::FromStr;

use parquet::basic::{BrotliLevel, Compression, CompressionCodec, GzipLevel, ZstdLevel};

/// One KiB, in bytes.
pub const KIB: u64 = 1 << 10;
/// One MiB, in bytes.
pub const MIB: u64 = 1 << 20;
/// One GiB, in bytes.
pub const GIB: u64 = 1 << 30;
/// One TiB, in bytes.
pub const TIB: u64 = 1 << 40;

/// The default `--file-target`.
pub const DEFAULT_FILE_TARGET: u64 = 256 * MIB;

/// Everything a run needs to know from the command line, validated.
#[derive(Debug, Clone, PartialEq)]
pub struct Options {
    /// `plan` or `write`, with the options only that command takes.
    pub mode: Mode,
    /// The inputs, in the order given. Never reordered.
    pub inputs: Vec<PathBuf>,
    /// The output size range, in compressed bytes.
    pub file_size: SizeRange,
    /// The requested output codec, if any (`--compression`, `--recompress`).
    pub compression: Option<CompressionRequest>,
    /// Row-group resizing, on only when `--row-group-target` is given. Uncompressed bytes.
    pub row_group_size: Option<SizeRange>,
    /// Which sort order is in force.
    pub sort: SortRequest,
    /// Overrides for the sizing of recomputed bloom filters.
    pub bloom: BloomSizing,
    /// `--memory-limit`, overriding the discovered limit.
    pub memory_limit: Option<u64>,
    /// `--threads`, overriding the discovered CPU quota.
    pub threads: Option<NonZeroUsize>,
}

impl Options {
    /// The output-name format, if one was given (always, for `write`).
    pub fn name(&self) -> Option<&NameFormat> {
        match &self.mode {
            Mode::Plan { name } => name.as_ref(),
            Mode::Write(w) => Some(&w.name),
        }
    }
}

/// The command.
#[derive(Debug, Clone, PartialEq)]
pub enum Mode {
    /// Read footers and print the manifest `write` would produce. With a name format, the
    /// manifest names the outputs.
    Plan { name: Option<NameFormat> },
    /// Write, verify and rename the outputs into place.
    Write(WriteOptions),
}

/// The options only `write` takes.
#[derive(Debug, Clone, PartialEq)]
pub struct WriteOptions {
    /// Where the outputs go.
    pub out_dir: PathBuf,
    /// How outputs are named.
    pub name: NameFormat,
    /// Where re-encoded row groups are staged (`--out-dir` unless given).
    pub staging_dir: PathBuf,
    /// Where the manifest goes (stdout if `None`).
    pub manifest: Option<PathBuf>,
}

/// A size range: `min <= target <= max`, all non-zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SizeRange {
    pub min: u64,
    pub target: u64,
    pub max: u64,
}

impl SizeRange {
    /// Whether `bytes` is within `[min, max]`.
    pub fn contains(&self, bytes: u64) -> bool {
        (self.min..=self.max).contains(&bytes)
    }
}

/// `--compression` with its `--recompress` mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompressionRequest {
    pub codec: Codec,
    pub recompress: Recompress,
}

impl CompressionRequest {
    /// Whether a chunk written with `chunk` already has the requested codec. A file does not
    /// record a codec's level, so with `always` no chunk does, and with `mismatch` every chunk
    /// with the same codec is taken to be at the requested level (`docs/spec.md`, "Options").
    pub fn satisfied_by(&self, chunk: CompressionCodec) -> bool {
        match self.recompress {
            Recompress::Always => false,
            Recompress::Mismatch => self.codec.codec() == chunk,
        }
    }
}

/// `--recompress`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Recompress {
    /// Re-encode every chunk.
    Always,
    /// Re-encode only chunks whose codec differs from the requested one.
    Mismatch,
}

impl fmt::Display for Recompress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Recompress::Always => "always",
            Recompress::Mismatch => "mismatch",
        })
    }
}

/// Which sort order a run keeps (`docs/spec.md`, "Declared sort order").
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SortRequest {
    /// The order the inputs' row groups declare in `sorting_columns`, if they all agree.
    Declared,
    /// `--sort-column`: these columns, overriding what the inputs declare.
    Columns(Vec<SortColumnRequest>),
    /// `--no-sort-order`: no order is in force, whatever the inputs declare.
    Unordered,
}

/// One `--sort-column` value: a leaf column's dotted path, and its direction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SortColumnRequest {
    pub path: String,
    pub descending: bool,
}

impl FromStr for SortColumnRequest {
    type Err = String;

    /// `path`, `path:asc` or `path:desc`.
    fn from_str(s: &str) -> Result<Self, String> {
        let (path, descending) = match s.rsplit_once(':') {
            Some((path, dir)) if dir.eq_ignore_ascii_case("desc") => (path, true),
            Some((path, dir)) if dir.eq_ignore_ascii_case("asc") => (path, false),
            _ => (s, false),
        };
        if path.is_empty() {
            return Err(format!("`{s}` names no column"));
        }
        Ok(SortColumnRequest {
            path: path.to_owned(),
            descending,
        })
    }
}

/// `--bloom-fpp` and `--bloom-ndv`.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct BloomSizing {
    pub fpp: Option<f64>,
    pub ndv: Option<u64>,
}

/// Parses a size: a whole number of bytes, optionally followed by a unit, e.g. `150MiB`.
/// Binary units are `KiB`, `MiB`, `GiB` and `TiB`; decimal units are `KB`, `MB`, `GB` and `TB`;
/// `B` is bytes. Units are matched without regard to case.
pub fn parse_size(s: &str) -> Result<u64, String> {
    let digits = s.bytes().take_while(u8::is_ascii_digit).count();
    let (number, unit) = s.split_at(digits);
    if number.is_empty() {
        return Err(format!(
            "`{s}` is not a size: expected a whole number of bytes with an optional unit, \
             e.g. `150MiB`"
        ));
    }
    let multiplier = match unit.to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "kib" => KIB,
        "mib" => MIB,
        "gib" => GIB,
        "tib" => TIB,
        "kb" => 1_000,
        "mb" => 1_000_000,
        "gb" => 1_000_000_000,
        "tb" => 1_000_000_000_000,
        _ => {
            return Err(format!(
                "`{s}` has an unknown unit `{unit}`: use B, KiB, MiB, GiB, TiB, KB, MB, GB or TB"
            ));
        }
    };
    number
        .parse::<u64>()
        .ok()
        .and_then(|n| n.checked_mul(multiplier))
        .ok_or_else(|| format!("`{s}` is too large"))
}

/// Renders a size with the largest binary unit that divides it, e.g. `150MiB`.
pub fn format_size(bytes: u64) -> String {
    for (unit, size) in [("TiB", TIB), ("GiB", GIB), ("MiB", MIB), ("KiB", KIB)] {
        if bytes >= size && bytes.is_multiple_of(size) {
            return format!("{}{unit}", bytes / size);
        }
    }
    format!("{bytes}B")
}

/// An output codec with its level, e.g. `zstd(15)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Codec(Compression);

impl Codec {
    /// The codec and level, as the writer takes it.
    pub fn compression(&self) -> Compression {
        self.0
    }

    /// The codec without its level, as a column chunk records it.
    pub fn codec(&self) -> CompressionCodec {
        match self.0 {
            Compression::UNCOMPRESSED => CompressionCodec::UNCOMPRESSED,
            Compression::SNAPPY => CompressionCodec::SNAPPY,
            Compression::GZIP(_) => CompressionCodec::GZIP,
            Compression::LZO => CompressionCodec::LZO,
            Compression::BROTLI(_) => CompressionCodec::BROTLI,
            Compression::LZ4 => CompressionCodec::LZ4,
            Compression::ZSTD(_) => CompressionCodec::ZSTD,
            Compression::LZ4_RAW => CompressionCodec::LZ4_RAW,
        }
    }
}

impl FromStr for Codec {
    type Err = String;

    /// `uncompressed`, `snappy`, `lz4_raw`, `zstd(L)`, `gzip(L)` or `brotli(L)`, without regard
    /// to case. The level is required where the codec has one, because a file does not record
    /// it. `lzo` and the deprecated Hadoop-framed `lz4` are refused: use `lz4_raw`.
    fn from_str(s: &str) -> Result<Self, String> {
        let (name, level) = match s.split_once('(') {
            None => (s, None),
            Some((name, rest)) => {
                let Some(level) = rest.strip_suffix(')') else {
                    return Err(format!("`{s}`: expected `codec(level)`, e.g. `zstd(15)`"));
                };
                let level = level
                    .trim()
                    .parse::<i32>()
                    .map_err(|_| format!("`{s}`: the level must be an integer"))?;
                (name, Some(level))
            }
        };
        let name = name.trim().to_ascii_lowercase();
        let no_level = |c: Compression| match level {
            None => Ok(c),
            Some(_) => Err(format!("`{s}`: {name} takes no level")),
        };
        let needs_level = || {
            level.ok_or_else(|| {
                format!(
                    "`{s}`: {name} needs a level, e.g. `{name}({})`, because a Parquet file does \
                     not record it",
                    match name.as_str() {
                        "zstd" => 3,
                        "gzip" => 6,
                        _ => 5,
                    }
                )
            })
        };
        let bad_level = |e: parquet::errors::ParquetError| format!("`{s}`: {e}");
        let unsigned = |l: i32| u32::try_from(l).map_err(|_| format!("`{s}`: negative level"));
        let compression = match name.as_str() {
            "uncompressed" => no_level(Compression::UNCOMPRESSED)?,
            "snappy" => no_level(Compression::SNAPPY)?,
            "lz4_raw" => no_level(Compression::LZ4_RAW)?,
            "zstd" => Compression::ZSTD(ZstdLevel::try_new(needs_level()?).map_err(bad_level)?),
            "gzip" => {
                Compression::GZIP(GzipLevel::try_new(unsigned(needs_level()?)?).map_err(bad_level)?)
            }
            "brotli" => Compression::BROTLI(
                BrotliLevel::try_new(unsigned(needs_level()?)?).map_err(bad_level)?,
            ),
            "lz4" => {
                return Err(format!(
                    "`{s}`: Parquet's `LZ4` codec is deprecated; use `lz4_raw`"
                ));
            }
            "lzo" => return Err(format!("`{s}`: the LZO codec can't be written")),
            _ => {
                return Err(format!(
                    "`{s}` is not a codec: use uncompressed, snappy, lz4_raw, zstd(L), gzip(L) \
                     or brotli(L)"
                ));
            }
        };
        Ok(Codec(compression))
    }
}

impl fmt::Display for Codec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Compression::UNCOMPRESSED => f.write_str("uncompressed"),
            Compression::SNAPPY => f.write_str("snappy"),
            Compression::GZIP(l) => write!(f, "gzip({})", l.compression_level()),
            Compression::LZO => f.write_str("lzo"),
            Compression::BROTLI(l) => write!(f, "brotli({})", l.compression_level()),
            Compression::LZ4 => f.write_str("lz4"),
            Compression::ZSTD(l) => write!(f, "zstd({})", l.compression_level()),
            Compression::LZ4_RAW => f.write_str("lz4_raw"),
        }
    }
}

/// An output-name format: literal text around exactly one integer field, `{}` or `{:0N}`
/// (zero-padded to width N). `{{` and `}}` are literal braces.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NameFormat {
    source: String,
    prefix: String,
    width: usize,
    suffix: String,
}

impl NameFormat {
    /// The name of output `index`, which is 1-based.
    pub fn render(&self, index: usize) -> String {
        format!(
            "{}{:0width$}{}",
            self.prefix,
            index,
            self.suffix,
            width = self.width
        )
    }

    /// The format as given.
    pub fn as_str(&self) -> &str {
        &self.source
    }
}

impl FromStr for NameFormat {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, String> {
        let mut prefix = String::new();
        let mut suffix = String::new();
        let mut width = None;
        let mut chars = s.chars().peekable();
        while let Some(c) = chars.next() {
            let out = if width.is_none() {
                &mut prefix
            } else {
                &mut suffix
            };
            match c {
                '{' if chars.peek() == Some(&'{') => {
                    chars.next();
                    out.push('{');
                }
                '}' if chars.peek() == Some(&'}') => {
                    chars.next();
                    out.push('}');
                }
                '{' => {
                    let mut spec = String::new();
                    loop {
                        match chars.next() {
                            Some('}') => break,
                            Some(c) => spec.push(c),
                            None => return Err(format!("`{s}`: unclosed `{{`")),
                        }
                    }
                    let w = parse_field_spec(&spec).ok_or_else(|| {
                        format!(
                            "`{s}`: `{{{spec}}}` is not an integer field; use `{{}}` or `{{:0N}}`, \
                             e.g. `{{:04}}` (write `{{{{` and `}}}}` for literal braces)"
                        )
                    })?;
                    if width.replace(w).is_some() {
                        return Err(format!(
                            "`{s}` has more than one field; it needs exactly one, for the output \
                             index"
                        ));
                    }
                }
                '}' => {
                    return Err(format!(
                        "`{s}`: unmatched `}}` (write `}}}}` for a literal)"
                    ));
                }
                '/' | '\0' => {
                    return Err(format!(
                        "`{s}`: a name can't contain `/` or NUL; outputs go in --out-dir"
                    ));
                }
                c => out.push(c),
            }
        }
        let Some(width) = width else {
            return Err(format!(
                "`{s}` has no field for the output index; add `{{}}` or `{{:0N}}`, e.g. \
                 `part{{:04}}.parquet`"
            ));
        };
        let format = NameFormat {
            source: s.to_owned(),
            prefix,
            width,
            suffix,
        };
        if matches!(format.render(1).as_str(), "." | "..") {
            return Err(format!("`{s}` renders to a reserved name"));
        }
        Ok(format)
    }
}

/// The width of `{}` (0) or `{:0N}` (N), or `None` for anything else.
fn parse_field_spec(spec: &str) -> Option<usize> {
    if spec.is_empty() {
        return Some(0);
    }
    let digits = spec.strip_prefix(":0")?;
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits
        .parse::<usize>()
        .ok()
        .filter(|w| (1..=20).contains(w))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sizes_parse_with_units() {
        assert_eq!(parse_size("0"), Ok(0));
        assert_eq!(parse_size("123"), Ok(123));
        assert_eq!(parse_size("123B"), Ok(123));
        assert_eq!(parse_size("150MiB"), Ok(150 * MIB));
        assert_eq!(parse_size("150mib"), Ok(150 * MIB));
        assert_eq!(parse_size("2KiB"), Ok(2048));
        assert_eq!(parse_size("8GiB"), Ok(8 * GIB));
        assert_eq!(parse_size("1TiB"), Ok(TIB));
        assert_eq!(parse_size("2KB"), Ok(2_000));
        assert_eq!(parse_size("3MB"), Ok(3_000_000));
        assert_eq!(parse_size("4GB"), Ok(4_000_000_000));
        assert_eq!(parse_size("5TB"), Ok(5_000_000_000_000));
    }

    #[test]
    fn sizes_reject_garbage() {
        for bad in [
            "",
            "MiB",
            "-1",
            "1.5MiB",
            "150 MiB",
            "150MiBs",
            "150M",
            "0x10",
            "1e6",
            " 1",
            "99999999999999999999",
            "16777216TiB",
        ] {
            assert!(parse_size(bad).is_err(), "{bad:?} should be refused");
        }
    }

    #[test]
    fn sizes_format_with_the_largest_unit() {
        assert_eq!(format_size(150 * MIB), "150MiB");
        assert_eq!(format_size(1536 * KIB), "1536KiB");
        assert_eq!(format_size(1000), "1000B");
        assert_eq!(format_size(0), "0B");
    }

    #[test]
    fn codecs_parse_and_render() {
        for (input, rendered) in [
            ("zstd(15)", "zstd(15)"),
            ("ZSTD(3)", "zstd(3)"),
            ("zstd(-1)", "zstd(-1)"),
            ("snappy", "snappy"),
            ("uncompressed", "uncompressed"),
            ("gzip(6)", "gzip(6)"),
            ("brotli(5)", "brotli(5)"),
            ("lz4_raw", "lz4_raw"),
            ("LZ4_RAW", "lz4_raw"),
        ] {
            let codec: Codec = input.parse().unwrap_or_else(|e| panic!("{input}: {e}"));
            assert_eq!(codec.to_string(), rendered);
            assert_eq!(rendered.parse::<Codec>(), Ok(codec));
        }
        assert_eq!(
            "zstd(15)".parse::<Codec>().unwrap().codec(),
            CompressionCodec::ZSTD
        );
    }

    #[test]
    fn codecs_reject_garbage() {
        for bad in [
            "",
            "zstd",
            "zstd(",
            "zstd(15",
            "zstd()",
            "zstd(x)",
            "zstd(99)",
            "gzip",
            "gzip(11)",
            "gzip(-1)",
            "brotli(12)",
            "snappy(1)",
            "lz4",
            "lzo",
            "bogus",
            "zstd(15)x",
        ] {
            assert!(bad.parse::<Codec>().is_err(), "{bad:?} should be refused");
        }
    }

    #[test]
    fn mismatch_keeps_chunks_with_the_same_codec() {
        let codec: Codec = "zstd(15)".parse().unwrap();
        let always = CompressionRequest {
            codec,
            recompress: Recompress::Always,
        };
        let mismatch = CompressionRequest {
            codec,
            recompress: Recompress::Mismatch,
        };
        assert!(!always.satisfied_by(CompressionCodec::ZSTD));
        assert!(mismatch.satisfied_by(CompressionCodec::ZSTD));
        assert!(!mismatch.satisfied_by(CompressionCodec::SNAPPY));
    }

    #[test]
    fn names_render_their_index() {
        let f: NameFormat = "events-2022-07-data{:04}.parquet".parse().unwrap();
        assert_eq!(f.render(1), "events-2022-07-data0001.parquet");
        assert_eq!(f.render(12345), "events-2022-07-data12345.parquet");
        let f: NameFormat = "part-{}.parquet".parse().unwrap();
        assert_eq!(f.render(7), "part-7.parquet");
        let f: NameFormat = "{{x}}-{:02}".parse().unwrap();
        assert_eq!(f.render(3), "{x}-03");
        assert_eq!(f.as_str(), "{{x}}-{:02}");
    }

    #[test]
    fn names_need_exactly_one_integer_field() {
        for bad in [
            "plain.parquet",
            "{}-{}",
            "{:04}{:04}",
            "{:4}",
            "{:x}",
            "{:0}",
            "{:0x}",
            "{name}",
            "{0}",
            "{:021}",
            "a{",
            "a}",
            "dir/{}.parquet",
            "",
        ] {
            assert!(
                bad.parse::<NameFormat>().is_err(),
                "{bad:?} should be refused"
            );
        }
    }

    #[test]
    fn sort_columns_parse_a_direction() {
        let c: SortColumnRequest = "a.b".parse().unwrap();
        assert_eq!((c.path.as_str(), c.descending), ("a.b", false));
        let c: SortColumnRequest = "ts:desc".parse().unwrap();
        assert_eq!((c.path.as_str(), c.descending), ("ts", true));
        let c: SortColumnRequest = "ts:ASC".parse().unwrap();
        assert_eq!((c.path.as_str(), c.descending), ("ts", false));
        assert!(":desc".parse::<SortColumnRequest>().is_err());
    }
}
