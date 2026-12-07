//! The sort order in force, and the sort-column values it is checked with (`docs/spec.md`,
//! "Declared sort order"): reading a row group's minimum and maximum from its statistics,
//! comparing them in the column's real sort order and declared direction, and rendering them
//! for the manifest.
//!
//! Comparison follows the column's sort order, not its physical type: unsigned integers compare
//! unsigned, byte arrays as unsigned bytes, byte-array decimals as signed big-endian integers,
//! INT96 timestamps by (day, nanosecond), and a `descending` column in reverse.
//!
//! **Inexact bounds.** A truncated minimum is a lower bound of the true minimum, and a truncated
//! maximum an upper bound of the true maximum. Every test here compares one row group's maximum
//! with a later row group's minimum (in the declared direction), so an inexact bound can only
//! make a test fail that the exact values would pass: a cut that was eligible is not taken, and
//! an input that was in order is refused. Neither can accept a cut or an order the data breaks.
//!
//! **Floats.** Values compare numerically, so `-0.0` and `+0.0` are equal: a boundary between
//! them is a tie, never a strict increase. This is conservative under both column orders (with
//! the legacy order, a minimum of `+0.0` may hide `-0.0` values). A NaN minimum or maximum, or a
//! NaN count above zero, refuses the run like a null: engines disagree where NaN sorts.

use std::cmp::Ordering;
use std::fmt;

use parquet::basic::{ColumnOrder, ConvertedType, LogicalType, SortOrder, TimeUnit, Type};
use parquet::file::metadata::SortingColumn;
use parquet::file::statistics::{Statistics, ValueStatistics};
use parquet::schema::types::{ColumnDescriptor, SchemaDescriptor};

/// The order in force for a run: its sort columns, the first of which decides cuts.
#[derive(Debug, Clone, PartialEq)]
pub struct OrderInForce {
    columns: Vec<SortColumn>,
    source: OrderSource,
}

/// Where the order in force came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderSource {
    /// Every non-empty input row group declares it in `sorting_columns`.
    Declared,
    /// `--sort-column`.
    Override,
}

impl OrderInForce {
    /// An order over `columns`, which must not be empty.
    pub fn new(columns: Vec<SortColumn>, source: OrderSource) -> Self {
        assert!(!columns.is_empty(), "an order needs at least one column");
        OrderInForce { columns, source }
    }

    /// The sort columns, most significant first.
    pub fn columns(&self) -> &[SortColumn] {
        &self.columns
    }

    /// The first sort column, which decides cuts and the order checks.
    pub fn first(&self) -> &SortColumn {
        &self.columns[0]
    }

    /// Where the order came from.
    pub fn source(&self) -> OrderSource {
        self.source
    }

    /// The `sorting_columns` every output row group declares.
    pub fn sorting_columns(&self) -> Vec<SortingColumn> {
        self.columns
            .iter()
            .map(|c| SortingColumn {
                column_idx: c.leaf as i32,
                descending: c.descending,
                nulls_first: c.nulls_first,
            })
            .collect()
    }

    /// The columns' dotted paths, for the manifest.
    pub fn paths(&self) -> Vec<String> {
        self.columns.iter().map(|c| c.path.clone()).collect()
    }
}

impl fmt::Display for OrderInForce {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, c) in self.columns.iter().enumerate() {
            if i > 0 {
                f.write_str(", ")?;
            }
            f.write_str(&c.path)?;
            if c.descending {
                f.write_str(" DESC")?;
            }
        }
        Ok(())
    }
}

/// One sort column, resolved against the schema: which leaf it is, its direction, and how its
/// statistics compare and render.
#[derive(Debug, Clone, PartialEq)]
pub struct SortColumn {
    leaf: usize,
    path: String,
    descending: bool,
    nulls_first: bool,
    nullable: bool,
    kind: ValueKind,
    render: Render,
}

/// How a column's statistics decode and compare.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ValueKind {
    Bool,
    Signed32,
    Signed64,
    Unsigned32,
    Unsigned64,
    /// INT96 timestamps, as nanoseconds since the Unix epoch.
    Int96,
    Float16,
    Float32,
    Float64,
    /// Unsigned lexicographic bytes.
    Bytes,
    /// Big-endian two's-complement decimals in a byte array.
    DecimalBytes,
}

impl ValueKind {
    /// Whether the legacy signed min/max order (files without column orders, or statistics in
    /// the deprecated `min`/`max` fields) agrees with this kind's order.
    fn legacy_order_agrees(self) -> bool {
        matches!(
            self,
            ValueKind::Bool
                | ValueKind::Signed32
                | ValueKind::Signed64
                | ValueKind::Float32
                | ValueKind::Float64
        )
    }
}

/// How a column's values render in the manifest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Render {
    Bool,
    Integer,
    Float { narrow: bool },
    Timestamp { unit: Unit, utc: bool },
    Time { unit: Unit, utc: bool },
    Date,
    Decimal { scale: i32 },
    Text,
    Uuid,
    Hex,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Unit {
    Millis,
    Micros,
    Nanos,
}

impl Unit {
    fn per_second(self) -> i64 {
        match self {
            Unit::Millis => 1_000,
            Unit::Micros => 1_000_000,
            Unit::Nanos => 1_000_000_000,
        }
    }

    fn digits(self) -> usize {
        match self {
            Unit::Millis => 3,
            Unit::Micros => 6,
            Unit::Nanos => 9,
        }
    }
}

impl From<&TimeUnit> for Unit {
    fn from(unit: &TimeUnit) -> Self {
        match unit {
            TimeUnit::MILLIS => Unit::Millis,
            TimeUnit::MICROS => Unit::Micros,
            TimeUnit::NANOS => Unit::Nanos,
        }
    }
}

impl SortColumn {
    /// Resolves leaf column `leaf` of `schema` as a sort column. `order` is the file's column
    /// order for it. Fails, with the reason, if the column is repeated or its statistics have
    /// no usable order.
    pub fn new(
        schema: &SchemaDescriptor,
        order: ColumnOrder,
        leaf: usize,
        descending: bool,
        nulls_first: bool,
    ) -> Result<Self, String> {
        let descr = schema.column(leaf);
        let path = descr.path().string();
        if descr.max_rep_level() > 0 {
            return Err(format!(
                "column `{path}` is inside a repeated field, so it can't be a sort column"
            ));
        }
        let kind = value_kind(&descr, order).map_err(|why| format!("column `{path}`: {why}"))?;
        Ok(SortColumn {
            leaf,
            path,
            descending,
            nulls_first,
            nullable: descr.max_def_level() > 0,
            kind,
            render: render_kind(&descr, kind),
        })
    }

    /// The leaf column index (into the schema's leaves).
    pub fn leaf(&self) -> usize {
        self.leaf
    }

    /// The dotted column path.
    pub fn path(&self) -> &str {
        &self.path
    }

    /// Whether the column sorts descending.
    pub fn descending(&self) -> bool {
        self.descending
    }

    /// Whether nulls are declared to sort first.
    pub fn nulls_first(&self) -> bool {
        self.nulls_first
    }

    /// A row group's bounds on this column, from its column chunk's statistics. Fails if they
    /// are missing or unusable, or show nulls or NaNs.
    pub fn bounds(&self, stats: Option<&Statistics>) -> Result<Bounds, StatsProblem> {
        let stats = stats.ok_or(StatsProblem::Missing)?;
        if self.nullable {
            match stats.null_count_opt() {
                Some(0) => {}
                Some(n) => return Err(StatsProblem::Nulls(n)),
                None => return Err(StatsProblem::NullCountMissing),
            }
        }
        if let Some(n) = stats.nan_count_opt().filter(|&n| n > 0) {
            return Err(StatsProblem::Nans(n));
        }
        if stats.is_min_max_deprecated() && !self.kind.legacy_order_agrees() {
            return Err(StatsProblem::Legacy);
        }
        let (min, max) = decode(self.kind, stats)?;
        Ok(Bounds {
            min,
            max,
            min_exact: stats.min_is_exact(),
            max_exact: stats.max_is_exact(),
        })
    }

    /// Compares `a` and `b` in the declared direction: `Less` means `a` comes first.
    pub fn compare(&self, a: &SortValue, b: &SortValue) -> Option<Ordering> {
        let ord = a.compare(b)?;
        Some(if self.descending { ord.reverse() } else { ord })
    }

    /// The value a row group with bounds `b` starts at, in the declared direction (its minimum,
    /// or its maximum for a descending column).
    pub fn first<'a>(&self, b: &'a Bounds) -> &'a SortValue {
        if self.descending { &b.max } else { &b.min }
    }

    /// The value a row group with bounds `b` ends at, in the declared direction.
    pub fn last<'a>(&self, b: &'a Bounds) -> &'a SortValue {
        if self.descending { &b.min } else { &b.max }
    }

    /// Whether row group `a` may come before row group `b`: `a`'s last value is at or before
    /// `b`'s first. Ties are allowed. Values that don't compare (which statistics checked by
    /// [`Self::bounds`] never produce) count as out of order.
    pub fn in_order(&self, a: &Bounds, b: &Bounds) -> bool {
        matches!(
            self.compare(self.last(a), self.first(b)),
            Some(Ordering::Less | Ordering::Equal)
        )
    }

    /// Whether this column strictly increases (in the declared direction) from row group `a` to
    /// row group `b`, which makes the boundary between them an eligible cut.
    pub fn strictly_before(&self, a: &Bounds, b: &Bounds) -> bool {
        self.compare(self.last(a), self.first(b)) == Some(Ordering::Less)
    }

    /// Renders a value by the column's logical type, for the manifest and messages.
    pub fn render(&self, value: &SortValue) -> RenderedValue {
        render(self.render, value)
    }
}

/// A row group's minimum and maximum on one sort column.
#[derive(Debug, Clone, PartialEq)]
pub struct Bounds {
    pub min: SortValue,
    pub max: SortValue,
    /// Whether `min` is the true minimum rather than a truncated lower bound.
    pub min_exact: bool,
    /// Whether `max` is the true maximum rather than a truncated upper bound.
    pub max_exact: bool,
}

/// A sort-column statistic, normalised so that values of one column compare directly.
#[derive(Debug, Clone, PartialEq)]
pub enum SortValue {
    /// Integers of every width and signedness, booleans (0 and 1), INT96 timestamps (in
    /// nanoseconds) and decimals of up to 16 bytes (unscaled).
    Int(i128),
    /// Floating-point values (never NaN).
    Float(f64),
    /// Byte arrays in unsigned lexicographic order.
    Bytes(Vec<u8>),
    /// Decimals wider than 16 bytes: big-endian two's complement.
    WideDecimal(Vec<u8>),
}

impl SortValue {
    /// Compares two values of the same column in ascending order. `None` if they don't compare
    /// (values of different kinds, or a NaN).
    pub fn compare(&self, other: &Self) -> Option<Ordering> {
        use SortValue::*;
        match (self, other) {
            (Int(a), Int(b)) => Some(a.cmp(b)),
            (Float(a), Float(b)) => a.partial_cmp(b),
            (Bytes(a), Bytes(b)) => Some(a.as_slice().cmp(b.as_slice())),
            (WideDecimal(a), WideDecimal(b)) => Some(cmp_signed_be(a, b)),
            (Int(a), WideDecimal(b)) => Some(cmp_signed_be(&a.to_be_bytes(), b)),
            (WideDecimal(a), Int(b)) => Some(cmp_signed_be(a, &b.to_be_bytes())),
            _ => None,
        }
    }
}

/// Why a row group's statistics can't serve a sort column.
#[derive(Debug, Clone, PartialEq)]
pub enum StatsProblem {
    /// No statistics, or no minimum or maximum.
    Missing,
    /// The column is nullable and the statistics have no null count.
    NullCountMissing,
    /// The column has nulls.
    Nulls(u64),
    /// The column has NaNs.
    Nans(u64),
    /// The minimum or maximum is NaN.
    NanBound,
    /// Only the deprecated `min`/`max` fields are set, and their signed order doesn't agree with
    /// the column's.
    Legacy,
    /// The statistics don't decode as the column's type.
    Undecodable(String),
}

impl fmt::Display for StatsProblem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StatsProblem::Missing => f.write_str("has no min/max statistics"),
            StatsProblem::NullCountMissing => {
                f.write_str("has no null count in its statistics, so nulls can't be ruled out")
            }
            StatsProblem::Nulls(n) => write!(f, "has {n} null(s)"),
            StatsProblem::Nans(n) => write!(f, "has {n} NaN value(s)"),
            StatsProblem::NanBound => f.write_str("has NaN as its min or max statistic"),
            StatsProblem::Legacy => f.write_str(
                "has only legacy min/max statistics, whose signed order is not this column's",
            ),
            StatsProblem::Undecodable(why) => write!(f, "has statistics that don't decode: {why}"),
        }
    }
}

/// A rendered value: the manifest writes booleans, integers and floats as JSON booleans and
/// numbers, and everything else as a string.
#[derive(Debug, Clone, PartialEq)]
pub enum RenderedValue {
    Bool(bool),
    Integer(i128),
    Float(f64),
    Text(String),
}

impl serde::Serialize for RenderedValue {
    /// Booleans and integers as JSON booleans and numbers, floats as JSON numbers (never NaN,
    /// which statistics checks refuse), and text as a JSON string.
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            RenderedValue::Bool(b) => s.serialize_bool(*b),
            RenderedValue::Integer(i) => match i64::try_from(*i) {
                Ok(i) => s.serialize_i64(i),
                Err(_) => s.serialize_i128(*i),
            },
            RenderedValue::Float(x) => s.serialize_f64(*x),
            RenderedValue::Text(t) => s.serialize_str(t),
        }
    }
}

impl fmt::Display for RenderedValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RenderedValue::Bool(b) => write!(f, "{b}"),
            RenderedValue::Integer(i) => write!(f, "{i}"),
            RenderedValue::Float(x) => write!(f, "{x}"),
            RenderedValue::Text(s) => write!(f, "{s:?}"),
        }
    }
}

/// How the statistics of `descr`, under column order `order`, decode and compare.
fn value_kind(descr: &ColumnDescriptor, order: ColumnOrder) -> Result<ValueKind, String> {
    let logical = descr.logical_type_ref();
    let physical = descr.physical_type();
    let type_order =
        ColumnOrder::column_order_for_type(logical, descr.converted_type(), physical).sort_order();
    let kind_for = |sort_order: SortOrder| -> Result<ValueKind, String> {
        let float16 = matches!(logical, Some(LogicalType::Float16));
        let decimal = matches!(logical, Some(LogicalType::Decimal(_)))
            || descr.converted_type() == ConvertedType::DECIMAL;
        use SortOrder::*;
        Ok(match (physical, sort_order) {
            (Type::BOOLEAN, _) => ValueKind::Bool,
            (Type::INT32, SIGNED) => ValueKind::Signed32,
            (Type::INT32, UNSIGNED) => ValueKind::Unsigned32,
            (Type::INT64, SIGNED) => ValueKind::Signed64,
            (Type::INT64, UNSIGNED) => ValueKind::Unsigned64,
            (Type::INT96, INT96_TIMESTAMP) => ValueKind::Int96,
            (Type::FLOAT, SIGNED | TOTAL_ORDER) => ValueKind::Float32,
            (Type::DOUBLE, SIGNED | TOTAL_ORDER) => ValueKind::Float64,
            (Type::FIXED_LEN_BYTE_ARRAY, SIGNED | TOTAL_ORDER) if float16 => ValueKind::Float16,
            (Type::BYTE_ARRAY | Type::FIXED_LEN_BYTE_ARRAY, UNSIGNED) => ValueKind::Bytes,
            (Type::BYTE_ARRAY | Type::FIXED_LEN_BYTE_ARRAY, SIGNED) if decimal => {
                ValueKind::DecimalBytes
            }
            _ => {
                return Err(format!(
                    "its type ({physical}{}) has no order its statistics can be compared in",
                    logical.map(|l| format!(", {l:?}")).unwrap_or_default()
                ));
            }
        })
    };
    match order {
        ColumnOrder::TYPE_DEFINED_ORDER(sort_order) => kind_for(sort_order),
        ColumnOrder::IEEE_754_TOTAL_ORDER => kind_for(SortOrder::TOTAL_ORDER),
        ColumnOrder::INT96_TIMESTAMP_ORDER => kind_for(SortOrder::INT96_TIMESTAMP),
        ColumnOrder::UNDEFINED => {
            let kind = kind_for(type_order)?;
            if kind.legacy_order_agrees() {
                Ok(kind)
            } else {
                Err(
                    "the file declares no column orders, so its statistics are in the legacy \
                     signed order, which is not this column's"
                        .into(),
                )
            }
        }
        ColumnOrder::UNKNOWN => Err(
            "its column order is unknown to this tool, so its statistics can't be compared".into(),
        ),
    }
}

fn render_kind(descr: &ColumnDescriptor, kind: ValueKind) -> Render {
    match descr.logical_type_ref() {
        Some(LogicalType::Timestamp(t)) => {
            return Render::Timestamp {
                unit: (&t.unit).into(),
                utc: t.is_adjusted_to_u_t_c,
            };
        }
        Some(LogicalType::Time(t)) => {
            return Render::Time {
                unit: (&t.unit).into(),
                utc: t.is_adjusted_to_u_t_c,
            };
        }
        Some(LogicalType::Date) => return Render::Date,
        Some(LogicalType::Decimal(d)) => return Render::Decimal { scale: d.scale },
        Some(LogicalType::String | LogicalType::Enum | LogicalType::Json) => return Render::Text,
        Some(LogicalType::Uuid) if descr.type_length() == 16 => return Render::Uuid,
        _ => {}
    }
    // Legacy converted types: their timestamps and times are adjusted to UTC.
    match descr.converted_type() {
        ConvertedType::TIMESTAMP_MILLIS => Render::Timestamp {
            unit: Unit::Millis,
            utc: true,
        },
        ConvertedType::TIMESTAMP_MICROS => Render::Timestamp {
            unit: Unit::Micros,
            utc: true,
        },
        ConvertedType::TIME_MILLIS => Render::Time {
            unit: Unit::Millis,
            utc: true,
        },
        ConvertedType::TIME_MICROS => Render::Time {
            unit: Unit::Micros,
            utc: true,
        },
        ConvertedType::DATE => Render::Date,
        ConvertedType::DECIMAL => Render::Decimal {
            scale: descr.type_scale(),
        },
        ConvertedType::UTF8 | ConvertedType::ENUM | ConvertedType::JSON => Render::Text,
        _ => match kind {
            ValueKind::Bool => Render::Bool,
            ValueKind::Signed32
            | ValueKind::Signed64
            | ValueKind::Unsigned32
            | ValueKind::Unsigned64 => Render::Integer,
            ValueKind::Int96 => Render::Timestamp {
                unit: Unit::Nanos,
                utc: false,
            },
            ValueKind::Float16 | ValueKind::Float32 => Render::Float { narrow: true },
            ValueKind::Float64 => Render::Float { narrow: false },
            ValueKind::Bytes | ValueKind::DecimalBytes => Render::Hex,
        },
    }
}

/// Decodes the minimum and maximum of `stats` as `kind`.
fn decode(kind: ValueKind, stats: &Statistics) -> Result<(SortValue, SortValue), StatsProblem> {
    fn pair<T>(
        s: &ValueStatistics<T>,
        f: impl Fn(&T) -> Result<SortValue, StatsProblem>,
    ) -> Result<(SortValue, SortValue), StatsProblem> {
        match (s.min_opt(), s.max_opt()) {
            (Some(min), Some(max)) => Ok((f(min)?, f(max)?)),
            _ => Err(StatsProblem::Missing),
        }
    }
    let float = |x: f64| {
        if x.is_nan() {
            Err(StatsProblem::NanBound)
        } else {
            Ok(SortValue::Float(x))
        }
    };
    use Statistics as S;
    use ValueKind as K;
    match (kind, stats) {
        (K::Bool, S::Boolean(s)) => pair(s, |&v| Ok(SortValue::Int(v.into()))),
        (K::Signed32, S::Int32(s)) => pair(s, |&v| Ok(SortValue::Int(v.into()))),
        (K::Unsigned32, S::Int32(s)) => pair(s, |&v| Ok(SortValue::Int((v as u32).into()))),
        (K::Signed64, S::Int64(s)) => pair(s, |&v| Ok(SortValue::Int(v.into()))),
        (K::Unsigned64, S::Int64(s)) => pair(s, |&v| Ok(SortValue::Int((v as u64).into()))),
        (K::Int96, S::Int96(s)) => pair(s, |v| {
            let [lo, hi, day] = v.data() else {
                return Err(StatsProblem::Undecodable("INT96 is not 12 bytes".into()));
            };
            Ok(SortValue::Int(int96_nanos(*lo, *hi, *day)))
        }),
        (K::Float32, S::Float(s)) => pair(s, |&v| float(v.into())),
        (K::Float64, S::Double(s)) => pair(s, |&v| float(v)),
        (K::Float16, S::FixedLenByteArray(s)) => pair(s, |v| match v.data() {
            &[lo, hi] => float(f16_to_f64(u16::from_le_bytes([lo, hi]))),
            d => Err(StatsProblem::Undecodable(format!(
                "a FLOAT16 statistic of {} bytes",
                d.len()
            ))),
        }),
        (K::Bytes, S::ByteArray(s)) => pair(s, |v| Ok(SortValue::Bytes(v.data().to_vec()))),
        (K::Bytes, S::FixedLenByteArray(s)) => pair(s, |v| Ok(SortValue::Bytes(v.data().to_vec()))),
        (K::DecimalBytes, S::ByteArray(s)) => pair(s, |v| Ok(decimal_from_be(v.data()))),
        (K::DecimalBytes, S::FixedLenByteArray(s)) => pair(s, |v| Ok(decimal_from_be(v.data()))),
        (kind, stats) => Err(StatsProblem::Undecodable(format!(
            "{} statistics for a {kind:?} column",
            stats.physical_type()
        ))),
    }
}

/// Nanoseconds since the Unix epoch of an INT96 timestamp: nanoseconds of the day in the first
/// eight bytes (little-endian), then the Julian day.
fn int96_nanos(lo: u32, hi: u32, julian_day: u32) -> i128 {
    const JULIAN_DAY_OF_EPOCH: i128 = 2_440_588;
    const NANOS_PER_DAY: i128 = 86_400 * 1_000_000_000;
    let nanos_of_day = (i128::from(hi) << 32) | i128::from(lo);
    (i128::from(julian_day) - JULIAN_DAY_OF_EPOCH) * NANOS_PER_DAY + nanos_of_day
}

/// An IEEE 754 half-precision value, widened exactly.
fn f16_to_f64(bits: u16) -> f64 {
    let sign = if bits & 0x8000 != 0 { -1.0 } else { 1.0 };
    let exponent = i32::from((bits >> 10) & 0x1f);
    let mantissa = f64::from(bits & 0x3ff);
    match exponent {
        0 => sign * mantissa * 2f64.powi(-24),
        31 if mantissa == 0.0 => sign * f64::INFINITY,
        31 => f64::NAN,
        e => sign * (1.0 + mantissa / 1024.0) * 2f64.powi(e - 15),
    }
}

/// A big-endian two's-complement decimal: as an integer if it fits 16 bytes.
fn decimal_from_be(bytes: &[u8]) -> SortValue {
    if bytes.len() > 16 {
        return SortValue::WideDecimal(bytes.to_vec());
    }
    let negative = bytes.first().is_some_and(|b| b & 0x80 != 0);
    let mut buf = [if negative { 0xff } else { 0 }; 16];
    buf[16 - bytes.len()..].copy_from_slice(bytes);
    SortValue::Int(i128::from_be_bytes(buf))
}

/// Compares big-endian two's-complement integers of any lengths.
fn cmp_signed_be(a: &[u8], b: &[u8]) -> Ordering {
    let negative = |x: &[u8]| x.first().is_some_and(|b| b & 0x80 != 0);
    match (negative(a), negative(b)) {
        (true, false) => return Ordering::Less,
        (false, true) => return Ordering::Greater,
        _ => {}
    }
    let fill = if negative(a) { 0xff } else { 0 };
    let len = a.len().max(b.len());
    let at = |x: &[u8], i: usize| {
        let pad = len - x.len();
        if i < pad { fill } else { x[i - pad] }
    };
    (0..len)
        .map(|i| at(a, i).cmp(&at(b, i)))
        .find(|o| o.is_ne())
        .unwrap_or(Ordering::Equal)
}

fn render(how: Render, value: &SortValue) -> RenderedValue {
    let text = RenderedValue::Text;
    match (how, value) {
        (Render::Bool, SortValue::Int(v)) => RenderedValue::Bool(*v != 0),
        (Render::Integer, SortValue::Int(v)) => RenderedValue::Integer(*v),
        (Render::Float { narrow }, SortValue::Float(x)) => {
            // A value read as f32 renders as the shortest decimal that reads back as that f32.
            let x = if narrow {
                (*x as f32).to_string().parse().unwrap_or(*x)
            } else {
                *x
            };
            RenderedValue::Float(x)
        }
        (Render::Timestamp { unit, utc }, SortValue::Int(v)) => match i64::try_from(*v) {
            Ok(v) => text(format_timestamp(v, unit, utc)),
            Err(_) => RenderedValue::Integer(*v),
        },
        (Render::Time { unit, utc }, SortValue::Int(v)) => match i64::try_from(*v) {
            Ok(v) => text(format_time(v, unit, utc)),
            Err(_) => RenderedValue::Integer(*v),
        },
        (Render::Date, SortValue::Int(v)) => match i64::try_from(*v) {
            Ok(days) => text(format_date(days)),
            Err(_) => RenderedValue::Integer(*v),
        },
        (Render::Decimal { scale }, SortValue::Int(v)) => text(format_decimal(*v, scale)),
        (Render::Text, SortValue::Bytes(b)) => text(String::from_utf8_lossy(b).into_owned()),
        (Render::Uuid, SortValue::Bytes(b)) if b.len() == 16 => {
            let h = hex(b);
            text(format!(
                "{}-{}-{}-{}-{}",
                &h[..8],
                &h[8..12],
                &h[12..16],
                &h[16..20],
                &h[20..]
            ))
        }
        (_, SortValue::Int(v)) => RenderedValue::Integer(*v),
        (_, SortValue::Float(x)) => RenderedValue::Float(*x),
        (_, SortValue::Bytes(b) | SortValue::WideDecimal(b)) => text(format!("0x{}", hex(b))),
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// `(year, month, day)` of a day count from 1970-01-01 in the proleptic Gregorian calendar
/// (Howard Hinnant's `civil_from_days`).
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

fn format_date(days: i64) -> String {
    let (y, m, d) = civil_from_days(days);
    // ISO 8601's expanded years carry a sign outside 0000–9999.
    let sign = match y {
        0..=9999 => "",
        ..0 => "-",
        _ => "+",
    };
    format!("{sign}{:04}-{m:02}-{d:02}", y.unsigned_abs())
}

fn format_clock(seconds_of_day: i64, fraction: i64, unit: Unit) -> String {
    format!(
        "{:02}:{:02}:{:02}.{:0width$}",
        seconds_of_day / 3600,
        seconds_of_day / 60 % 60,
        seconds_of_day % 60,
        fraction,
        width = unit.digits()
    )
}

/// ISO 8601 at the unit's precision, with `Z` only for UTC-adjusted values.
fn format_timestamp(value: i64, unit: Unit, utc: bool) -> String {
    let seconds = value.div_euclid(unit.per_second());
    let fraction = value.rem_euclid(unit.per_second());
    let date = format_date(seconds.div_euclid(86_400));
    let clock = format_clock(seconds.rem_euclid(86_400), fraction, unit);
    format!("{date}T{clock}{}", if utc { "Z" } else { "" })
}

fn format_time(value: i64, unit: Unit, utc: bool) -> String {
    let seconds = value.div_euclid(unit.per_second());
    let fraction = value.rem_euclid(unit.per_second());
    let clock = format_clock(seconds.rem_euclid(86_400), fraction, unit);
    format!("{clock}{}", if utc { "Z" } else { "" })
}

/// An unscaled decimal with `scale` digits after the point.
fn format_decimal(unscaled: i128, scale: i32) -> String {
    let sign = if unscaled < 0 { "-" } else { "" };
    let digits = unscaled.unsigned_abs().to_string();
    if scale <= 0 {
        let zeros = if unscaled == 0 {
            0
        } else {
            scale.unsigned_abs()
        };
        return format!("{sign}{digits}{}", "0".repeat(zeros as usize));
    }
    let scale = scale as usize;
    let padded = format!("{digits:0>width$}", width = scale + 1);
    let (int, frac) = padded.split_at(padded.len() - scale);
    format!("{sign}{int}.{frac}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use parquet::basic::Repetition;
    use parquet::data_type::{ByteArray, FixedLenByteArray, Int96};
    use parquet::schema::types::Type as SchemaType;
    use proptest::prelude::*;
    use std::sync::Arc;

    fn schema(fields: Vec<SchemaType>) -> SchemaDescriptor {
        let fields = fields.into_iter().map(Arc::new).collect();
        SchemaDescriptor::new(Arc::new(
            SchemaType::group_type_builder("schema")
                .with_fields(fields)
                .build()
                .unwrap(),
        ))
    }

    fn primitive(name: &str, physical: Type) -> parquet::schema::types::PrimitiveTypeBuilder<'_> {
        SchemaType::primitive_type_builder(name, physical).with_repetition(Repetition::REQUIRED)
    }

    /// One required column, sorted ascending, with its type-defined order.
    fn column(t: SchemaType) -> SortColumn {
        let s = schema(vec![t]);
        let d = s.column(0);
        let order = ColumnOrder::column_order_for_type(
            d.logical_type_ref(),
            d.converted_type(),
            d.physical_type(),
        );
        SortColumn::new(&s, order, 0, false, false).unwrap()
    }

    fn int_bounds(min: i128, max: i128) -> Bounds {
        Bounds {
            min: SortValue::Int(min),
            max: SortValue::Int(max),
            min_exact: true,
            max_exact: true,
        }
    }

    #[test]
    fn unsigned_integers_compare_unsigned() {
        let c = column(
            primitive("u", Type::INT32)
                .with_logical_type(Some(LogicalType::integer(32, false)))
                .build()
                .unwrap(),
        );
        // u32::MAX is stored as -1.
        let stats = Statistics::int32(Some(1), Some(-1), None, Some(0), false);
        let b = c.bounds(Some(&stats)).unwrap();
        assert_eq!(b.min, SortValue::Int(1));
        assert_eq!(b.max, SortValue::Int(u32::MAX.into()));
        let later = c
            .bounds(Some(&Statistics::int32(
                Some(-1),
                Some(-1),
                None,
                Some(0),
                false,
            )))
            .unwrap();
        assert!(c.in_order(&b, &later));
        assert!(!c.strictly_before(&b, &later));
    }

    #[test]
    fn signed_integers_compare_signed() {
        let c = column(primitive("i", Type::INT64).build().unwrap());
        let a = c
            .bounds(Some(&Statistics::int64(
                Some(-5),
                Some(-1),
                None,
                Some(0),
                false,
            )))
            .unwrap();
        let b = c
            .bounds(Some(&Statistics::int64(
                Some(0),
                Some(3),
                None,
                Some(0),
                false,
            )))
            .unwrap();
        assert!(c.strictly_before(&a, &b));
        assert!(!c.in_order(&b, &a));
    }

    #[test]
    fn byte_arrays_compare_as_unsigned_bytes() {
        let c = column(
            primitive("s", Type::BYTE_ARRAY)
                .with_logical_type(Some(LogicalType::String))
                .build()
                .unwrap(),
        );
        let stats = |min: &[u8], max: &[u8]| {
            Statistics::byte_array(
                Some(ByteArray::from(min.to_vec())),
                Some(ByteArray::from(max.to_vec())),
                None,
                Some(0),
                false,
            )
        };
        let a = c.bounds(Some(&stats(b"a", b"z"))).unwrap();
        // 0xc3 sorts after ASCII as an unsigned byte, before it as a signed one.
        let b = c
            .bounds(Some(&stats("é".as_bytes(), "é".as_bytes())))
            .unwrap();
        assert!(c.strictly_before(&a, &b));
        assert_eq!(c.render(&b.min), RenderedValue::Text("é".into()));
    }

    #[test]
    fn descending_columns_compare_in_reverse() {
        let s = schema(vec![primitive("i", Type::INT64).build().unwrap()]);
        let c = SortColumn::new(&s, ColumnOrder::UNDEFINED, 0, true, true).unwrap();
        let first = int_bounds(50, 100);
        let second = int_bounds(10, 50);
        let third = int_bounds(0, 9);
        assert!(c.in_order(&first, &second));
        assert!(!c.strictly_before(&first, &second));
        assert!(c.strictly_before(&second, &third));
        assert!(!c.in_order(&third, &first));
        assert_eq!(c.first(&first), &SortValue::Int(100));
        assert_eq!(c.last(&first), &SortValue::Int(50));
    }

    #[test]
    fn decimals_in_byte_arrays_compare_signed() {
        let c = column(
            primitive("d", Type::FIXED_LEN_BYTE_ARRAY)
                .with_length(4)
                .with_logical_type(Some(LogicalType::decimal(2, 9)))
                .with_precision(9)
                .with_scale(2)
                .build()
                .unwrap(),
        );
        let flba = |v: i32| FixedLenByteArray::from(v.to_be_bytes().to_vec());
        let stats = Statistics::fixed_len_byte_array(
            Some(flba(-12345)),
            Some(flba(5)),
            None,
            Some(0),
            false,
        );
        let b = c.bounds(Some(&stats)).unwrap();
        assert_eq!(b.min, SortValue::Int(-12345));
        assert_eq!(c.render(&b.min), RenderedValue::Text("-123.45".into()));
        assert_eq!(c.render(&b.max), RenderedValue::Text("0.05".into()));
    }

    #[test]
    fn wide_decimals_compare_with_narrow_ones() {
        let mut wide = vec![0xffu8; 4];
        wide.extend((-3i128).to_be_bytes());
        let wide = decimal_from_be(&wide);
        assert!(matches!(wide, SortValue::WideDecimal(_)));
        assert_eq!(wide.compare(&SortValue::Int(-3)), Some(Ordering::Equal));
        assert_eq!(wide.compare(&SortValue::Int(-2)), Some(Ordering::Less));
        assert_eq!(SortValue::Int(0).compare(&wide), Some(Ordering::Greater));
    }

    proptest! {
        #[test]
        fn signed_big_endian_matches_integers(a: i64, b: i64, la in 8usize..12, lb in 8usize..12) {
            let ext = |v: i64, len: usize| {
                let fill = if v < 0 { 0xff } else { 0 };
                let mut out = vec![fill; len - 8];
                out.extend(v.to_be_bytes());
                out
            };
            prop_assert_eq!(cmp_signed_be(&ext(a, la), &ext(b, lb)), a.cmp(&b));
        }

        #[test]
        fn short_decimals_decode_exactly(v: i64, len in 1usize..=8) {
            // `v` sign-extended from its low `len` bytes fits them.
            let shift = 64 - 8 * len as u32;
            let v = (v << shift) >> shift;
            let bytes = &v.to_be_bytes()[8 - len..];
            prop_assert_eq!(decimal_from_be(bytes), SortValue::Int(v.into()));
        }
    }

    #[test]
    fn int96_timestamps_compare_by_day_then_nanos() {
        let s = schema(vec![primitive("t", Type::INT96).build().unwrap()]);
        let c = SortColumn::new(&s, ColumnOrder::INT96_TIMESTAMP_ORDER, 0, false, false).unwrap();
        let mut late_in_day = Int96::new();
        late_in_day.set_data(0, 10, 2_440_588); // 1970-01-01, 10 << 32 ns
        let mut next_day = Int96::new();
        next_day.set_data(1, 0, 2_440_589);
        let stats = Statistics::int96(Some(late_in_day), Some(next_day), None, Some(0), false);
        let b = c.bounds(Some(&stats)).unwrap();
        assert_eq!(b.min, SortValue::Int(10 << 32));
        assert!(b.min.compare(&b.max) == Some(Ordering::Less));
        assert_eq!(
            c.render(&b.max),
            RenderedValue::Text("1970-01-02T00:00:00.000000001".into())
        );
        // Under the type-defined order, INT96 has none.
        assert!(
            SortColumn::new(
                &s,
                ColumnOrder::TYPE_DEFINED_ORDER(SortOrder::UNDEFINED),
                0,
                false,
                false
            )
            .is_err()
        );
    }

    #[test]
    fn floats_treat_zeros_as_equal_and_refuse_nan() {
        let c = column(primitive("f", Type::DOUBLE).build().unwrap());
        let stats = |min, max| Statistics::double(Some(min), Some(max), None, Some(0), false);
        let a = c.bounds(Some(&stats(-1.0, -0.0))).unwrap();
        let b = c.bounds(Some(&stats(0.0, 1.0))).unwrap();
        assert!(c.in_order(&a, &b));
        assert!(!c.strictly_before(&a, &b));
        assert_eq!(
            c.bounds(Some(&stats(f64::NAN, 1.0))),
            Err(StatsProblem::NanBound)
        );
        let with_nans = match stats(0.0, 1.0) {
            Statistics::Double(s) => Statistics::Double(s.with_nan_count(Some(2))),
            _ => unreachable!(),
        };
        assert_eq!(c.bounds(Some(&with_nans)), Err(StatsProblem::Nans(2)));
    }

    #[test]
    fn float16_decodes() {
        assert_eq!(f16_to_f64(0x3c00), 1.0);
        assert_eq!(f16_to_f64(0xc000), -2.0);
        assert_eq!(f16_to_f64(0x0001), 2f64.powi(-24));
        assert!(f16_to_f64(0x8000).is_sign_negative());
        assert_eq!(f16_to_f64(0x7c00), f64::INFINITY);
        assert!(f16_to_f64(0x7e00).is_nan());
        let c = column(
            primitive("h", Type::FIXED_LEN_BYTE_ARRAY)
                .with_length(2)
                .with_logical_type(Some(LogicalType::Float16))
                .build()
                .unwrap(),
        );
        let flba = |bits: u16| FixedLenByteArray::from(bits.to_le_bytes().to_vec());
        let stats = Statistics::fixed_len_byte_array(
            Some(flba(0x3c00)),
            Some(flba(0x4000)),
            None,
            Some(0),
            false,
        );
        let b = c.bounds(Some(&stats)).unwrap();
        assert_eq!(
            (b.min.clone(), b.max.clone()),
            (SortValue::Float(1.0), SortValue::Float(2.0))
        );
        assert_eq!(c.render(&b.min), RenderedValue::Float(1.0));
    }

    #[test]
    fn nulls_and_missing_statistics_are_problems() {
        let s = schema(vec![
            SchemaType::primitive_type_builder("i", Type::INT64)
                .with_repetition(Repetition::OPTIONAL)
                .build()
                .unwrap(),
        ]);
        let c = SortColumn::new(&s, ColumnOrder::UNDEFINED, 0, false, false).unwrap();
        assert_eq!(c.bounds(None), Err(StatsProblem::Missing));
        let st = |nulls| Statistics::int64(Some(1), Some(2), None, nulls, false);
        assert_eq!(c.bounds(Some(&st(Some(3)))), Err(StatsProblem::Nulls(3)));
        assert_eq!(
            c.bounds(Some(&st(None))),
            Err(StatsProblem::NullCountMissing)
        );
        assert!(c.bounds(Some(&st(Some(0)))).is_ok());
        let no_max = Statistics::int64(Some(1), None, None, Some(0), false);
        assert_eq!(c.bounds(Some(&no_max)), Err(StatsProblem::Missing));
    }

    #[test]
    fn legacy_orders_are_trusted_only_where_signed_order_agrees() {
        let s = schema(vec![
            primitive("i", Type::INT32).build().unwrap(),
            primitive("s", Type::BYTE_ARRAY)
                .with_logical_type(Some(LogicalType::String))
                .build()
                .unwrap(),
        ]);
        assert!(SortColumn::new(&s, ColumnOrder::UNDEFINED, 0, false, false).is_ok());
        let err = SortColumn::new(&s, ColumnOrder::UNDEFINED, 1, false, false).unwrap_err();
        assert!(err.contains("legacy"), "{err}");
        assert!(SortColumn::new(&s, ColumnOrder::UNKNOWN, 0, false, false).is_err());

        // Deprecated min/max fields on a string column.
        let order = ColumnOrder::TYPE_DEFINED_ORDER(SortOrder::UNSIGNED);
        let c = SortColumn::new(&s, order, 1, false, false).unwrap();
        let deprecated = Statistics::byte_array(
            Some(ByteArray::from("a")),
            Some(ByteArray::from("b")),
            None,
            Some(0),
            true,
        );
        assert_eq!(c.bounds(Some(&deprecated)), Err(StatsProblem::Legacy));
    }

    #[test]
    fn repeated_and_unordered_columns_are_refused() {
        let s = schema(vec![
            SchemaType::primitive_type_builder("r", Type::INT64)
                .with_repetition(Repetition::REPEATED)
                .build()
                .unwrap(),
            primitive("b", Type::BYTE_ARRAY).build().unwrap(),
        ]);
        let err = SortColumn::new(&s, ColumnOrder::UNDEFINED, 0, false, false).unwrap_err();
        assert!(err.contains("repeated"), "{err}");
        // A plain byte array under a signed (legacy) order has no usable order.
        assert!(
            SortColumn::new(
                &s,
                ColumnOrder::TYPE_DEFINED_ORDER(SortOrder::SIGNED),
                1,
                false,
                false
            )
            .is_err()
        );
    }

    #[test]
    fn timestamps_render_at_their_precision() {
        let ts = |unit, utc| {
            column(
                primitive("t", Type::INT64)
                    .with_logical_type(Some(LogicalType::timestamp(utc, unit)))
                    .build()
                    .unwrap(),
            )
        };
        let micros = 1_656_633_603_123_456i128; // 2022-07-01T00:00:03.123456
        assert_eq!(
            ts(TimeUnit::MICROS, false).render(&SortValue::Int(micros)),
            RenderedValue::Text("2022-07-01T00:00:03.123456".into())
        );
        assert_eq!(
            ts(TimeUnit::MILLIS, true).render(&SortValue::Int(micros / 1000)),
            RenderedValue::Text("2022-07-01T00:00:03.123Z".into())
        );
        assert_eq!(
            ts(TimeUnit::NANOS, false).render(&SortValue::Int(-1)),
            RenderedValue::Text("1969-12-31T23:59:59.999999999".into())
        );
        let date = column(
            primitive("d", Type::INT32)
                .with_logical_type(Some(LogicalType::Date))
                .build()
                .unwrap(),
        );
        assert_eq!(
            date.render(&SortValue::Int(19_174)),
            RenderedValue::Text("2022-07-01".into())
        );
        assert_eq!(
            date.render(&SortValue::Int(-719_529)),
            RenderedValue::Text("-0001-12-31".into())
        );
        let time = column(
            primitive("t", Type::INT32)
                .with_logical_type(Some(LogicalType::time(false, TimeUnit::MILLIS)))
                .build()
                .unwrap(),
        );
        assert_eq!(
            time.render(&SortValue::Int(3_723_004)),
            RenderedValue::Text("01:02:03.004".into())
        );
    }

    #[test]
    fn other_values_render_sensibly() {
        let int = column(primitive("i", Type::INT64).build().unwrap());
        assert_eq!(int.render(&SortValue::Int(-7)), RenderedValue::Integer(-7));
        let flag = column(primitive("b", Type::BOOLEAN).build().unwrap());
        assert_eq!(flag.render(&SortValue::Int(1)), RenderedValue::Bool(true));
        let float = column(primitive("f", Type::FLOAT).build().unwrap());
        assert_eq!(
            float.render(&SortValue::Float(f64::from(0.1f32))),
            RenderedValue::Float(0.1)
        );
        let bin = column(primitive("x", Type::BYTE_ARRAY).build().unwrap());
        assert_eq!(
            bin.render(&SortValue::Bytes(vec![0, 0xab])),
            RenderedValue::Text("0x00ab".into())
        );
        let uuid = column(
            primitive("u", Type::FIXED_LEN_BYTE_ARRAY)
                .with_length(16)
                .with_logical_type(Some(LogicalType::Uuid))
                .build()
                .unwrap(),
        );
        assert_eq!(
            uuid.render(&SortValue::Bytes((0..16).collect())),
            RenderedValue::Text("00010203-0405-0607-0809-0a0b0c0d0e0f".into())
        );
    }

    #[test]
    fn decimals_render_with_their_scale() {
        assert_eq!(format_decimal(12345, 2), "123.45");
        assert_eq!(format_decimal(-5, 3), "-0.005");
        assert_eq!(format_decimal(0, 2), "0.00");
        assert_eq!(format_decimal(12, 0), "12");
        assert_eq!(format_decimal(12, -2), "1200");
        assert_eq!(format_decimal(0, -2), "0");
    }

    #[test]
    fn civil_dates_round_trip_known_days() {
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(civil_from_days(-1), (1969, 12, 31));
        assert_eq!(civil_from_days(11_016), (2000, 2, 29));
        assert_eq!(civil_from_days(19_174), (2022, 7, 1));
    }

    #[test]
    fn orders_describe_and_declare_their_columns() {
        let s = schema(vec![
            primitive("ts", Type::INT64).build().unwrap(),
            primitive("id", Type::INT64).build().unwrap(),
        ]);
        let order = OrderInForce::new(
            vec![
                SortColumn::new(&s, ColumnOrder::UNDEFINED, 0, false, false).unwrap(),
                SortColumn::new(&s, ColumnOrder::UNDEFINED, 1, true, true).unwrap(),
            ],
            OrderSource::Override,
        );
        assert_eq!(order.to_string(), "ts, id DESC");
        assert_eq!(order.paths(), ["ts", "id"]);
        assert_eq!(
            order.sorting_columns(),
            vec![
                SortingColumn {
                    column_idx: 0,
                    descending: false,
                    nulls_first: false
                },
                SortingColumn {
                    column_idx: 1,
                    descending: true,
                    nulls_first: true
                },
            ]
        );
    }
}
