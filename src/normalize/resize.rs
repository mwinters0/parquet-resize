//! Row-group resizing's pieces (`docs/spec.md`, "Re-encoding" and "Metadata"): where a resize
//! run's rows are cut into row groups, and how big the bloom filters of the row groups are.
//!
//! **The size measure.** A row's size is measured from its decoded values, the same whatever
//! batch it arrives in: one byte, plus, for each non-null leaf value, its size in Parquet's plain
//! encoding (its physical type's width, a boolean counted as one byte, or a byte array's length
//! plus 4) ([`RowSizer`]). The footer estimates the same sum for a whole source row group
//! ([`crate::footers::RowGroupSummary::plain_bytes`]), and the rows of a source row group are
//! scaled so that, if the estimate is exact, they add up to its `total_byte_size`
//! ([`Scale`]). Sizes are then in the units the bounds are in, and exact integers.
//!
//! **The cut rule** ([`Cutter`]): the run's `total_byte_size`, `U`, is to be cut into the `n`
//! row groups the plan expects, each aiming at `U / n`. Before each row (but the run's first),
//! with `acc` the open row group's size, `x` the row's, and `done` the size of every row before
//! it, the row group is cut there if the boundary is eligible and either
//! - `acc + x/2 ≥ U/n` (the boundary nearest the aim), unless what is left, `U − done`, is above
//!   nothing and below half an aim, in which case the rest joins this row group; or
//! - `acc + x > --row-group-max` and `acc ≥ --row-group-min`: the row would take the row group
//!   over the maximum, and what is cut off is within the bounds.
//!
//! With an order in force, a boundary is eligible only where the first sort column strictly
//! increases ([`SortKeys`]); where the rule wants a cut at a tie, the row group goes on to the
//! next eligible boundary, and may end over the maximum. Every decision depends only on the
//! rows' values and sizes in order, never on where batches end or on the thread count.

use std::borrow::Cow;
use std::cmp::Ordering;
use std::fs::File;
use std::os::unix::fs::FileExt;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Date64Type, Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type,
    DurationMicrosecondType, DurationMillisecondType, DurationNanosecondType, DurationSecondType,
    Float16Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type,
    Time32MillisecondType, Time32SecondType, Time64MicrosecondType, Time64NanosecondType,
    TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_buffer::i256;
use arrow_schema::{DataType, Fields, TimeUnit};
use parquet::basic::Type as PhysicalType;
use parquet::schema::types::SchemaDescriptor;

use crate::footers::plain_width;
use crate::sort::SortColumn;
use crate::thrift::{Cursor, I32, ThriftError};

/// How a node of a column's type is sized.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    /// The `Null` type: nothing.
    Null,
    /// A leaf of a fixed-width physical type, of this width.
    Fixed(u64),
    /// A byte-array leaf: its length plus 4.
    Bytes,
    /// Lists, list views and maps: their elements.
    List,
    /// Fixed-size lists: their elements.
    FixedList,
    /// The fields of the valid rows.
    Struct,
}

#[derive(Debug, Clone)]
struct Node {
    kind: Kind,
    children: Vec<Node>,
}

/// Measures rows by their plain-encoded size (see the module documentation).
#[derive(Debug, Clone)]
pub struct RowSizer {
    columns: Vec<Node>,
}

impl RowSizer {
    /// A sizer for batches with these top-level `fields`, whose leaves are `schema`'s leaf
    /// columns in order. Fails if the two don't have the same leaves.
    pub fn new(fields: &Fields, schema: &SchemaDescriptor) -> Result<Self, String> {
        let mut leaf = 0;
        let columns = fields
            .iter()
            .map(|f| node(f.data_type(), schema, &mut leaf))
            .collect::<Result<Vec<_>, _>>()?;
        if leaf != schema.num_columns() {
            return Err(format!(
                "the Arrow schema has {leaf} leaves, and the Parquet schema {}",
                schema.num_columns()
            ));
        }
        Ok(RowSizer { columns })
    }

    /// Each row's size: one byte plus its values' plain-encoded sizes.
    pub fn sizes(&self, batch: &RecordBatch) -> Vec<u64> {
        let mut out = vec![1u64; batch.num_rows()];
        for (node, column) in self.columns.iter().zip(batch.columns()) {
            for (o, s) in out.iter_mut().zip(sizes(node, column.as_ref())) {
                *o = o.saturating_add(s);
            }
        }
        out
    }
}

fn node(t: &DataType, schema: &SchemaDescriptor, leaf: &mut usize) -> Result<Node, String> {
    let parent = |kind, children| Node { kind, children };
    Ok(match t {
        DataType::Struct(fields) => parent(
            Kind::Struct,
            fields
                .iter()
                .map(|f| node(f.data_type(), schema, leaf))
                .collect::<Result<_, _>>()?,
        ),
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::Map(f, _) => parent(Kind::List, vec![node(f.data_type(), schema, leaf)?]),
        DataType::FixedSizeList(f, _) => {
            parent(Kind::FixedList, vec![node(f.data_type(), schema, leaf)?])
        }
        DataType::Null => {
            // A null column is still a leaf of the Parquet schema.
            *leaf += 1;
            parent(Kind::Null, Vec::new())
        }
        _ => {
            if *leaf >= schema.num_columns() {
                return Err("the Arrow schema has more leaves than the Parquet schema".into());
            }
            let column = schema.column(*leaf);
            *leaf += 1;
            let kind = match column.physical_type() {
                PhysicalType::BYTE_ARRAY => Kind::Bytes,
                p => Kind::Fixed(plain_width(p, column.type_length())),
            };
            parent(kind, Vec::new())
        }
    })
}

/// The size of each element of `array` under `node` (0 for a null).
fn sizes(node: &Node, array: &dyn Array) -> Vec<u64> {
    let n = array.len();
    if let Some(dict) = array.as_any_dictionary_opt() {
        let values = sizes(node, dict.values().as_ref());
        let keys = dict.normalized_keys();
        let key_array = dict.keys();
        return (0..n)
            .map(|i| {
                if key_array.is_valid(i) {
                    values.get(keys[i]).copied().unwrap_or(0)
                } else {
                    0
                }
            })
            .collect();
    }
    let valid = |i: usize| array.is_valid(i);
    match node.kind {
        Kind::Null => vec![0; n],
        Kind::Fixed(w) => (0..n).map(|i| if valid(i) { w } else { 0 }).collect(),
        Kind::Bytes => {
            let lengths = byte_lengths(array);
            (0..n)
                .map(|i| if valid(i) { lengths[i] + 4 } else { 0 })
                .collect()
        }
        Kind::Struct => {
            let a = array.as_struct();
            let mut out = vec![0u64; n];
            for (child, column) in node.children.iter().zip(a.columns()) {
                for (i, s) in sizes(child, column.as_ref()).into_iter().enumerate() {
                    out[i] = out[i].saturating_add(s);
                }
            }
            for (i, o) in out.iter_mut().enumerate() {
                if !valid(i) {
                    *o = 0;
                }
            }
            out
        }
        Kind::FixedList => {
            let a = array.as_fixed_size_list();
            let size = usize::try_from(a.value_length()).unwrap_or(0);
            let from = if n == 0 { 0 } else { a.value_offset_at(0) };
            let child = sizes(&node.children[0], a.values().slice(from, n * size).as_ref());
            (0..n)
                .map(|i| {
                    if valid(i) {
                        child[i * size..(i + 1) * size].iter().sum()
                    } else {
                        0
                    }
                })
                .collect()
        }
        Kind::List => {
            // Each element's range of child values.
            let (ranges, values): (Vec<(usize, usize)>, &ArrayRef) = match array.data_type() {
                DataType::List(_) => {
                    let a = array.as_list::<i32>();
                    let o = a.value_offsets();
                    (pairs(o.iter().map(|&x| x as usize)), a.values())
                }
                DataType::LargeList(_) => {
                    let a = array.as_list::<i64>();
                    let o = a.value_offsets();
                    (pairs(o.iter().map(|&x| x as usize)), a.values())
                }
                DataType::Map(_, _) => {
                    let a = array.as_map();
                    let o = a.value_offsets();
                    let ranges = pairs(o.iter().map(|&x| x as usize));
                    let entries = sizes(&node.children[0], a.entries());
                    return sum_ranges(&ranges, &entries, valid);
                }
                DataType::ListView(_) => {
                    let a = array.as_list_view::<i32>();
                    let ranges = (0..n)
                        .map(|i| {
                            let from = a.value_offset(i) as usize;
                            (from, from + a.value_size(i) as usize)
                        })
                        .collect();
                    (ranges, a.values())
                }
                DataType::LargeListView(_) => {
                    let a = array.as_list_view::<i64>();
                    let ranges = (0..n)
                        .map(|i| {
                            let from = a.value_offset(i) as usize;
                            (from, from + a.value_size(i) as usize)
                        })
                        .collect();
                    (ranges, a.values())
                }
                t => unreachable!("a list node is given {t}"),
            };
            let child = sizes(&node.children[0], values.as_ref());
            sum_ranges(&ranges, &child, valid)
        }
    }
}

/// Consecutive offsets as ranges.
fn pairs(offsets: impl Iterator<Item = usize>) -> Vec<(usize, usize)> {
    let o: Vec<usize> = offsets.collect();
    o.windows(2).map(|w| (w[0], w[1])).collect()
}

/// Per element, the sum of `child` over its range, or 0 where it is null.
fn sum_ranges(ranges: &[(usize, usize)], child: &[u64], valid: impl Fn(usize) -> bool) -> Vec<u64> {
    ranges
        .iter()
        .enumerate()
        .map(|(i, &(s, e))| {
            if valid(i) && s < e {
                child[s..e].iter().fold(0u64, |a, &b| a.saturating_add(b))
            } else {
                0
            }
        })
        .collect()
}

/// The byte length of each value of a string or binary array (or the Arrow width of another
/// type's values, which a byte-array column may decode to, e.g. a decimal).
fn byte_lengths(array: &dyn Array) -> Vec<u64> {
    fn offsets<O: Copy + TryInto<u64>>(o: &[O]) -> Vec<u64> {
        o.windows(2)
            .map(|w| {
                let (a, b) = (w[0].try_into().unwrap_or(0), w[1].try_into().unwrap_or(0));
                b.saturating_sub(a)
            })
            .collect()
    }
    let n = array.len();
    match array.data_type() {
        DataType::Utf8 => offsets(array.as_string::<i32>().value_offsets()),
        DataType::LargeUtf8 => offsets(array.as_string::<i64>().value_offsets()),
        DataType::Binary => offsets(array.as_binary::<i32>().value_offsets()),
        DataType::LargeBinary => offsets(array.as_binary::<i64>().value_offsets()),
        DataType::Utf8View => array
            .as_string_view()
            .views()
            .iter()
            .map(|&v| u64::from(v as u32))
            .collect(),
        DataType::BinaryView => array
            .as_binary_view()
            .views()
            .iter()
            .map(|&v| u64::from(v as u32))
            .collect(),
        DataType::FixedSizeBinary(w) => vec![u64::try_from(*w).unwrap_or(0); n],
        t => vec![t.primitive_width().unwrap_or(0) as u64; n],
    }
}

/// Scales one source row group's row sizes so that they add up to its `total_byte_size` when
/// the footer's estimate of their plain size is exact: the rows through row `k` are given
/// `⌊P(k) · U / E⌋`, with `P(k)` their measured sizes summed, `U` the row group's
/// `total_byte_size` and `E` the footer's estimate. Exact integers, so the same rows always get
/// the same sizes.
#[derive(Debug, Clone)]
pub struct Scale {
    uncompressed: u128,
    estimate: u128,
    measured: u128,
    given: u128,
}

impl Scale {
    /// A source row group of `uncompressed` bytes whose rows' plain size its footer estimates at
    /// `estimate`.
    pub fn new(uncompressed: u64, estimate: u64) -> Self {
        Scale {
            uncompressed: uncompressed.into(),
            estimate: u128::from(estimate.max(1)),
            measured: 0,
            given: 0,
        }
    }

    /// The scaled size of the next row, measured at `size`.
    pub fn next(&mut self, size: u64) -> u64 {
        self.measured = self.measured.saturating_add(size.into());
        let total = self.measured.saturating_mul(self.uncompressed) / self.estimate;
        let row = total.saturating_sub(self.given);
        self.given = total;
        u64::try_from(row).unwrap_or(u64::MAX)
    }
}

/// The cut rule (see the module documentation), fed one row at a time.
#[derive(Debug, Clone)]
pub struct Cutter {
    /// The row groups planned, `n`.
    count: u128,
    /// The run's `total_byte_size`, `U`.
    total: u128,
    min: u128,
    max: u128,
    /// The size of every row so far.
    done: u128,
    /// The open row group's size and rows.
    size: u128,
    rows: u64,
    /// Whether the rule wanted a cut in the open row group at a boundary that wasn't eligible.
    held: bool,
}

impl Cutter {
    /// A run of `total` bytes (its row groups' `total_byte_size`), planned as `count` row
    /// groups, with the row-group bounds `min` and `max`.
    pub fn new(total: u64, count: u64, min: u64, max: u64) -> Self {
        Cutter {
            count: u128::from(count.max(1)),
            total: total.into(),
            min: min.into(),
            max: max.into(),
            done: 0,
            size: 0,
            rows: 0,
            held: false,
        }
    }

    /// Feeds the next row, of `size`, given whether the boundary before it is `eligible`.
    /// Returns `Some(held)` if the open row group ends before it (the row then begins a new
    /// one), `held` saying whether a tie kept that row group open past where the rule first
    /// wanted it cut; `None` if the row joins the open row group.
    pub fn row(&mut self, size: u64, eligible: bool) -> Option<bool> {
        let x = u128::from(size);
        let mut cut = None;
        if self.rows > 0 {
            let aimed = (2 * self.size + x).saturating_mul(self.count) >= 2 * self.total;
            let rest = self.total.saturating_sub(self.done);
            let absorb = rest > 0 && (2 * rest).saturating_mul(self.count) < self.total;
            let over = self.size + x > self.max && self.size >= self.min;
            let want = (aimed && !absorb) || over;
            if want && eligible {
                cut = Some(self.held);
                self.size = 0;
                self.rows = 0;
                self.held = false;
            } else if want {
                self.held = true;
            }
        }
        self.size += x;
        self.rows += 1;
        self.done += x;
        cut
    }

    /// Whether a tie has kept the open row group open past where the rule first wanted it cut.
    pub fn held(&self) -> bool {
        self.held
    }
}

/// A sort value, as the first sort column's Arrow values compare.
#[derive(Debug, Clone, PartialEq)]
pub enum Key<'a> {
    /// Integers of every width and signedness, booleans, dates, times, timestamps, durations
    /// and decimals of up to 128 bits.
    Int(i128),
    Wide(i256),
    /// Floats compare numerically: `-0.0` equals `+0.0`.
    Float(f64),
    /// Strings and binaries, as unsigned bytes.
    Bytes(Cow<'a, [u8]>),
}

impl Key<'_> {
    /// The key, owning its bytes.
    pub fn into_owned(self) -> Key<'static> {
        match self {
            Key::Int(v) => Key::Int(v),
            Key::Wide(v) => Key::Wide(v),
            Key::Float(v) => Key::Float(v),
            Key::Bytes(b) => Key::Bytes(Cow::Owned(b.into_owned())),
        }
    }

    fn compare(&self, other: &Key) -> Option<Ordering> {
        match (self, other) {
            (Key::Int(a), Key::Int(b)) => Some(a.cmp(b)),
            (Key::Wide(a), Key::Wide(b)) => Some(a.cmp(b)),
            (Key::Float(a), Key::Float(b)) => a.partial_cmp(b),
            (Key::Bytes(a), Key::Bytes(b)) => Some(a.as_ref().cmp(b.as_ref())),
            _ => None,
        }
    }
}

/// The first sort column of decoded batches, and how its values compare: in its type's order
/// (unsigned integers unsigned, strings and binaries as unsigned bytes, decimals signed, floats
/// numerically) and declared direction, as its statistics compare ([`crate::sort`]).
#[derive(Debug, Clone)]
pub struct SortKeys {
    /// The top-level column, then the struct fields down to the leaf.
    path: Vec<usize>,
    descending: bool,
}

impl SortKeys {
    /// The keys of `column`, leaf `column.leaf()` of batches with top-level `fields`. Fails if
    /// its Arrow type has no order here.
    pub fn new(column: &SortColumn, fields: &Fields) -> Result<Self, String> {
        let mut leaf = 0;
        let mut path = Vec::new();
        for (i, f) in fields.iter().enumerate() {
            path.push(i);
            if let Some(t) = find_leaf(f.data_type(), column.leaf(), &mut leaf, &mut path) {
                if !comparable(t) {
                    return Err(format!(
                        "sort column `{}` decodes to Arrow type {t}, which has no order here",
                        column.path()
                    ));
                }
                return Ok(SortKeys {
                    path,
                    descending: column.descending(),
                });
            }
            path.pop();
        }
        Err(format!(
            "sort column `{}` is not a leaf of the decoded batches",
            column.path()
        ))
    }

    /// The column in `batch`.
    pub fn column(&self, batch: &RecordBatch) -> KeyColumn {
        let mut array = batch.column(self.path[0]).clone();
        for &i in &self.path[1..] {
            array = array.as_struct().column(i).clone();
        }
        match array.as_any_dictionary_opt() {
            Some(dict) => KeyColumn::Dictionary {
                keys: dict.normalized_keys(),
                values: dict.values().clone(),
            },
            None => KeyColumn::Plain(array),
        }
    }

    /// Compares `a` and `b` in the declared direction: `Less` means `a` comes first. `None` if
    /// they don't compare (a NaN).
    pub fn compare(&self, a: &Key, b: &Key) -> Option<Ordering> {
        let ord = a.compare(b)?;
        Some(if self.descending { ord.reverse() } else { ord })
    }

    /// Compares the row before a boundary, `a`, with the row after it, `b`, as the row groups'
    /// statistics will: like [`Self::compare`], but byte strings that first differ at byte
    /// [`DISTINCT_PREFIX`] or later are `Equal`, since the writer truncates their statistics
    /// (to 64 bytes, rounding a maximum up), which could then tie.
    pub fn boundary(&self, a: &Key, b: &Key) -> Option<Ordering> {
        let ord = self.compare(a, b)?;
        if let (Key::Bytes(x), Key::Bytes(y)) = (a, b) {
            let differ = x.iter().zip(y.iter()).take_while(|(p, q)| p == q).count();
            if ord != Ordering::Equal && differ >= DISTINCT_PREFIX {
                return Some(if ord == Ordering::Less {
                    Ordering::Equal
                } else {
                    ord
                });
            }
        }
        Some(ord)
    }
}

/// Byte strings must differ within this many leading bytes for a boundary between them to be
/// eligible: arrow-rs truncates byte-array statistics to 64 bytes
/// (`DEFAULT_STATISTICS_TRUNCATE_LENGTH`), at a character boundary for strings (up to 3 bytes
/// fewer), and increments a truncated maximum's last character (up to 4 bytes). A difference
/// before byte 56 survives all of that.
pub const DISTINCT_PREFIX: usize = 56;

/// The first sort column of one batch.
#[derive(Debug, Clone)]
pub enum KeyColumn {
    Plain(ArrayRef),
    /// A dictionary, with its keys as indices into its values.
    Dictionary {
        keys: Vec<usize>,
        values: ArrayRef,
    },
}

impl KeyColumn {
    /// The key of row `i`.
    pub fn key(&self, i: usize) -> Key<'_> {
        match self {
            KeyColumn::Plain(a) => key(a.as_ref(), i),
            KeyColumn::Dictionary { keys, values } => key(values.as_ref(), keys[i]),
        }
    }
}

/// Finds leaf `target` (counting leaves from `*leaf`) under type `t`, through structs only,
/// pushing the field indices onto `path`. Returns its type.
fn find_leaf<'a>(
    t: &'a DataType,
    target: usize,
    leaf: &mut usize,
    path: &mut Vec<usize>,
) -> Option<&'a DataType> {
    match t {
        DataType::Struct(fields) => {
            for (i, f) in fields.iter().enumerate() {
                path.push(i);
                if let Some(found) = find_leaf(f.data_type(), target, leaf, path) {
                    return Some(found);
                }
                path.pop();
            }
            None
        }
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::FixedSizeList(f, _)
        | DataType::Map(f, _) => {
            // A repeated field is never a sort column: count its leaves and move on.
            *leaf += count_leaves(f.data_type());
            None
        }
        _ => {
            let here = *leaf;
            *leaf += 1;
            (here == target).then_some(t)
        }
    }
}

fn count_leaves(t: &DataType) -> usize {
    match t {
        DataType::Struct(fields) => fields.iter().map(|f| count_leaves(f.data_type())).sum(),
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::FixedSizeList(f, _)
        | DataType::Map(f, _) => count_leaves(f.data_type()),
        _ => 1,
    }
}

/// Whether [`key`] orders values of type `t`.
fn comparable(t: &DataType) -> bool {
    use DataType::*;
    match t {
        Dictionary(_, values) => comparable(values),
        Boolean
        | Int8
        | Int16
        | Int32
        | Int64
        | UInt8
        | UInt16
        | UInt32
        | UInt64
        | Float16
        | Float32
        | Float64
        | Date32
        | Date64
        | Time32(_)
        | Time64(_)
        | Timestamp(_, _)
        | Duration(_)
        | Decimal32(_, _)
        | Decimal64(_, _)
        | Decimal128(_, _)
        | Decimal256(_, _)
        | Utf8
        | LargeUtf8
        | Utf8View
        | Binary
        | LargeBinary
        | BinaryView
        | FixedSizeBinary(_) => true,
        _ => false,
    }
}

/// The key of row `i` of `array`, a non-null value of a type [`comparable`] accepts.
pub fn key(array: &dyn Array, i: usize) -> Key<'_> {
    use DataType::*;
    macro_rules! int {
        ($t:ty) => {
            Key::Int(i128::from(array.as_primitive::<$t>().value(i)))
        };
    }
    match array.data_type() {
        Dictionary(_, _) => {
            let dict = array.as_any_dictionary();
            let k = dict.normalized_keys()[i];
            key(dict.values().as_ref(), k).into_owned()
        }
        Boolean => Key::Int(i128::from(array.as_boolean().value(i))),
        Int8 => int!(Int8Type),
        Int16 => int!(Int16Type),
        Int32 => int!(Int32Type),
        Int64 => int!(Int64Type),
        UInt8 => int!(UInt8Type),
        UInt16 => int!(UInt16Type),
        UInt32 => int!(UInt32Type),
        UInt64 => int!(UInt64Type),
        Date32 => int!(Date32Type),
        Date64 => int!(Date64Type),
        Time32(TimeUnit::Second) => int!(Time32SecondType),
        Time32(_) => int!(Time32MillisecondType),
        Time64(TimeUnit::Microsecond) => int!(Time64MicrosecondType),
        Time64(_) => int!(Time64NanosecondType),
        Timestamp(TimeUnit::Second, _) => int!(TimestampSecondType),
        Timestamp(TimeUnit::Millisecond, _) => int!(TimestampMillisecondType),
        Timestamp(TimeUnit::Microsecond, _) => int!(TimestampMicrosecondType),
        Timestamp(TimeUnit::Nanosecond, _) => int!(TimestampNanosecondType),
        Duration(TimeUnit::Second) => int!(DurationSecondType),
        Duration(TimeUnit::Millisecond) => int!(DurationMillisecondType),
        Duration(TimeUnit::Microsecond) => int!(DurationMicrosecondType),
        Duration(TimeUnit::Nanosecond) => int!(DurationNanosecondType),
        Decimal32(_, _) => int!(Decimal32Type),
        Decimal64(_, _) => int!(Decimal64Type),
        Decimal128(_, _) => Key::Int(array.as_primitive::<Decimal128Type>().value(i)),
        Decimal256(_, _) => Key::Wide(array.as_primitive::<Decimal256Type>().value(i)),
        Float16 => Key::Float(array.as_primitive::<Float16Type>().value(i).to_f64()),
        Float32 => Key::Float(f64::from(array.as_primitive::<Float32Type>().value(i))),
        Float64 => Key::Float(array.as_primitive::<Float64Type>().value(i)),
        Utf8 => Key::Bytes(Cow::Borrowed(array.as_string::<i32>().value(i).as_bytes())),
        LargeUtf8 => Key::Bytes(Cow::Borrowed(array.as_string::<i64>().value(i).as_bytes())),
        Utf8View => Key::Bytes(Cow::Borrowed(array.as_string_view().value(i).as_bytes())),
        Binary => Key::Bytes(Cow::Borrowed(array.as_binary::<i32>().value(i))),
        LargeBinary => Key::Bytes(Cow::Borrowed(array.as_binary::<i64>().value(i))),
        BinaryView => Key::Bytes(Cow::Borrowed(array.as_binary_view().value(i))),
        FixedSizeBinary(_) => Key::Bytes(Cow::Borrowed(array.as_fixed_size_binary().value(i))),
        t => unreachable!("sort keys of type {t} are refused up front"),
    }
}

/// The smallest and largest bloom filter bitset arrow-rs writes, in bytes.
pub const BITSET_MIN: usize = 32;
pub const BITSET_MAX: usize = 128 << 20;

/// arrow-rs's bitset size for a request of `bytes`: clamped to [`BITSET_MIN`, `BITSET_MAX`],
/// then rounded up to a power of two (`Sbbf::new_with_num_of_bytes`).
pub fn bitset_bytes(bytes: u128) -> usize {
    let clamped = bytes.clamp(BITSET_MIN as u128, BITSET_MAX as u128) as usize;
    clamped.next_power_of_two()
}

/// arrow-rs's bitset size for `ndv` distinct values at false-positive probability `fpp`
/// (`Sbbf::new_with_ndv_fpp`): `−8·ndv / ln(1 − fpp^(1/8))` bits, as bytes, then
/// [`bitset_bytes`]. The same floating-point steps as arrow-rs, so the same result.
pub fn ndv_fpp_bytes(ndv: u64, fpp: f64) -> usize {
    let num_bits = -8.0 * ndv as f64 / (1.0 - fpp.powf(1.0 / 8.0)).ln();
    bitset_bytes((num_bits as usize / 8) as u128)
}

/// The smallest `ndv` for which arrow-rs sizes a filter at `fpp` to at least `bytes` (a power
/// of two arrow-rs can write), so that a writer given it starts its filter at `bytes`.
pub fn ndv_for_bytes(bytes: usize, fpp: f64) -> u64 {
    let (mut lo, mut hi) = (1u64, 1u64 << 40);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if ndv_fpp_bytes(mid, fpp) >= bytes {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }
    lo
}

/// Why a bloom filter's header couldn't be read.
#[derive(Debug)]
pub enum BloomError {
    /// Reading the file failed (exit 5).
    Io(std::io::Error),
    /// The header is corrupt (exit 3); says why.
    Corrupt(String),
}

/// The bitset size of the bloom filter whose header starts at `offset` in `file`: the
/// `BloomFilterHeader`'s `numBytes` (field 1). Reads the header only.
pub fn bitset_bytes_at(file: &File, offset: u64, file_len: u64) -> Result<u64, BloomError> {
    let len = file_len.saturating_sub(offset).min(256) as usize;
    let mut buf = vec![0u8; len];
    file.read_exact_at(&mut buf, offset)
        .map_err(BloomError::Io)?;
    let corrupt = |e: ThriftError| {
        BloomError::Corrupt(format!(
            "the bloom filter header at offset {offset} is corrupt: {e}"
        ))
    };
    let mut c = Cursor::new(&buf);
    let mut last = 0;
    while let Some((id, ty)) = c.field_header(&mut last).map_err(corrupt)? {
        if (id, ty) == (1, I32) {
            let n = c.i32().map_err(corrupt)?;
            return u64::try_from(n)
                .ok()
                .filter(|&n| n > 0)
                .ok_or_else(|| BloomError::Corrupt(format!("its bitset is {n} bytes")));
        }
        c.skip(ty, 1).map_err(corrupt)?;
    }
    Err(BloomError::Corrupt(format!(
        "the bloom filter header at offset {offset} has no size"
    )))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::builder::{ListBuilder, StringBuilder};
    use arrow_array::{Int32Array, Int64Array, StringArray, StringViewArray, StructArray};
    use arrow_schema::{Field, Schema};
    use parquet::arrow::ArrowSchemaConverter;
    use parquet::bloom_filter::Sbbf;

    use super::*;

    #[test]
    fn rows_are_sized_by_their_plain_encoding() {
        let tags_item = Arc::new(Field::new("element", DataType::Utf8, true));
        let meta = Fields::from(vec![Field::new("n", DataType::Int32, true)]);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("s", DataType::Utf8View, true),
            Field::new("tags", DataType::List(tags_item.clone()), true),
            Field::new("meta", DataType::Struct(meta.clone()), true),
        ]));
        let mut tags = ListBuilder::new(StringBuilder::new()).with_field(tags_item);
        tags.values().append_value("ab");
        tags.values().append_null();
        tags.append(true);
        tags.append(false);
        tags.values().append_value("abcd");
        tags.append(true);
        let meta = StructArray::new(
            meta,
            vec![Arc::new(Int32Array::from(vec![Some(1), Some(2), None]))],
            Some(vec![true, false, true].into()),
        );
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringViewArray::from(vec![Some("hello"), None, Some("")])),
                Arc::new(tags.finish()),
                Arc::new(meta),
            ],
        )
        .unwrap();
        let parquet = ArrowSchemaConverter::new().convert(&schema).unwrap();
        let sizer = RowSizer::new(schema.fields(), &parquet).unwrap();
        // 1 + id 8 + "hello" 9 + ["ab", null] 6 + {1} 4
        // 1 + id 8 + null + null list + null struct
        // 1 + id 8 + "" 4 + ["abcd"] 8 + {null} 0
        assert_eq!(sizer.sizes(&batch), [28, 9, 21]);
        // A batch's rows are sized the same however it is sliced.
        let halves: Vec<u64> = [batch.slice(0, 1), batch.slice(1, 2)]
            .iter()
            .flat_map(|b| sizer.sizes(b))
            .collect();
        assert_eq!(halves, sizer.sizes(&batch));
        let strings = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, true)]));
        let b = RecordBatch::try_new(
            strings.clone(),
            vec![Arc::new(StringArray::from(vec![Some("xyz"), None]))],
        )
        .unwrap();
        let parquet = ArrowSchemaConverter::new().convert(&strings).unwrap();
        let sizer = RowSizer::new(strings.fields(), &parquet).unwrap();
        assert_eq!(sizer.sizes(&b), [8, 1]);
    }

    #[test]
    fn scaled_rows_add_up_to_the_row_group_and_ignore_batches() {
        let rows = [5u64, 1, 300, 7, 7, 0, 12];
        let mut s = Scale::new(1000, 332);
        let all: Vec<u64> = rows.iter().map(|&r| s.next(r)).collect();
        assert_eq!(all.iter().sum::<u64>(), 1000);
        assert_eq!(all[2], 921 - 18);
    }

    /// Cuts `sizes` with no ties, returning the row groups' sizes.
    fn cut(sizes: &[u64], count: u64, min: u64, max: u64) -> Vec<u64> {
        let total = sizes.iter().sum();
        let mut c = Cutter::new(total, count, min, max);
        let mut out = Vec::new();
        for &s in sizes {
            if c.row(s, true).is_some() {
                out.push(0);
            }
            if out.is_empty() {
                out.push(0);
            }
            *out.last_mut().unwrap() += s;
        }
        out
    }

    #[test]
    fn row_groups_come_out_near_the_aim_without_a_small_last_one() {
        // 1000 in rows of 30, aimed at 100: cuts at the nearest boundary, and the last 10
        // joins the row group before it.
        let sizes = vec![30; 33].into_iter().chain([10]).collect::<Vec<_>>();
        let groups = cut(&sizes, 10, 25, 200);
        assert_eq!(groups.iter().sum::<u64>(), 1000);
        assert!(
            groups.iter().all(|&g| (90..=130).contains(&g)),
            "{groups:?}"
        );
        // A large row that would take a row group over the maximum starts its own.
        let groups = cut(&[10, 10, 10, 10, 500, 10, 10], 2, 25, 200);
        assert_eq!(groups, [40, 500, 20]);
        // But not when what it leaves behind is below the minimum.
        let groups = cut(&[10, 500, 10, 10], 2, 25, 200);
        assert_eq!(groups, [510, 20]);
    }

    #[test]
    fn a_tie_holds_the_row_group_open() {
        let mut c = Cutter::new(100, 4, 1, 40);
        // 25 rows of 4: aim 25. Rows 6..20 tie.
        let mut sizes = Vec::new();
        let mut held = Vec::new();
        let mut current = 0;
        for r in 0..25 {
            let eligible = !(6..20).contains(&r);
            if let Some(h) = c.row(4, eligible) {
                sizes.push(current);
                held.push(h);
                current = 0;
            }
            current += 4;
        }
        sizes.push(current);
        held.push(c.held());
        assert_eq!(held, [true, false]);
        assert_eq!(sizes[0], 4 * 20, "{sizes:?}");
        assert_eq!(sizes.iter().sum::<u64>(), 100);
    }

    #[test]
    fn keys_compare_in_the_column_order() {
        let a = Int64Array::from(vec![-1, 2]);
        assert_eq!(key(&a, 0).compare(&key(&a, 1)), Some(Ordering::Less));
        let u = arrow_array::UInt64Array::from(vec![1, u64::MAX]);
        assert_eq!(key(&u, 0).compare(&key(&u, 1)), Some(Ordering::Less));
        let f = arrow_array::Float64Array::from(vec![-0.0, 0.0]);
        assert_eq!(key(&f, 0).compare(&key(&f, 1)), Some(Ordering::Equal));
        let s = StringViewArray::from(vec!["a", "ab", "é"]);
        assert_eq!(key(&s, 0).compare(&key(&s, 1)), Some(Ordering::Less));
        assert_eq!(key(&s, 2).compare(&key(&s, 1)), Some(Ordering::Greater));
        assert_eq!(key(&s, 1).into_owned(), key(&s, 1));
    }

    #[test]
    fn strings_differing_only_past_the_statistics_prefix_tie() {
        let column = |descending| SortKeys {
            path: vec![0],
            descending,
        };
        let long = |tail: &str| format!("{}{tail}", "p".repeat(60));
        let s = StringViewArray::from(vec![long("a"), long("b"), "a".to_owned(), "b".to_owned()]);
        let (a, b, c, d) = (key(&s, 0), key(&s, 1), key(&s, 2), key(&s, 3));
        let asc = column(false);
        assert_eq!(asc.compare(&a, &b), Some(Ordering::Less));
        assert_eq!(asc.boundary(&a, &b), Some(Ordering::Equal));
        assert_eq!(asc.boundary(&b, &a), Some(Ordering::Greater));
        assert_eq!(asc.boundary(&c, &d), Some(Ordering::Less));
        assert_eq!(column(true).boundary(&b, &a), Some(Ordering::Equal));
    }

    #[test]
    fn bitset_sizes_follow_arrow_rs() {
        for (ndv, fpp) in [(1, 0.05), (1000, 0.05), (1_000_000, 0.01), (12345, 1e-12)] {
            let built = Sbbf::new_with_ndv_fpp(ndv, fpp).unwrap();
            assert_eq!(
                ndv_fpp_bytes(ndv, fpp),
                built.num_blocks() * 32,
                "{ndv} {fpp}"
            );
        }
        for bytes in [32usize, 64, 4096, 1 << 20] {
            let ndv = ndv_for_bytes(bytes, 1e-12);
            assert_eq!(ndv_fpp_bytes(ndv, 1e-12), bytes);
            assert!(ndv == 1 || ndv_fpp_bytes(ndv - 1, 1e-12) < bytes);
        }
        assert_eq!(bitset_bytes(0), 32);
        assert_eq!(bitset_bytes(33), 64);
        assert_eq!(bitset_bytes(u128::MAX), BITSET_MAX);
    }
}
