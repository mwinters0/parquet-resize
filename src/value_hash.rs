//! The value hash that checks re-encoded data (`docs/spec.md`, "Verifying"): an order-sensitive
//! hash of decoded Arrow values and nulls, which pass 1 takes of a decode run's rows as it
//! decodes the input, and again as it decodes the staging file it wrote.
//!
//! **Canonical form.** Each top-level column is a tree of nodes that follows its type: a list,
//! large list, list view or map has one child (a map's is its entries struct), a fixed-size list
//! one, a struct one per field, and a dictionary is replaced by its value type (the values it
//! references are hashed, never its keys). Each node has three byte streams, each hashed with
//! xxh3 as it grows:
//! - **validity**: one byte per row the node is given, 1 if the value is valid, 0 if null;
//! - **sizes**: for each valid value of a variable-size type, its length as a little-endian
//!   `u64` (bytes for strings and binaries of any offset width or view layout, elements for
//!   lists);
//! - **data**: for each valid value of a leaf type, its bytes: fixed-width values (integers,
//!   floats, decimals, dates, times, timestamps, durations, intervals) in their little-endian
//!   Arrow layout (floats bit for bit), booleans one byte each (0 or 1), strings and binaries
//!   their bytes, fixed-size binaries their `w` bytes.
//!
//! A node is given rows in order: a top-level column all of its rows; a struct field the rows
//! where the struct is valid; a list's child the elements of its valid lists, in order. Values
//! under a null are never hashed, so what a reader leaves there doesn't matter.
//!
//! Each stream is a concatenation in row order, so it does not depend on where batches begin
//! or end, and the streams together determine every value and null: a changed value, a moved
//! null or a swapped pair of distinct rows changes them. The digest of a column is xxh3 over
//! its nodes in pre-order, each node's three streams as (hash, length) pairs; the digest of a
//! run is xxh3 over its row count and its columns' digests in schema order.

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, Fields};

use crate::hash::Hasher;

/// What a run of rows hashed to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ValueDigest {
    pub hash: u64,
    pub rows: u64,
}

/// The value hash of a sequence of record batches, one [`ColumnHash`] per top-level column, so
/// that columns can be hashed on different threads.
#[derive(Clone)]
pub struct ValueHash {
    pub columns: Vec<ColumnHash>,
    rows: u64,
}

impl ValueHash {
    /// A hash for batches with these top-level fields. Fails, naming the column, for a type
    /// the canonical form doesn't cover (unions and run-end encoded arrays, which the Parquet
    /// reader doesn't produce).
    pub fn new(fields: &Fields) -> Result<Self, String> {
        let columns = fields
            .iter()
            .map(|f| {
                Node::new(f.data_type())
                    .map(|node| ColumnHash { node })
                    .map_err(|why| format!("column `{}`: {why}", f.name()))
            })
            .collect::<Result<_, _>>()?;
        Ok(ValueHash { columns, rows: 0 })
    }

    /// Adds `batch`'s rows, after those already added.
    pub fn update(&mut self, batch: &RecordBatch) {
        for (column, array) in self.columns.iter_mut().zip(batch.columns()) {
            column.update(array);
        }
        self.add_rows(batch.num_rows());
    }

    /// Counts `rows` more rows, for a caller that updates the columns itself.
    pub fn add_rows(&mut self, rows: usize) {
        self.rows += rows as u64;
    }

    /// The digest of every row added so far.
    pub fn digest(&self) -> ValueDigest {
        let mut h = Hasher::new();
        h.update(&self.rows.to_le_bytes());
        for column in &self.columns {
            h.update(&column.digest().to_le_bytes());
        }
        ValueDigest {
            hash: h.digest().hash,
            rows: self.rows,
        }
    }
}

/// The value hash of one top-level column.
#[derive(Clone)]
pub struct ColumnHash {
    node: Node,
}

impl ColumnHash {
    /// Adds every row of `array`, after those already added.
    pub fn update(&mut self, array: &ArrayRef) {
        self.node.feed(array.as_ref(), 0, array.len());
    }

    fn digest(&self) -> u64 {
        let mut h = Hasher::new();
        self.node.digest_into(&mut h);
        h.digest().hash
    }
}

/// How a node's values are hashed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    /// The `Null` type: every row is null.
    Null,
    Boolean,
    /// A fixed-width primitive of this many bytes.
    Fixed(usize),
    /// Strings and binaries, with any offset width, or views.
    Bytes,
    /// Fixed-size binaries of this many bytes.
    FixedBytes(usize),
    /// Lists, large lists, list views and maps: one child.
    List,
    /// Fixed-size lists of this many elements: one child.
    FixedList(usize),
    /// One child per field.
    Struct,
}

#[derive(Clone)]
struct Node {
    kind: Kind,
    validity: Hasher,
    sizes: Hasher,
    data: Hasher,
    children: Vec<Node>,
}

/// Bytes of ones or zeros, fed in pieces of this size.
const RUN: usize = 4096;
static ONES: [u8; RUN] = [1; RUN];
static ZEROS: [u8; RUN] = [0; RUN];

fn repeat(h: &mut Hasher, bytes: &[u8; RUN], mut n: usize) {
    while n > 0 {
        let k = n.min(RUN);
        h.update(&bytes[..k]);
        n -= k;
    }
}

/// The runs of valid rows in `start..end`, as ranges of row indices.
fn valid_runs(nulls: Option<&NullBuffer>, start: usize, end: usize) -> Vec<(usize, usize)> {
    match nulls {
        None => {
            if start < end {
                vec![(start, end)]
            } else {
                Vec::new()
            }
        }
        Some(n) => n
            .inner()
            .slice(start, end - start)
            .set_slices()
            .map(|(s, e)| (start + s, start + e))
            .collect(),
    }
}

impl Node {
    fn new(data_type: &DataType) -> Result<Node, String> {
        let leaf = |kind| Node {
            kind,
            validity: Hasher::new(),
            sizes: Hasher::new(),
            data: Hasher::new(),
            children: Vec::new(),
        };
        let parent = |kind, children| Node {
            children,
            ..leaf(kind)
        };
        Ok(match data_type {
            DataType::Null => leaf(Kind::Null),
            DataType::Boolean => leaf(Kind::Boolean),
            DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView => leaf(Kind::Bytes),
            DataType::FixedSizeBinary(w) => leaf(Kind::FixedBytes(
                usize::try_from(*w).map_err(|_| "a negative fixed size")?,
            )),
            DataType::List(f)
            | DataType::LargeList(f)
            | DataType::ListView(f)
            | DataType::LargeListView(f)
            | DataType::Map(f, _) => parent(Kind::List, vec![Node::new(f.data_type())?]),
            DataType::FixedSizeList(f, n) => parent(
                Kind::FixedList(usize::try_from(*n).map_err(|_| "a negative list size")?),
                vec![Node::new(f.data_type())?],
            ),
            DataType::Struct(fields) => parent(
                Kind::Struct,
                fields
                    .iter()
                    .map(|f| Node::new(f.data_type()))
                    .collect::<Result<_, _>>()?,
            ),
            DataType::Dictionary(_, values) => Node::new(values)?,
            t => match t.primitive_width() {
                Some(w) => leaf(Kind::Fixed(w)),
                None => return Err(format!("the value hash doesn't cover type {t}")),
            },
        })
    }

    /// One null row.
    fn null_row(&mut self) {
        self.validity.update(&[0]);
    }

    /// Hashes rows `start..end` of `array`, whose type is this node's (or a dictionary of it).
    fn feed(&mut self, array: &dyn Array, start: usize, end: usize) {
        if start >= end {
            return;
        }
        if let Some(dict) = array.as_any_dictionary_opt() {
            let values = dict.values();
            if values.is_empty() {
                // No values: every key is null.
                (start..end).for_each(|_| self.null_row());
                return;
            }
            let keys = dict.normalized_keys();
            let key_array = dict.keys();
            for (i, &key) in keys.iter().enumerate().take(end).skip(start) {
                if key_array.is_null(i) {
                    self.null_row();
                } else {
                    self.feed(values.as_ref(), key, key + 1);
                }
            }
            return;
        }
        let n = end - start;
        if self.kind == Kind::Null {
            repeat(&mut self.validity, &ZEROS, n);
            return;
        }
        let nulls = array.nulls();
        let runs = valid_runs(nulls, start, end);
        match nulls {
            None => repeat(&mut self.validity, &ONES, n),
            Some(nb) => {
                let bytes: Vec<u8> = (start..end).map(|i| u8::from(nb.is_valid(i))).collect();
                self.validity.update(&bytes);
            }
        }
        match self.kind {
            Kind::Null => unreachable!("handled above"),
            Kind::Boolean => {
                let b = array.as_boolean();
                let mut bytes = Vec::with_capacity(n);
                for &(s, e) in &runs {
                    bytes.extend((s..e).map(|i| u8::from(b.value(i))));
                }
                self.data.update(&bytes);
            }
            Kind::Fixed(w) => {
                let data = array.to_data();
                let values = data.buffers()[0].as_slice();
                let base = data.offset();
                for &(s, e) in &runs {
                    self.data.update(&values[(base + s) * w..(base + e) * w]);
                }
            }
            Kind::FixedBytes(w) => {
                let a = array.as_fixed_size_binary();
                debug_assert_eq!(a.value_length() as usize, w);
                for &(s, e) in &runs {
                    (s..e).for_each(|i| self.data.update(a.value(i)));
                }
            }
            Kind::Bytes => self.feed_bytes(array, &runs),
            Kind::List => self.feed_list(array, &runs),
            Kind::FixedList(size) => {
                let a = array.as_fixed_size_list();
                let child = &mut self.children[0];
                for &(s, e) in &runs {
                    let from = a.value_offset_at(s);
                    child.feed(a.values().as_ref(), from, from + (e - s) * size);
                }
            }
            Kind::Struct => {
                let a = array.as_struct();
                for (child, column) in self.children.iter_mut().zip(a.columns()) {
                    for &(s, e) in &runs {
                        child.feed(column.as_ref(), s, e);
                    }
                }
            }
        }
    }

    /// Strings and binaries: each valid value's length into `sizes`, its bytes into `data`.
    fn feed_bytes(&mut self, array: &dyn Array, runs: &[(usize, usize)]) {
        fn offsets<O: Copy + TryInto<usize>>(
            node: &mut Node,
            offsets: &[O],
            values: &[u8],
            runs: &[(usize, usize)],
        ) {
            let at = |o: O| o.try_into().unwrap_or(0);
            let mut sizes = Vec::new();
            for &(s, e) in runs {
                for i in s..e {
                    let len = (at(offsets[i + 1]) - at(offsets[i])) as u64;
                    sizes.extend_from_slice(&len.to_le_bytes());
                }
                node.data.update(&values[at(offsets[s])..at(offsets[e])]);
            }
            node.sizes.update(&sizes);
        }
        fn views<'a>(node: &mut Node, runs: &[(usize, usize)], value: impl Fn(usize) -> &'a [u8]) {
            let mut sizes = Vec::new();
            for &(s, e) in runs {
                for i in s..e {
                    let v = value(i);
                    sizes.extend_from_slice(&(v.len() as u64).to_le_bytes());
                    node.data.update(v);
                }
            }
            node.sizes.update(&sizes);
        }
        match array.data_type() {
            DataType::Utf8View => {
                let a = array.as_string_view();
                views(self, runs, |i| a.value(i).as_bytes());
            }
            DataType::BinaryView => {
                let a = array.as_binary_view();
                views(self, runs, |i| a.value(i));
            }
            DataType::Utf8 => {
                let a = array.as_string::<i32>();
                offsets(self, a.value_offsets(), a.value_data(), runs);
            }
            DataType::LargeUtf8 => {
                let a = array.as_string::<i64>();
                offsets(self, a.value_offsets(), a.value_data(), runs);
            }
            DataType::Binary => {
                let a = array.as_binary::<i32>();
                offsets(self, a.value_offsets(), a.value_data(), runs);
            }
            DataType::LargeBinary => {
                let a = array.as_binary::<i64>();
                offsets(self, a.value_offsets(), a.value_data(), runs);
            }
            t => unreachable!("a bytes node is given {t}"),
        }
    }

    /// Lists, list views and maps: each valid list's length into `sizes`, its elements to the
    /// child.
    fn feed_list(&mut self, array: &dyn Array, runs: &[(usize, usize)]) {
        let mut sizes = Vec::new();
        let child = &mut self.children[0];
        let mut ranges = |offsets: &[usize], values: &dyn Array| {
            for &(s, e) in runs {
                for i in s..e {
                    sizes.extend_from_slice(&((offsets[i + 1] - offsets[i]) as u64).to_le_bytes());
                }
                child.feed(values, offsets[s], offsets[e]);
            }
        };
        match array.data_type() {
            DataType::List(_) => {
                let a = array.as_list::<i32>();
                let o: Vec<usize> = a.value_offsets().iter().map(|&x| x as usize).collect();
                ranges(&o, a.values().as_ref());
            }
            DataType::LargeList(_) => {
                let a = array.as_list::<i64>();
                let o: Vec<usize> = a.value_offsets().iter().map(|&x| x as usize).collect();
                ranges(&o, a.values().as_ref());
            }
            DataType::Map(_, _) => {
                let a = array.as_map();
                let o: Vec<usize> = a.value_offsets().iter().map(|&x| x as usize).collect();
                ranges(&o, a.entries());
            }
            DataType::ListView(_) => {
                let a = array.as_list_view::<i32>();
                for &(s, e) in runs {
                    for i in s..e {
                        let (from, len) = (a.value_offset(i) as usize, a.value_size(i) as usize);
                        sizes.extend_from_slice(&(len as u64).to_le_bytes());
                        child.feed(a.values().as_ref(), from, from + len);
                    }
                }
            }
            DataType::LargeListView(_) => {
                let a = array.as_list_view::<i64>();
                for &(s, e) in runs {
                    for i in s..e {
                        let (from, len) = (a.value_offset(i) as usize, a.value_size(i) as usize);
                        sizes.extend_from_slice(&(len as u64).to_le_bytes());
                        child.feed(a.values().as_ref(), from, from + len);
                    }
                }
            }
            t => unreachable!("a list node is given {t}"),
        }
        self.sizes.update(&sizes);
    }

    /// Adds this node and its children, in pre-order, to `h`.
    fn digest_into(&self, h: &mut Hasher) {
        for stream in [&self.validity, &self.sizes, &self.data] {
            let d = stream.digest();
            h.update(&d.hash.to_le_bytes());
            h.update(&d.bytes.to_le_bytes());
        }
        for child in &self.children {
            child.digest_into(h);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::builder::{ListBuilder, StringBuilder};
    use arrow_array::types::Int32Type;
    use arrow_array::{
        BooleanArray, DictionaryArray, Float64Array, Int32Array, Int64Array, StringArray,
        StringViewArray, StructArray,
    };
    use arrow_schema::{Field, Schema};
    use proptest::prelude::*;

    use super::*;

    /// A table with every kind of node: a nullable int, a float, a boolean, a `string_view`, a
    /// list of strings, a struct of a string and an int, and a dictionary of strings. Row `i`
    /// is made from `values[i]`; `None` makes the nullable columns null.
    fn table(values: &[Option<i64>]) -> RecordBatch {
        let n = values.len();
        let ints: Int64Array = values.iter().copied().collect();
        let floats: Float64Array = (0..n).map(|i| Some(i as f64 * 0.5)).collect();
        let bools: BooleanArray = values.iter().map(|v| v.map(|x| x % 2 == 0)).collect();
        let views: StringViewArray = values
            .iter()
            .map(|v| v.map(|x| format!("a value long enough not to be inlined {x}")))
            .collect();
        let mut lists = ListBuilder::new(StringBuilder::new());
        for v in values {
            match v {
                None => lists.append(false),
                Some(x) => {
                    for k in 0..(x.rem_euclid(3)) {
                        lists.values().append_value(format!("e{k}"));
                    }
                    lists.values().append_null();
                    lists.append(true);
                }
            }
        }
        let lists = lists.finish();
        let structs = StructArray::new(
            Fields::from(vec![
                Field::new("s", DataType::Utf8, true),
                Field::new("i", DataType::Int32, true),
            ]),
            vec![
                Arc::new(StringArray::from_iter(
                    values.iter().map(|v| v.map(|x| format!("s{x}"))),
                )) as ArrayRef,
                Arc::new(Int32Array::from_iter(
                    values.iter().map(|v| v.map(|x| x as i32)),
                )),
            ],
            Some(NullBuffer::from(
                values.iter().map(|v| v.is_some()).collect::<Vec<_>>(),
            )),
        );
        let dict: DictionaryArray<Int32Type> = values
            .iter()
            .map(|v| v.map(|x| ["red", "green", "blue"][x.rem_euclid(3) as usize]))
            .collect();
        let columns: Vec<ArrayRef> = vec![
            Arc::new(ints),
            Arc::new(floats),
            Arc::new(bools),
            Arc::new(views),
            Arc::new(lists),
            Arc::new(structs),
            Arc::new(dict),
        ];
        let fields: Vec<Field> = columns
            .iter()
            .enumerate()
            .map(|(i, c)| Field::new(format!("c{i}"), c.data_type().clone(), true))
            .collect();
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
    }

    /// The digest of `batch` fed in slices cut at `cuts` (sorted, within its length).
    fn digest_in_pieces(batch: &RecordBatch, cuts: &[usize]) -> ValueDigest {
        let mut hash = ValueHash::new(batch.schema().fields()).unwrap();
        let mut at = 0;
        for &cut in cuts.iter().chain(std::iter::once(&batch.num_rows())) {
            hash.update(&batch.slice(at, cut - at));
            at = cut;
        }
        hash.digest()
    }

    fn digest(batch: &RecordBatch) -> ValueDigest {
        digest_in_pieces(batch, &[])
    }

    fn arb_values() -> impl Strategy<Value = Vec<Option<i64>>> {
        prop::collection::vec(prop::option::weighted(0.8, -1000i64..1000), 1..60)
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(300))]

        #[test]
        fn batch_boundaries_dont_matter(
            values in arb_values(),
            cuts in prop::collection::vec(0usize..60, 0..6),
        ) {
            let batch = table(&values);
            let mut cuts: Vec<usize> = cuts.into_iter().map(|c| c % (values.len() + 1)).collect();
            cuts.sort();
            prop_assert_eq!(digest_in_pieces(&batch, &cuts), digest(&batch));
        }

        #[test]
        fn a_changed_value_changes_the_hash(values in arb_values(), at in 0usize..60) {
            let at = at % values.len();
            let mut changed = values.clone();
            changed[at] = Some(changed[at].map_or(5000, |x| x + 7));
            prop_assert_ne!(digest(&table(&values)), digest(&table(&changed)));
        }

        #[test]
        fn a_moved_null_changes_the_hash(
            values in prop::collection::vec(-1000i64..1000, 2..60),
            from in 0usize..60,
            to in 0usize..60,
        ) {
            let (from, to) = (from % values.len(), to % values.len());
            prop_assume!(from != to && values[from] != values[to]);
            let mut a: Vec<Option<i64>> = values.iter().copied().map(Some).collect();
            let mut b = a.clone();
            a[from] = None;
            b[to] = None;
            prop_assert_ne!(digest(&table(&a)), digest(&table(&b)));
        }

        #[test]
        fn a_swapped_pair_changes_the_hash(
            values in arb_values(),
            i in 0usize..60,
            j in 0usize..60,
        ) {
            let (i, j) = (i % values.len(), j % values.len());
            prop_assume!(values[i] != values[j]);
            let mut swapped = values.clone();
            swapped.swap(i, j);
            prop_assert_ne!(digest(&table(&values)), digest(&table(&swapped)));
        }
    }

    #[test]
    fn views_and_offsets_hash_alike_and_nulls_hide_values() {
        let plain = StringArray::from(vec![Some("x"), None, Some("a longer string value here")]);
        let view = StringViewArray::from(vec![Some("x"), None, Some("a longer string value here")]);
        let hash = |a: ArrayRef| {
            let schema = Schema::new(vec![Field::new("c", DataType::Utf8, true)]);
            let mut h = ValueHash::new(schema.fields()).unwrap();
            h.columns[0].update(&a);
            h.add_rows(a.len());
            h.digest()
        };
        assert_eq!(hash(Arc::new(plain)), hash(Arc::new(view)));

        // A struct's fields under a null struct are not hashed, whatever they hold.
        let fields = Fields::from(vec![Field::new("i", DataType::Int32, true)]);
        let make = |hidden: i32| -> ArrayRef {
            Arc::new(StructArray::new(
                fields.clone(),
                vec![Arc::new(Int32Array::from(vec![1, hidden])) as ArrayRef],
                Some(NullBuffer::from(vec![true, false])),
            ))
        };
        let schema = Schema::new(vec![Field::new(
            "s",
            DataType::Struct(fields.clone()),
            true,
        )]);
        let hash_struct = |a: ArrayRef| {
            let mut h = ValueHash::new(schema.fields()).unwrap();
            h.columns[0].update(&a);
            h.add_rows(a.len());
            h.digest()
        };
        assert_eq!(hash_struct(make(2)), hash_struct(make(3)));
    }

    #[test]
    fn unions_are_not_covered() {
        let t = DataType::Union(
            arrow_schema::UnionFields::try_new(
                vec![0],
                vec![Field::new("a", DataType::Int32, true)],
            )
            .unwrap(),
            arrow_schema::UnionMode::Dense,
        );
        let schema = Schema::new(vec![Field::new("u", t, true)]);
        let Err(why) = ValueHash::new(schema.fields()) else {
            panic!("a union is hashed")
        };
        assert!(why.contains("column `u`"), "{why}");
    }
}
