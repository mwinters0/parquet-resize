//! Reading and checking the inputs' footers (`docs/spec.md`, "Inputs" and "Declared sort
//! order"): the summaries planning gets, and every refusal.

mod common;

use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::{RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use common::{FileBuilder, Fixture, ascending, descending, events, events_file, events_opt, leaf};
use parquet::basic::{Compression, CompressionCodec};
use parquet::file::properties::WriterVersion;
use parquet_resize::Error;
use parquet_resize::footers::{Inputs, RowGroupId, read_inputs};
use parquet_resize::options::{SortColumnRequest, SortRequest};
use parquet_resize::sort::{OrderSource, RenderedValue, SortValue};

fn read(paths: &[PathBuf]) -> Result<Inputs, Error> {
    read_inputs(paths, &SortRequest::Declared)
}

fn override_with(paths: &[PathBuf], columns: &[&str]) -> Result<Inputs, Error> {
    let columns = columns.iter().map(|c| c.parse().unwrap()).collect();
    read_inputs(paths, &SortRequest::Columns(columns))
}

fn refused(result: Result<Inputs, Error>) -> String {
    match result {
        Err(Error::Refused(msg)) => msg,
        Err(e) => panic!("expected a refusal, got {e:?}"),
        Ok(_) => panic!("expected a refusal, got inputs"),
    }
}

fn id(input: usize, row_group: usize) -> RowGroupId {
    RowGroupId { input, row_group }
}

/// Timestamps `start..end` in steps of `step`.
fn ts(start: i64, end: i64, step: i64) -> Vec<i64> {
    (start..end).step_by(step as usize).collect()
}

#[test]
fn multiple_inputs_are_summarised_in_order() {
    let fx = Fixture::new();
    let sorted = || events_file().sorting(ascending(&[leaf::TS, leaf::ID]));
    let a = fx.write(
        "a.parquet",
        sorted()
            .row_group(events(&ts(0, 100, 1), 0))
            .row_group(events(&ts(100, 150, 1), 100)),
    );
    let b = fx.write(
        "b.parquet",
        sorted()
            .compression(Compression::SNAPPY)
            .row_group(events(&ts(150, 300, 1), 150)),
    );
    let inputs = read(&[a.clone(), b.clone()]).unwrap();

    assert_eq!(inputs.files.len(), 2);
    let (fa, fb) = (&inputs.files[0], &inputs.files[1]);
    assert_eq!((fa.path.clone(), fb.path.clone()), (a.clone(), b));
    assert_eq!(fa.bytes, std::fs::metadata(&a).unwrap().len());
    assert!(fa.footer_bytes > 8 && fa.footer_bytes < fa.bytes);
    assert_eq!((fa.rows, fb.rows), (150, 150));
    assert_eq!(fa.row_groups.len(), 2);
    assert_eq!(fa.row_groups[0].rows, 100);
    assert!(fa.created_by.as_deref().unwrap().contains("parquet-rs"));
    for rg in fa.row_groups.iter().chain(&fb.row_groups) {
        assert_eq!(rg.chunks.len(), 6);
        let sum: u64 = rg.chunks.iter().map(|c| c.compressed_bytes).sum();
        assert_eq!(rg.compressed_bytes, sum);
        assert!(rg.uncompressed_bytes > 0);
    }
    assert!(
        fa.row_groups[0]
            .chunks
            .iter()
            .all(|c| c.codec == CompressionCodec::UNCOMPRESSED)
    );
    assert!(
        fb.row_groups[0]
            .chunks
            .iter()
            .all(|c| c.codec == CompressionCodec::SNAPPY)
    );

    let order = inputs.order.as_ref().expect("an order in force");
    assert_eq!(order.source(), OrderSource::Declared);
    assert_eq!(order.paths(), ["ts", "id"]);
    assert_eq!(order.sorting_columns(), ascending(&[leaf::TS, leaf::ID]));
    let bounds = fa.row_groups[1].first_sort.as_ref().unwrap();
    assert_eq!(
        (bounds.min.clone(), bounds.max.clone()),
        (SortValue::Int(100), SortValue::Int(149))
    );
    assert_eq!(
        order.first().render(&bounds.max),
        RenderedValue::Text("1970-01-01T00:00:00.000149".into())
    );

    assert!(inputs.cut_eligible(id(0, 0), id(0, 1)));
    assert!(inputs.cut_eligible(id(0, 1), id(1, 0)));
    assert_eq!(inputs.non_empty_row_groups().count(), 3);
    assert!(!inputs.is_empty());

    let fl = &inputs.file_level;
    assert_eq!(fl.schema.num_columns(), 6);
    let keys: Vec<_> = fl
        .key_value_metadata
        .iter()
        .flatten()
        .map(|kv| kv.key.as_str())
        .collect();
    assert_eq!(keys, ["ARROW:schema"]);
    assert!(fl.column_orders.is_some());
    assert_eq!(fl.writer_version(), WriterVersion::PARQUET_1_0);
}

#[test]
fn ties_at_boundaries_are_in_order_but_not_eligible_cuts() {
    let fx = Fixture::new();
    // Row group 0 ends at 9, row group 1 starts and ends at 9, input 1 starts at 9 too.
    let a = fx.write(
        "a.parquet",
        events_file()
            .sorting(ascending(&[leaf::TS]))
            .row_group(events(&[1, 5, 9], 0))
            .row_group(events(&[9, 9], 3)),
    );
    let b = fx.write(
        "b.parquet",
        events_file()
            .sorting(ascending(&[leaf::TS]))
            .row_group(events(&[9, 10], 5))
            .row_group(events(&[11], 7)),
    );
    let inputs = read(&[a, b]).unwrap();
    assert!(!inputs.cut_eligible(id(0, 0), id(0, 1)));
    assert!(!inputs.cut_eligible(id(0, 1), id(1, 0)));
    assert!(inputs.cut_eligible(id(1, 0), id(1, 1)));
}

#[test]
fn empty_row_groups_and_files_are_skipped() {
    let fx = Fixture::new();
    let sorted = || events_file().sorting(ascending(&[leaf::TS]));
    let a = fx.write(
        "a.parquet",
        sorted()
            .empty_row_group()
            .row_group(events(&[1, 2], 0))
            .empty_row_group()
            .row_group(events(&[3, 4], 2)),
    );
    let empty = fx.write("empty.parquet", sorted());
    // An empty row group's declared order and statistics don't matter.
    let b = fx.write(
        "b.parquet",
        sorted().row_group(events(&[5], 4)).empty_row_group(),
    );
    let inputs = read(&[a, empty, b]).unwrap();
    assert_eq!(inputs.files[0].row_groups.len(), 4);
    assert!(inputs.files[0].row_groups[0].is_empty());
    assert!(inputs.files[0].row_groups[0].first_sort.is_none());
    assert!(inputs.files[1].is_empty());
    assert!(inputs.files[1].row_groups.is_empty());
    assert!(inputs.order.is_some());
    let non_empty: Vec<_> = inputs.non_empty_row_groups().map(|(id, _)| id).collect();
    assert_eq!(non_empty, [id(0, 1), id(0, 3), id(2, 0)]);
    assert!(inputs.cut_eligible(id(0, 1), id(0, 3)));
    assert!(inputs.cut_eligible(id(0, 3), id(2, 0)));
    // A boundary next to an empty row group has no bounds to check.
    assert!(!inputs.cut_eligible(id(0, 0), id(0, 1)));
}

#[test]
fn all_empty_inputs_read_as_empty() {
    let fx = Fixture::new();
    let a = fx.write("a.parquet", events_file().sorting(ascending(&[leaf::TS])));
    let b = fx.write(
        "b.parquet",
        events_file()
            .sorting(ascending(&[leaf::TS]))
            .empty_row_group(),
    );
    let inputs = read(&[a, b]).unwrap();
    assert!(inputs.is_empty());
    assert!(inputs.order.is_none());
}

#[test]
fn without_a_declared_order_anything_goes() {
    let fx = Fixture::new();
    let a = fx.write(
        "a.parquet",
        events_file()
            .row_group(events(&[50, 60], 0))
            .row_group(events(&[1, 2], 2)),
    );
    let b = fx.write(
        "b.parquet",
        events_file().row_group(events_opt(&[None, Some(0)], 4)),
    );
    let inputs = read(&[a, b]).unwrap();
    assert!(inputs.order.is_none());
    assert!(inputs.cut_eligible(id(0, 0), id(0, 1)));
    assert!(inputs.files[0].row_groups[0].first_sort.is_none());
}

#[test]
fn sort_columns_override_the_declared_order() {
    let fx = Fixture::new();
    // Declared by ts, which is out of order across the files; meta.size (the id) is in order.
    let a = fx.write(
        "a.parquet",
        events_file()
            .sorting(ascending(&[leaf::TS]))
            .row_group(events(&[50, 60], 0)),
    );
    let b = fx.write(
        "b.parquet",
        events_file()
            .sorting(ascending(&[leaf::TS]))
            .row_group(events(&[1, 2], 2)),
    );
    refused(read(&[a.clone(), b.clone()]));
    let inputs = override_with(&[a.clone(), b.clone()], &["meta.size", "id"]).unwrap();
    let order = inputs.order.unwrap();
    assert_eq!(order.source(), OrderSource::Override);
    assert_eq!(order.paths(), ["meta.size", "id"]);
    assert_eq!(order.first().leaf(), leaf::SIZE as usize);

    // --no-sort-order keeps none.
    let inputs = read_inputs(&[a, b], &SortRequest::Unordered).unwrap();
    assert!(inputs.order.is_none());
}

#[test]
fn unknown_or_unusable_sort_columns_are_usage_errors() {
    let fx = Fixture::new();
    let a = fx.write("a.parquet", events_file().row_group(events(&[1], 0)));
    for (column, expect) in [
        ("nope", "not a leaf column"),
        ("meta", "not a leaf column"),
        ("tags.list.element", "repeated"),
    ] {
        match override_with(std::slice::from_ref(&a), &[column]) {
            Err(Error::Usage(msg)) => assert!(msg.contains(expect), "{column}: {msg}"),
            other => panic!("{column}: expected a usage error, got {other:?}"),
        }
    }
}

#[test]
fn descending_orders_compare_in_reverse() {
    let fx = Fixture::new();
    let desc = || events_file().sorting(descending(&[leaf::ID]));
    let a = fx.write(
        "a.parquet",
        desc()
            .row_group(events(&[0, 0], 10)) // ids 10, 11
            .row_group(events(&[0, 0], 8)), // ids 8, 9
    );
    let b = fx.write("b.parquet", desc().row_group(events(&[0, 0], 7))); // ids 7, 8
    let inputs = read(&[a.clone(), b.clone()]).unwrap();
    let order = inputs.order.as_ref().unwrap();
    assert!(order.first().descending());
    assert!(inputs.cut_eligible(id(0, 0), id(0, 1)));
    assert!(!inputs.cut_eligible(id(0, 1), id(1, 0))); // 8 ties 8

    // Ascending data under a descending declaration is out of order.
    let c = fx.write("c.parquet", desc().row_group(events(&[0, 0], 20)));
    let msg = refused(read(&[a, c]));
    assert!(msg.contains("(descending)"), "{msg}");
}

#[test]
fn page_indexes_bloom_filters_and_versions_are_read() {
    let fx = Fixture::new();
    let with = fx.write(
        "with.parquet",
        events_file()
            .bloom_filter("id")
            .writer_version(WriterVersion::PARQUET_2_0)
            .row_group(events(&ts(0, 50, 1), 0)),
    );
    let without = fx.write(
        "without.parquet",
        events_file()
            .page_index(false)
            .writer_version(WriterVersion::PARQUET_2_0)
            .row_group(events(&ts(50, 100, 1), 50)),
    );
    let inputs = read(&[with, without]).unwrap();
    let (w, wo) = (&inputs.files[0], &inputs.files[1]);
    assert!(w.has_offset_index && w.has_column_index);
    assert!(!wo.has_offset_index && !wo.has_column_index);
    let chunk = w.row_groups[0].chunks[leaf::ID as usize];
    assert_eq!(chunk.data_pages, Some(1));
    assert!(chunk.largest_page_bytes.unwrap() > 0);
    assert_eq!(wo.row_groups[0].chunks[0].data_pages, None);
    assert_eq!((w.version, wo.version), (2, 2));
    assert_eq!(
        inputs.file_level.writer_version(),
        WriterVersion::PARQUET_2_0
    );
}

#[test]
fn custom_key_value_metadata_is_kept() {
    let fx = Fixture::new();
    let a = fx.write(
        "a.parquet",
        events_file()
            .key_value("origin", "test")
            .row_group(events(&[1], 0)),
    );
    let inputs = read(&[a]).unwrap();
    let kv = inputs.file_level.key_value_metadata.unwrap();
    assert!(
        kv.iter()
            .any(|e| e.key == "origin" && e.value.as_deref() == Some("test"))
    );
}

// Refusals.

#[test]
fn schema_mismatch_is_refused() {
    let fx = Fixture::new();
    let a = fx.write("a.parquet", events_file().row_group(events(&[1], 0)));
    let other = Arc::new(Schema::new(vec![Field::new("ts", DataType::Utf8, true)]));
    let b = fx.write(
        "b.parquet",
        FileBuilder::new(other.clone()).row_group(
            RecordBatch::try_new(other, vec![Arc::new(StringArray::from(vec!["x"]))]).unwrap(),
        ),
    );
    let msg = refused(read(&[a, b]));
    assert!(msg.contains("input 1"), "{msg}");
    assert!(msg.contains("different schema from input 0"), "{msg}");
    assert!(msg.contains("leaf columns"), "{msg}");
}

#[test]
fn key_value_disagreement_is_refused() {
    let fx = Fixture::new();
    let a = fx.write(
        "a.parquet",
        events_file()
            .key_value("origin", "x")
            .row_group(events(&[1], 0)),
    );
    let b = fx.write(
        "b.parquet",
        events_file()
            .key_value("origin", "y")
            .row_group(events(&[2], 1)),
    );
    let msg = refused(read(&[a.clone(), b]));
    assert!(
        msg.contains("entry `origin` has a different value"),
        "{msg}"
    );

    // Without `ARROW:schema`, `string_view` would read back as `Utf8`.
    let c = fx.write(
        "c.parquet",
        events_file()
            .key_value("origin", "x")
            .skip_arrow_schema()
            .row_group(events(&[2], 1)),
    );
    let msg = refused(read(&[a, c]));
    assert!(msg.contains("ARROW:schema"), "{msg}");
}

#[test]
fn encrypted_footers_are_refused() {
    let fx = Fixture::new();
    let a = fx.write("a.parquet", events_file().row_group(events(&[1], 0)));
    common::tamper::encrypted_footer_magic(&a);
    let msg = refused(read(&[a]));
    assert!(msg.contains("encrypted"), "{msg}");
}

#[test]
fn plaintext_footer_encryption_is_refused() {
    let fx = Fixture::new();
    let a = fx.write("a.parquet", events_file().row_group(events(&[1], 0)));
    // The tampered file still reads with the `parquet` crate, which skips the field.
    common::tamper::plaintext_footer_encryption(&a);
    let msg = refused(read(&[a]));
    assert!(msg.contains("plaintext-footer"), "{msg}");
}

#[test]
fn files_that_are_not_parquet_are_refused() {
    let fx = Fixture::new();
    let small = fx.path("small");
    std::fs::write(&small, b"PAR1").unwrap();
    assert!(refused(read(&[small])).contains("too small"));
    let text = fx.path("text");
    std::fs::write(&text, b"this is not a parquet file at all").unwrap();
    assert!(refused(read(&[text])).contains("not a Parquet file"));
}

#[test]
fn missing_inputs_are_io_errors() {
    let fx = Fixture::new();
    match read(&[fx.path("absent.parquet")]) {
        Err(e @ Error::Io { .. }) => {
            assert_eq!(e.exit_code(), 5);
            assert!(e.to_string().contains("absent.parquet"), "{e}");
        }
        other => panic!("expected an I/O error, got {other:?}"),
    }
}

#[test]
fn the_same_file_twice_is_refused() {
    let fx = Fixture::new();
    let a = fx.write("a.parquet", events_file().row_group(events(&[1], 0)));
    let link = fx.path("link.parquet");
    std::fs::hard_link(&a, &link).unwrap();
    let msg = refused(read(&[a, link]));
    assert!(msg.contains("same file as input 0"), "{msg}");
}

#[test]
fn missing_statistics_on_a_sort_column_are_refused() {
    let fx = Fixture::new();
    let a = fx.write(
        "a.parquet",
        events_file()
            .sorting(ascending(&[leaf::TS, leaf::ID]))
            .no_statistics("id")
            .row_group(events(&[1, 2], 0)),
    );
    let msg = refused(read(std::slice::from_ref(&a)));
    assert!(msg.contains("input 0"), "{msg}");
    assert!(msg.contains("row group 0"), "{msg}");
    assert!(
        msg.contains("sort column `id` has no min/max statistics"),
        "{msg}"
    );
    // Without an order, statistics aren't needed.
    read_inputs(&[a], &SortRequest::Unordered).unwrap();
}

#[test]
fn nulls_in_a_sort_column_are_refused() {
    let fx = Fixture::new();
    let a = fx.write(
        "a.parquet",
        events_file()
            .sorting(ascending(&[leaf::TS]))
            .row_group(events(&[1, 2], 0))
            .row_group(events_opt(&[Some(3), None], 2)),
    );
    let msg = refused(read(std::slice::from_ref(&a)));
    assert!(
        msg.contains("row group 1, sort column `ts` has 1 null"),
        "{msg}"
    );
    assert!(msg.contains("--no-sort-order"), "{msg}");
    read_inputs(&[a], &SortRequest::Unordered).unwrap();
}

#[test]
fn row_groups_out_of_order_within_an_input_are_refused() {
    let fx = Fixture::new();
    let a = fx.write(
        "a.parquet",
        events_file()
            .sorting(ascending(&[leaf::TS]))
            .row_group(events(&[5, 10], 0))
            .row_group(events(&[9, 20], 2)),
    );
    let msg = refused(read(&[a]));
    assert!(msg.contains("input 0"), "{msg}");
    assert!(
        msg.contains("row group 1 is out of order on sort column `ts`"),
        "{msg}"
    );
    assert!(msg.contains("1970-01-01T00:00:00.000009"), "{msg}");
    assert!(msg.contains("of row group 0"), "{msg}");
}

#[test]
fn inputs_out_of_order_are_refused() {
    let fx = Fixture::new();
    let sorted = || events_file().sorting(ascending(&[leaf::TS]));
    let a = fx.write("a.parquet", sorted().row_group(events(&[10, 20], 0)));
    let b = fx.write("b.parquet", sorted().row_group(events(&[1, 5], 2)));
    // Given in the wrong order: refused, never reordered.
    let msg = refused(read(&[a.clone(), b.clone()]));
    assert!(msg.contains("input 1"), "{msg}");
    assert!(msg.contains("of input 0"), "{msg}");
    read(&[b, a]).unwrap();
}

#[test]
fn disagreeing_declared_orders_are_refused() {
    let fx = Fixture::new();
    let a = fx.write(
        "a.parquet",
        events_file()
            .sorting(ascending(&[leaf::TS]))
            .row_group(events(&[1], 0)),
    );
    let b = fx.write(
        "b.parquet",
        events_file()
            .sorting(ascending(&[leaf::TS, leaf::ID]))
            .row_group(events(&[2], 1)),
    );
    let c = fx.write("c.parquet", events_file().row_group(events(&[3], 2)));
    let msg = refused(read(&[a.clone(), b.clone()]));
    assert!(msg.contains("declare different sort orders"), "{msg}");
    assert!(msg.contains("(ts, id)"), "{msg}");
    assert!(msg.contains("--sort-column"), "{msg}");
    let msg = refused(read(&[a.clone(), c]));
    assert!(msg.contains("no sort order"), "{msg}");
    // An explicit order settles it.
    override_with(&[a, b], &["ts"]).unwrap();
}

#[test]
fn truncated_statistics_never_accept_disorder_and_may_refuse_ties() {
    let fx = Fixture::new();
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Utf8, false)]));
    let file = |name: &str, keys: &[&str]| {
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(StringArray::from(keys.to_vec()))],
        )
        .unwrap();
        fx.write(
            name,
            FileBuilder::new(schema.clone())
                .sorting(ascending(&[0]))
                .truncate_statistics(4)
                .row_group(batch),
        )
    };
    // Exact comparison would allow these: "aaaa1" < "aaaa2". Truncated, the first max is
    // rounded up to "aaab" and the second min down to "aaaa".
    let a = file("a.parquet", &["aaaa0", "aaaa1"]);
    let b = file("b.parquet", &["aaaa2", "aaaa3"]);
    let msg = refused(read(&[a, b]));
    assert!(msg.contains("not exact"), "{msg}");
    // Clearly separated values still compare fine.
    let c = file("c.parquet", &["aaaa0", "aaaa1"]);
    let d = file("d.parquet", &["bbbb0", "bbbb1"]);
    let inputs = read(&[c, d]).unwrap();
    assert!(inputs.cut_eligible(id(0, 0), id(1, 0)));
}

#[test]
fn sort_column_requests_parse_a_direction() {
    let r: SortColumnRequest = "meta.size:desc".parse().unwrap();
    assert!(r.descending);
}
