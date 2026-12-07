//! Verifying every output before anything is renamed into place (`docs/spec.md`, "Verifying").
//!
//! - [`verify_rewritten`] reopens a rewritten output, parses its footer and page index, and
//!   checks it against what [`crate::assemble`] copied: every chunk's bytes re-hashed at the
//!   offsets the new footer gives, against the hash taken while copying; the file and row-group
//!   metadata; and each chunk's metadata, statistics, page index and bloom filter against its
//!   source's, shifted to its new place.
//! - [`verify_kept`] checks a kept file's placement: a hard link is the input's inode, a reflink
//!   has its size, and a byte copy is hashed again.
//! - [`check_order`] checks, with an order in force, that the first sort column strictly
//!   increases from each output to the next.
//!
//! Verification reads each output once, in order, through a fixed buffer, and does a constant
//! amount of work per chunk, so it is linear in the row-group count.

use std::fs::File;
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use parquet::file::metadata::{
    ColumnChunkMetaData, PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader,
};
use parquet::schema::types::SchemaDescriptor;

use crate::assemble::{CopiedChunk, OutputMetadata, WrittenOutput, full_metadata};
use crate::error::{Error, Result};
use crate::files::Placement;
use crate::hash::{COPY_BUFFER, hash_range};
use crate::plan::union;
use crate::signals::Stop;
use crate::sort::{Bounds, OrderInForce};

/// Verifies rewritten output `name`, written at `path` as `written`, against the metadata it
/// must carry. Returns its bounds on the first sort column, with an order in force.
pub fn verify_rewritten(
    path: &Path,
    name: &str,
    written: &WrittenOutput,
    expected: &OutputMetadata,
    schema: &SchemaDescriptor,
    order: Option<&OrderInForce>,
    stop: &Stop,
) -> Result<Option<Bounds>> {
    let fail = |what: String| Error::Verification(format!("{name}: {what}"));
    let file = File::open(path).map_err(|e| Error::io("can't reopen", path, e))?;
    let bytes = file
        .metadata()
        .map_err(|e| Error::io("can't stat", path, e))?
        .len();
    if bytes != written.bytes {
        return Err(fail(format!(
            "it is {bytes} bytes, not the {} written",
            written.bytes
        )));
    }
    let md = ParquetMetaDataReader::new()
        .with_page_index_policy(PageIndexPolicy::Optional)
        .with_metadata_options(Some(full_metadata()))
        .parse_and_finish(&file)
        .map_err(|e| fail(format!("its footer or page index can't be read: {e}")))?;
    check_file_level(&md, written, expected, schema).map_err(fail)?;

    let mut buf = vec![0u8; COPY_BUFFER];
    let mut bounds: Option<Bounds> = None;
    for (r, (rg, copied)) in md.row_groups().iter().zip(&written.row_groups).enumerate() {
        let at = |what: String| fail(format!("row group {r}: {what}"));
        if u64::try_from(rg.num_rows()).ok() != Some(copied.rows) {
            return Err(at(format!(
                "has {} rows, not its source's {}",
                rg.num_rows(),
                copied.rows
            )));
        }
        let uncompressed: i64 = copied
            .chunks
            .iter()
            .map(|c| c.source.uncompressed_size())
            .sum();
        if rg.total_byte_size() != uncompressed {
            return Err(at(format!(
                "total_byte_size is {}, not its source chunks' {uncompressed}",
                rg.total_byte_size()
            )));
        }
        if rg.sorting_columns() != expected.sorting_columns.as_ref() {
            return Err(at(format!(
                "declares sorting_columns {:?}, not {:?}",
                rg.sorting_columns(),
                expected.sorting_columns
            )));
        }
        if rg.num_columns() != copied.chunks.len() {
            return Err(at(format!(
                "has {} columns, not {}",
                rg.num_columns(),
                copied.chunks.len()
            )));
        }
        for (c, (column, chunk)) in rg.columns().iter().zip(&copied.chunks).enumerate() {
            stop.check()?;
            let at = |what: String| {
                fail(format!(
                    "row group {r}, column `{}`: {what}",
                    column.column_path().string()
                ))
            };
            check_chunk(&md, r, c, column, chunk).map_err(at)?;
            let (start, len) = column.byte_range();
            let digest = hash_range(&file, start, len, &mut buf, stop)
                .map_err(|e| stop.explain(Error::io("can't read back", path, e)))?;
            if digest != chunk.digest {
                return Err(at(format!(
                    "its {len} bytes at offset {start} don't hash to what was copied \
                     ({:016x} against {:016x})",
                    digest.hash, chunk.digest.hash
                )));
            }
        }
        if let Some(order) = order {
            let column = order.first();
            let b = column
                .bounds(rg.column(column.leaf()).statistics())
                .map_err(|p| at(format!("sort column `{}` {p}", column.path())))?;
            bounds = Some(match bounds {
                Some(a) => union(&a, &b),
                None => b,
            });
        }
    }
    Ok(bounds)
}

/// The file-level checks: schema, `created_by`, key-value metadata, writer version, column
/// orders, rows and row-group count.
fn check_file_level(
    md: &ParquetMetaData,
    written: &WrittenOutput,
    expected: &OutputMetadata,
    schema: &SchemaDescriptor,
) -> std::result::Result<(), String> {
    let fm = md.file_metadata();
    if fm.schema_descr() != schema {
        return Err("its schema is not the inputs'".into());
    }
    if fm.created_by() != Some(expected.created_by.as_str()) {
        return Err(format!(
            "created_by is {:?}, not {:?}",
            fm.created_by(),
            expected.created_by
        ));
    }
    if fm.key_value_metadata() != expected.key_value_metadata.as_ref() {
        return Err("its key-value metadata is not the inputs'".into());
    }
    if fm.version() != expected.writer_version.as_num() {
        return Err(format!(
            "its version is {}, not {}",
            fm.version(),
            expected.writer_version.as_num()
        ));
    }
    if fm.column_orders() != Some(&expected.column_orders) {
        return Err("its column orders are not the inputs'".into());
    }
    if md.num_row_groups() != written.row_groups.len() {
        return Err(format!(
            "it has {} row groups, not the {} written",
            md.num_row_groups(),
            written.row_groups.len()
        ));
    }
    let rows: u64 = written.row_groups.iter().map(|rg| rg.rows).sum();
    if u64::try_from(fm.num_rows()).ok() != Some(rows) {
        return Err(format!(
            "it has {} rows, not its sources' {rows}",
            fm.num_rows()
        ));
    }
    Ok(())
}

/// Checks output chunk `column` (row group `r`, column `c` of `md`) against the source chunk it
/// was copied from: everything but its place equal, and its place shifted as a whole.
fn check_chunk(
    md: &ParquetMetaData,
    r: usize,
    c: usize,
    column: &ColumnChunkMetaData,
    chunk: &CopiedChunk,
) -> std::result::Result<(), String> {
    let src = &chunk.source;
    let differs = |what: &str| Err(format!("its {what} differs from its source's"));
    if column.column_descr() != src.column_descr() {
        return differs("column descriptor");
    }
    if column.compression_codec() != src.compression_codec() {
        return differs("codec");
    }
    if column.encodings_mask() != src.encodings_mask() {
        return differs("encodings");
    }
    if column.compressed_size() != src.compressed_size() {
        return differs("compressed size");
    }
    if column.uncompressed_size() != src.uncompressed_size() {
        return differs("uncompressed size");
    }
    if column.num_values() != src.num_values() {
        return differs("value count");
    }
    if column.statistics() != src.statistics() {
        return differs("statistics");
    }
    if column.page_encoding_stats() != src.page_encoding_stats() {
        return differs("page encoding statistics");
    }
    if column.unencoded_byte_array_data_bytes() != src.unencoded_byte_array_data_bytes()
        || column.repetition_level_histogram() != src.repetition_level_histogram()
        || column.definition_level_histogram() != src.definition_level_histogram()
    {
        return differs("size statistics");
    }
    let shift = column.byte_range().0 as i64 - src.byte_range().0 as i64;
    if column.data_page_offset() != src.data_page_offset() + shift
        || column.dictionary_page_offset() != src.dictionary_page_offset().map(|o| o + shift)
    {
        return Err("its page offsets are not its source's, shifted".into());
    }
    if column.bloom_filter_offset().is_some() != chunk.bloom_filter {
        return Err(if chunk.bloom_filter {
            "its source's bloom filter is missing".into()
        } else {
            "it has a bloom filter its source didn't".into()
        });
    }
    let page_index = md.page_index();
    let column_index = page_index.and_then(|p| p.column_index(r, c));
    if column_index != chunk.column_index.as_ref() {
        return differs("column index");
    }
    let offset_index = page_index.and_then(|p| p.offset_index(r, c));
    match (offset_index, &chunk.offset_index) {
        (None, None) => {}
        (Some(_), None) => return Err("it has an offset index its source didn't".into()),
        (None, Some(_)) => return Err("its source's offset index is missing".into()),
        (Some(new), Some(old)) => {
            let (a, b) = (new.page_locations(), old.page_locations());
            let shifted = a.len() == b.len()
                && a.iter().zip(b).all(|(x, y)| {
                    x.offset == y.offset + shift
                        && x.compressed_page_size == y.compressed_page_size
                        && x.first_row_index == y.first_row_index
                });
            if !shifted
                || new.unencoded_byte_array_data_bytes() != old.unencoded_byte_array_data_bytes()
            {
                return differs("offset index (shifted)");
            }
            if let Some(first) = a.first()
                && first.offset != column.data_page_offset()
                && Some(first.offset) != column.dictionary_page_offset()
            {
                return Err(format!(
                    "its offset index's first page is at {}, not at its data page ({}) or \
                     dictionary page ({:?})",
                    first.offset,
                    column.data_page_offset(),
                    column.dictionary_page_offset()
                ));
            }
        }
    }
    Ok(())
}

/// Verifies kept output `name`, placed at `temp` from `input` as `placement`: a hard link is the
/// input's inode, a reflink is the input's size, and a byte copy hashes to what was read.
pub fn verify_kept(
    name: &str,
    input: &Path,
    temp: &Path,
    placement: Placement,
    stop: &Stop,
) -> Result<()> {
    let fail = |what: String| Error::Verification(format!("{name}: {what}"));
    let source = std::fs::metadata(input).map_err(|e| Error::io("can't stat", input, e))?;
    let placed = std::fs::metadata(temp).map_err(|e| Error::io("can't stat", temp, e))?;
    match placement {
        Placement::Hardlink => {
            if (placed.dev(), placed.ino()) != (source.dev(), source.ino()) {
                return Err(fail(format!("the hard link isn't to {}", input.display())));
            }
        }
        Placement::Reflink => {
            if placed.len() != source.len() {
                return Err(fail(format!(
                    "the reflink copy is {} bytes, not {}",
                    placed.len(),
                    source.len()
                )));
            }
        }
        Placement::Copy(copied) => {
            let file = File::open(temp).map_err(|e| Error::io("can't reopen", temp, e))?;
            let mut buf = vec![0u8; COPY_BUFFER];
            let digest = hash_range(&file, 0, placed.len(), &mut buf, stop)
                .map_err(|e| stop.explain(Error::io("can't read back", temp, e)))?;
            if digest != copied {
                return Err(fail(format!(
                    "the copy ({} bytes) doesn't hash to what was read from {} ({} bytes)",
                    digest.bytes,
                    input.display(),
                    copied.bytes
                )));
            }
        }
    }
    Ok(())
}

/// Checks that the first sort column strictly increases (in its declared direction) from each
/// output to the next: `outputs` are each output's name and bounds, in order.
pub fn check_order(outputs: &[(String, Bounds)], order: &OrderInForce) -> Result<()> {
    let column = order.first();
    for pair in outputs.windows(2) {
        let ((a, x), (b, y)) = (&pair[0], &pair[1]);
        if !column.strictly_before(x, y) {
            return Err(Error::Verification(format!(
                "{b} doesn't start strictly after {a} ends on sort column `{}`: {a} ends at {} \
                 and {b} starts at {}",
                column.path(),
                column.render(column.last(x)),
                column.render(column.first(y)),
            )));
        }
    }
    Ok(())
}
