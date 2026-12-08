//! Page sizes from page headers (`docs/spec.md`, "Memory and threads", "Decoding").
//!
//! A footer bounds a chunk's pages only by the chunk's `total_uncompressed_size`, and the offset
//! index records pages' compressed sizes only (`findings.md`). Where that bound is too coarse,
//! [`largest_page`] walks the chunk's page headers in its file: it reads each header (a few
//! bytes at the page's start), takes its `uncompressed_page_size`, and skips the page's
//! `compressed_page_size` bytes to the next header, in file order. No page's data is read.
//! [`largest_page_in`] walks them the same way in a chunk already read into memory, as pass 1's
//! reader thread holds a decode run's chunks once it has read them.

use std::fs::File;
use std::os::unix::fs::FileExt;

use parquet::file::metadata::ColumnChunkMetaData;

use crate::thrift::{Cursor, I32, ThriftError};

/// What a chunk's page headers say: its largest uncompressed page, the dictionary page
/// included, and how many pages it has.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageWalk {
    /// The largest `uncompressed_page_size`, in bytes (the page without its header).
    pub largest: u64,
    pub pages: usize,
}

/// Why a chunk's page headers couldn't be walked.
#[derive(Debug)]
pub enum PageError {
    /// Reading the file failed (exit 5).
    Io(std::io::Error),
    /// A header is corrupt, or the pages don't fill the chunk (exit 3); says why.
    Corrupt(String),
}

/// A page header's sizes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Header {
    /// The header's own length.
    len: u64,
    uncompressed: u64,
    compressed: u64,
}

/// How many bytes a first read of a header takes; a header that is longer (large statistics in
/// it) is read again with more.
const FIRST_READ: u64 = 256;

/// Walks the page headers of `column`, a chunk of `file`, and returns its largest page. Fails
/// if the file can't be read, or, saying why, if a header is corrupt or the pages don't fill the
/// chunk exactly.
pub fn largest_page(file: &File, column: &ColumnChunkMetaData) -> Result<PageWalk, PageError> {
    let (start, len) = column.byte_range();
    let mut buf = Vec::new();
    walk(start, len, |at, left| {
        let mut want = FIRST_READ.min(left);
        loop {
            buf.resize(want as usize, 0);
            file.read_exact_at(&mut buf, at).map_err(PageError::Io)?;
            match parse_header(&buf) {
                Ok(h) => return Ok(h),
                Err(ThriftError::Truncated) if want < left => want = (want * 4).min(left),
                Err(e) => return Err(corrupt_header(at, e)),
            }
        }
    })
}

/// Walks the page headers of a chunk held in memory, `chunk` being its bytes (its byte range,
/// which begins at offset `start` of its file), and returns its largest page. Linear in the
/// chunk's pages: each header is parsed where it lies, and each page's bytes are skipped. Fails,
/// saying why, if a header is corrupt or runs past the chunk's end, or the pages don't fill the
/// chunk exactly; never with [`PageError::Io`].
pub fn largest_page_in(chunk: &[u8], start: u64) -> Result<PageWalk, PageError> {
    walk(start, chunk.len() as u64, |at, _| {
        let from = usize::try_from(at - start).expect("a header within the chunk");
        parse_header(&chunk[from..]).map_err(|e| corrupt_header(at, e))
    })
}

/// Walks the pages of a chunk of `len` bytes at offset `start`, `header_at(at, left)` giving
/// the header at offset `at`, with `left` bytes of the chunk from there.
fn walk(
    start: u64,
    len: u64,
    mut header_at: impl FnMut(u64, u64) -> Result<Header, PageError>,
) -> Result<PageWalk, PageError> {
    let corrupt = |why: String| PageError::Corrupt(why);
    let end = start
        .checked_add(len)
        .ok_or_else(|| corrupt("its byte range overflows".into()))?;
    let mut at = start;
    let mut walk = PageWalk {
        largest: 0,
        pages: 0,
    };
    while at < end {
        let header = header_at(at, end - at)?;
        walk.largest = walk.largest.max(header.uncompressed);
        walk.pages += 1;
        at = at
            .checked_add(header.len)
            .and_then(|a| a.checked_add(header.compressed))
            .ok_or_else(|| corrupt("a page size overflows".into()))?;
    }
    if at != end {
        return Err(corrupt(format!(
            "its pages run to offset {at}, past the chunk's end at {end}"
        )));
    }
    Ok(walk)
}

/// The error for the page header at offset `at` that can't be read: one cut off by the chunk's
/// end is as corrupt as any other.
fn corrupt_header(at: u64, e: ThriftError) -> PageError {
    PageError::Corrupt(match e {
        ThriftError::Truncated => {
            format!("the page header at offset {at} runs past the chunk's end")
        }
        e => format!("the page header at offset {at} is corrupt: {e}"),
    })
}

/// Reads a `PageHeader`'s sizes (fields 2 and 3), skipping the rest.
fn parse_header(buf: &[u8]) -> Result<Header, ThriftError> {
    let mut c = Cursor::new(buf);
    let mut last = 0;
    let (mut uncompressed, mut compressed) = (None, None);
    while let Some((id, ty)) = c.field_header(&mut last)? {
        match (id, ty) {
            (2, I32) => uncompressed = Some(c.i32()?),
            (3, I32) => compressed = Some(c.i32()?),
            _ => c.skip(ty, 1)?,
        }
    }
    let size = |v: Option<i32>, what: &str| {
        let v = v.ok_or_else(|| ThriftError::Malformed(format!("it has no {what}")))?;
        u64::try_from(v).map_err(|_| ThriftError::Malformed(format!("its {what} is negative")))
    };
    Ok(Header {
        len: c.pos as u64,
        uncompressed: size(uncompressed, "uncompressed_page_size")?,
        compressed: size(compressed, "compressed_page_size")?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::thrift::STRUCT;

    /// A header: type 0 (data page), the sizes, and a data page header struct holding one i32.
    fn header(uncompressed: i32, compressed: i32) -> Vec<u8> {
        let zigzag = |v: i32| {
            let mut z = ((v << 1) ^ (v >> 31)) as u32;
            let mut out = Vec::new();
            loop {
                if z < 0x80 {
                    out.push(z as u8);
                    return out;
                }
                out.push((z as u8 & 0x7f) | 0x80);
                z >>= 7;
            }
        };
        let mut h = vec![(1 << 4) | I32];
        h.extend(zigzag(0));
        h.push((1 << 4) | I32);
        h.extend(zigzag(uncompressed));
        h.push((1 << 4) | I32);
        h.extend(zigzag(compressed));
        h.push((2 << 4) | STRUCT);
        h.push((1 << 4) | I32);
        h.extend(zigzag(7));
        h.push(0);
        h.push(0);
        h
    }

    #[test]
    fn headers_give_their_sizes_and_length() {
        let h = header(1 << 20, 300);
        let parsed = parse_header(&h).unwrap();
        assert_eq!(parsed.uncompressed, 1 << 20);
        assert_eq!(parsed.compressed, 300);
        assert_eq!(parsed.len, h.len() as u64);
        assert_eq!(parse_header(&h[..4]), Err(ThriftError::Truncated));
        assert!(matches!(
            parse_header(&header(-1, 3)),
            Err(ThriftError::Malformed(_))
        ));
    }

    #[test]
    fn a_chunk_in_memory_walks_to_the_corrupt_header() {
        let mut chunk = header(10, 3);
        chunk.extend([0; 3]);
        let second = chunk.len() as u64;
        chunk.extend(header(500, 2));
        chunk.extend([0; 2]);
        let walk = largest_page_in(&chunk, 100).unwrap();
        assert_eq!(
            walk,
            PageWalk {
                largest: 500,
                pages: 2
            }
        );
        let message = |r: Result<PageWalk, PageError>| match r {
            Err(PageError::Corrupt(why)) => why,
            other => panic!("{other:?}"),
        };
        // A page that claims more bytes than the chunk has.
        let mut past = header(10, 1000);
        past.extend([0; 5]);
        assert!(message(largest_page_in(&past, 0)).contains("past the chunk's end"));
        // A header cut off by the chunk's end, at the second page.
        let cut = &chunk[..second as usize + 4];
        assert_eq!(
            message(largest_page_in(cut, 100)),
            format!(
                "the page header at offset {} runs past the chunk's end",
                100 + second
            )
        );
        // A field of an unknown type.
        let mut bad = chunk.clone();
        bad[0] = (1 << 4) | 15;
        assert!(message(largest_page_in(&bad, 0)).contains("is corrupt"));
    }

    /// A row group of a string column with a dictionary and a nullable int64 column without
    /// one, in many small pages, snappy-compressed, written with `version`.
    fn small_pages(version: parquet::file::properties::WriterVersion) -> Vec<u8> {
        use std::sync::Arc;

        use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
        use parquet::arrow::ArrowWriter;
        use parquet::basic::Compression;
        use parquet::file::properties::WriterProperties;
        use parquet::schema::types::ColumnPath;

        let n = 20_000;
        let strings: ArrayRef = Arc::new(StringArray::from_iter_values(
            (0..n).map(|i| "x".repeat(1 + (i * 7919) % 97)),
        ));
        let ints: ArrayRef = Arc::new(Int64Array::from_iter(
            (0..n as i64).map(|i| (i % 5 != 0).then_some(i * i)),
        ));
        let batch = RecordBatch::try_from_iter([("s", strings), ("i", ints)]).unwrap();
        let props = WriterProperties::builder()
            .set_writer_version(version)
            .set_compression(Compression::SNAPPY)
            .set_data_page_size_limit(2048)
            .set_data_page_row_count_limit(700)
            .set_write_batch_size(100)
            .set_column_dictionary_enabled(ColumnPath::from("i"), false)
            .build();
        let mut out = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut out, batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        out
    }

    #[test]
    fn a_chunk_in_memory_gives_the_largest_page_its_headers_give() {
        use bytes::Bytes;
        use parquet::column::page::Page;
        use parquet::file::properties::WriterVersion;
        use parquet::file::reader::{FileReader, SerializedFileReader};

        for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
            let bytes = small_pages(version);
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("f.parquet");
            std::fs::write(&path, &bytes).unwrap();
            let file = File::open(&path).unwrap();
            let reader = SerializedFileReader::new(Bytes::from(bytes.clone())).unwrap();
            let rg = reader.get_row_group(0).unwrap();
            for (c, column) in reader.metadata().row_group(0).columns().iter().enumerate() {
                // The pages as the parquet crate reads them: each decompressed to its
                // `uncompressed_page_size`.
                let mut pages = rg.get_column_page_reader(c).unwrap();
                let (mut largest, mut count, mut dictionary, mut v2) = (0, 0, false, false);
                while let Some(page) = pages.get_next_page().unwrap() {
                    largest = largest.max(page.buffer().len() as u64);
                    count += 1;
                    dictionary |= matches!(page, Page::DictionaryPage { .. });
                    v2 |= matches!(page, Page::DataPageV2 { .. });
                }
                assert!(count > 3, "column {c}: {count} pages");
                assert_eq!(dictionary, c == 0, "column {c}");
                assert_eq!(v2, version == WriterVersion::PARQUET_2_0, "column {c}");
                let (start, len) = column.byte_range();
                let chunk = &bytes[start as usize..(start + len) as usize];
                let walk = largest_page_in(chunk, start).unwrap();
                assert_eq!(
                    walk,
                    PageWalk {
                        largest,
                        pages: count
                    },
                    "column {c}"
                );
                assert_eq!(largest_page(&file, column).unwrap(), walk, "column {c}");
                assert!(largest < len, "column {c}: snappy shrinks its pages");
            }
        }
    }
}
