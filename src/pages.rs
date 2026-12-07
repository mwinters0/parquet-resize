//! Page sizes from page headers (`docs/spec.md`, "Memory and threads", "Decoding").
//!
//! A footer bounds a chunk's pages only by the chunk's `total_uncompressed_size`, and the offset
//! index records pages' compressed sizes only (`findings.md`). Where that bound is too coarse,
//! [`largest_page`] walks the chunk's page headers: it reads each header (a few bytes at the
//! page's start), takes its `uncompressed_page_size`, and skips the page's
//! `compressed_page_size` bytes to the next header, in file order. No page's data is read.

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

/// Walks the page headers of `column`, a chunk of `file`, and returns its largest page. Fails,
/// saying why, if a header can't be read or the pages don't fill the chunk exactly.
pub fn largest_page(file: &File, column: &ColumnChunkMetaData) -> Result<PageWalk, String> {
    let (start, len) = column.byte_range();
    let end = start.checked_add(len).ok_or("its byte range overflows")?;
    let mut at = start;
    let mut walk = PageWalk {
        largest: 0,
        pages: 0,
    };
    let mut buf = Vec::new();
    while at < end {
        let left = end - at;
        let mut want = FIRST_READ.min(left);
        let header = loop {
            buf.resize(want as usize, 0);
            file.read_exact_at(&mut buf, at)
                .map_err(|e| format!("can't read the page header at offset {at}: {e}"))?;
            match parse_header(&buf) {
                Ok(h) => break h,
                Err(ThriftError::Truncated) if want < left => want = (want * 4).min(left),
                Err(e) => return Err(format!("the page header at offset {at} is corrupt: {e}")),
            }
        };
        walk.largest = walk.largest.max(header.uncompressed);
        walk.pages += 1;
        at = at
            .checked_add(header.len + header.compressed)
            .ok_or("a page size overflows")?;
    }
    if at != end {
        return Err(format!(
            "its pages run to offset {at}, past the chunk's end at {end}"
        ));
    }
    Ok(walk)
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
}
