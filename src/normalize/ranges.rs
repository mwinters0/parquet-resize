//! Byte ranges of an input held in memory, for a decode run staged from them (`docs/spec.md`,
//! "Re-encoding", "Pass 1"): the reader thread reads a run's column chunks (and the bloom
//! filters a codec change carries) into memory, and the worker that stages the run decodes
//! them through [`ByteRanges`], a [`ChunkReader`] that serves reads inside those ranges and
//! fails any other, so a read the plan didn't foresee is an error, not a silent read of the
//! file.

use std::fs::File;
use std::io;
use std::ops::Range;
use std::os::unix::fs::FileExt;
use std::sync::Arc;

use bytes::{Buf, Bytes};
use parquet::errors::{ParquetError, Result};
use parquet::file::reader::{ChunkReader, Length};

/// Ranges of a file's bytes, in memory, at their offsets in the file. Cloning shares them.
#[derive(Debug, Clone)]
pub struct ByteRanges {
    /// The file's length.
    len: u64,
    /// Each range's offset and bytes, in offset order, none overlapping another.
    ranges: Arc<Vec<(u64, Bytes)>>,
}

impl ByteRanges {
    /// The ranges `ranges` (offset, bytes) of a file of `len` bytes. Panics unless they are in
    /// offset order and don't overlap.
    pub fn new(len: u64, ranges: Vec<(u64, Bytes)>) -> Self {
        assert!(
            ranges
                .windows(2)
                .all(|w| w[0].0 + w[0].1.len() as u64 <= w[1].0),
            "ranges in order, not overlapping"
        );
        ByteRanges {
            len,
            ranges: Arc::new(ranges),
        }
    }

    /// The bytes held.
    pub fn bytes(&self) -> u64 {
        self.ranges.iter().map(|(_, b)| b.len() as u64).sum()
    }

    /// The bytes from `start` to the end of the range holding `start`, or `None` if no range
    /// holds it. A range's end holds an empty read.
    fn from(&self, start: u64) -> Option<Bytes> {
        let k = self.ranges.partition_point(|(at, _)| *at <= start);
        let (at, bytes) = self.ranges.get(k.checked_sub(1)?)?;
        let skip = usize::try_from(start - at).ok()?;
        (skip <= bytes.len()).then(|| bytes.slice(skip..))
    }

    fn outside(&self, start: u64, length: usize) -> ParquetError {
        ParquetError::General(format!(
            "bytes {start}..{} were not read into memory for this run",
            start.saturating_add(length as u64)
        ))
    }
}

impl Length for ByteRanges {
    fn len(&self) -> u64 {
        self.len
    }
}

impl ChunkReader for ByteRanges {
    type T = bytes::buf::Reader<Bytes>;

    /// A reader from `start` to the end of the range holding it: reading past that end reads
    /// nothing more, as at the end of a file.
    fn get_read(&self, start: u64) -> Result<Self::T> {
        self.from(start)
            .map(Buf::reader)
            .ok_or_else(|| self.outside(start, 0))
    }

    fn get_bytes(&self, start: u64, length: usize) -> Result<Bytes> {
        match self.from(start) {
            Some(bytes) if bytes.len() >= length => Ok(bytes.slice(..length)),
            _ => Err(self.outside(start, length)),
        }
    }
}

/// `ranges` merged where they overlap or touch, in offset order.
pub fn merge(mut ranges: Vec<Range<u64>>) -> Vec<Range<u64>> {
    ranges.retain(|r| r.start < r.end);
    ranges.sort_by_key(|r| r.start);
    let mut merged: Vec<Range<u64>> = Vec::with_capacity(ranges.len());
    for r in ranges {
        match merged.last_mut() {
            Some(last) if r.start <= last.end => last.end = last.end.max(r.end),
            _ => merged.push(r),
        }
    }
    merged
}

/// The most read from a file at once: between reads, `check` is called, so a stop is seen
/// within one.
const READ_PIECE: usize = 16 << 20;

/// Reads `ranges` (in offset order, not overlapping: [`merge`]) of `file`, of `len` bytes,
/// into memory, calling `check` before each piece of at most [`READ_PIECE`] bytes.
pub fn read(
    file: &File,
    len: u64,
    ranges: &[Range<u64>],
    check: &mut dyn FnMut() -> std::result::Result<(), crate::error::Error>,
    fail: &dyn Fn(io::Error) -> crate::error::Error,
) -> std::result::Result<ByteRanges, crate::error::Error> {
    let mut read = Vec::with_capacity(ranges.len());
    for r in ranges {
        let size = usize::try_from(r.end - r.start)
            .map_err(|_| fail(io::Error::other("range too large")))?;
        let mut buf = vec![0u8; size];
        let mut done = 0;
        while done < size {
            check()?;
            let piece = (size - done).min(READ_PIECE);
            file.read_exact_at(&mut buf[done..done + piece], r.start + done as u64)
                .map_err(fail)?;
            done += piece;
        }
        read.push((r.start, Bytes::from(buf)));
    }
    Ok(ByteRanges::new(len, read))
}

#[cfg(test)]
mod tests {
    use std::io::Read;

    use super::*;

    fn ranges() -> ByteRanges {
        // A file of 100 bytes, of which 10..20 and 40..45 are held.
        ByteRanges::new(
            100,
            vec![
                (10, Bytes::from((10u8..20).collect::<Vec<_>>())),
                (40, Bytes::from((40u8..45).collect::<Vec<_>>())),
            ],
        )
    }

    #[test]
    fn reads_inside_a_range_are_served() {
        let r = ranges();
        assert_eq!(r.len(), 100);
        assert_eq!(r.bytes(), 15);
        assert_eq!(
            &r.get_bytes(10, 10).unwrap()[..],
            &(10u8..20).collect::<Vec<_>>()[..]
        );
        assert_eq!(&r.get_bytes(12, 3).unwrap()[..], &[12, 13, 14]);
        assert_eq!(&r.get_bytes(44, 1).unwrap()[..], &[44]);
        assert!(r.get_bytes(20, 0).unwrap().is_empty());
        let mut out = Vec::new();
        r.get_read(17).unwrap().read_to_end(&mut out).unwrap();
        assert_eq!(out, [17, 18, 19]);
    }

    #[test]
    fn reads_outside_the_ranges_fail() {
        let r = ranges();
        for (start, len) in [
            (0, 1),
            (9, 2),
            (15, 6),
            (20, 1),
            (30, 5),
            (44, 2),
            (45, 1),
            (99, 1),
        ] {
            let err = r.get_bytes(start, len).unwrap_err();
            assert!(
                err.to_string().contains("were not read into memory"),
                "{start}+{len}: {err}"
            );
        }
        for start in [0, 9, 21, 39, 46, 100] {
            assert!(r.get_read(start).is_err(), "{start}");
        }
    }

    #[test]
    fn ranges_merge_where_they_touch_or_overlap() {
        assert_eq!(
            merge(vec![30..40, 0..10, 10..12, 5..8, 41..41, 39..50, 60..61]),
            [0..12, 30..50, 60..61]
        );
    }

    #[test]
    fn ranges_are_read_from_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f");
        std::fs::write(&path, (0u8..100).collect::<Vec<_>>()).unwrap();
        let file = File::open(&path).unwrap();
        let mut checks = 0;
        let r = read(
            &file,
            100,
            &[3..7, 50..60],
            &mut || {
                checks += 1;
                Ok(())
            },
            &|e| crate::error::Error::io("can't read", &path, e),
        )
        .unwrap();
        assert_eq!(checks, 2);
        assert_eq!(&r.get_bytes(3, 4).unwrap()[..], &[3, 4, 5, 6]);
        assert_eq!(&r.get_bytes(55, 5).unwrap()[..], &[55, 56, 57, 58, 59]);
        assert!(r.get_bytes(7, 1).is_err());
        let past_the_end = [80..90, 95..110];
        let err = read(&file, 100, &past_the_end, &mut || Ok(()), &|e| {
            crate::error::Error::io("can't read", &path, e)
        })
        .unwrap_err();
        assert_eq!(err.exit_code(), 5);
    }
}
