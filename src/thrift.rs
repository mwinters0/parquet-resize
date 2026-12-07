//! A reader for Thrift's compact protocol, for the few Parquet structures this crate reads
//! itself: a footer's encryption fields ([`crate::footers`]) and page headers
//! ([`crate::pages`]). The `parquet` crate's own Thrift reader is not public (`findings.md`).
//! It reads field headers, integers and list headers, and skips everything else by type.

use std::fmt;

// Thrift compact-protocol type codes.
pub(crate) const BOOL_TRUE: u8 = 1;
pub(crate) const BOOL_FALSE: u8 = 2;
pub(crate) const BYTE: u8 = 3;
pub(crate) const I16: u8 = 4;
pub(crate) const I32: u8 = 5;
pub(crate) const I64: u8 = 6;
pub(crate) const DOUBLE: u8 = 7;
pub(crate) const BINARY: u8 = 8;
pub(crate) const LIST: u8 = 9;
pub(crate) const SET: u8 = 10;
pub(crate) const MAP: u8 = 11;
pub(crate) const STRUCT: u8 = 12;
pub(crate) const UUID: u8 = 13;

/// Nesting deeper than this is refused as corrupt; Parquet's structures nest a few levels.
const MAX_DEPTH: u32 = 64;

/// Why Thrift bytes can't be read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ThriftError {
    /// The bytes end in the middle of a value: more may make it whole.
    Truncated,
    /// The bytes are not well-formed.
    Malformed(String),
}

impl fmt::Display for ThriftError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ThriftError::Truncated => f.write_str("the data ends in the middle of a value"),
            ThriftError::Malformed(why) => f.write_str(why),
        }
    }
}

fn malformed(why: impl Into<String>) -> ThriftError {
    ThriftError::Malformed(why.into())
}

/// A position in Thrift compact-protocol bytes.
pub(crate) struct Cursor<'a> {
    pub buf: &'a [u8],
    pub pos: usize,
}

impl<'a> Cursor<'a> {
    pub fn new(buf: &'a [u8]) -> Self {
        Cursor { buf, pos: 0 }
    }

    pub fn byte(&mut self) -> Result<u8, ThriftError> {
        let b = *self.buf.get(self.pos).ok_or(ThriftError::Truncated)?;
        self.pos += 1;
        Ok(b)
    }

    pub fn advance(&mut self, n: u64) -> Result<(), ThriftError> {
        let end = usize::try_from(n)
            .ok()
            .and_then(|n| self.pos.checked_add(n))
            .ok_or_else(|| malformed("a length is too large"))?;
        if end > self.buf.len() {
            return Err(ThriftError::Truncated);
        }
        self.pos = end;
        Ok(())
    }

    pub fn varint(&mut self) -> Result<u64, ThriftError> {
        let mut value = 0u64;
        for shift in (0..64).step_by(7) {
            let b = self.byte()?;
            value |= u64::from(b & 0x7f) << shift;
            if b & 0x80 == 0 {
                return Ok(value);
            }
        }
        Err(malformed("a varint is too long"))
    }

    /// A zigzag-encoded `i32`.
    pub fn i32(&mut self) -> Result<i32, ThriftError> {
        let z = self.varint()?;
        let v = (z >> 1) as i64 ^ -((z & 1) as i64);
        i32::try_from(v).map_err(|_| malformed("an i32 is out of range"))
    }

    /// The next field's id and type, or `None` at the struct's end.
    pub fn field_header(&mut self, last: &mut i16) -> Result<Option<(i16, u8)>, ThriftError> {
        let b = self.byte()?;
        if b == 0 {
            return Ok(None);
        }
        let ty = b & 0x0f;
        let delta = i16::from(b >> 4);
        let id = if delta == 0 {
            let z = self.varint()?;
            i16::try_from((z >> 1) as i64 ^ -((z & 1) as i64))
                .map_err(|_| malformed("bad field id"))?
        } else {
            last.checked_add(delta)
                .ok_or_else(|| malformed("bad field id"))?
        };
        *last = id;
        Ok(Some((id, ty)))
    }

    pub fn list_header(&mut self) -> Result<(usize, u8), ThriftError> {
        let b = self.byte()?;
        let n = match b >> 4 {
            15 => self.varint()?,
            n => u64::from(n),
        };
        let n = usize::try_from(n).map_err(|_| malformed("a list is too long"))?;
        Ok((n, b & 0x0f))
    }

    pub fn skip(&mut self, ty: u8, depth: u32) -> Result<(), ThriftError> {
        if depth > MAX_DEPTH {
            return Err(malformed("the structure nests too deeply"));
        }
        match ty {
            BOOL_TRUE | BOOL_FALSE => Ok(()),
            BYTE => self.advance(1),
            I16 | I32 | I64 => self.varint().map(drop),
            DOUBLE => self.advance(8),
            BINARY => {
                let n = self.varint()?;
                self.advance(n)
            }
            LIST | SET => {
                let (n, elem) = self.list_header()?;
                (0..n).try_for_each(|_| self.skip_element(elem, depth + 1))
            }
            MAP => {
                let n = self.varint()?;
                if n > 0 {
                    let kv = self.byte()?;
                    for _ in 0..n {
                        self.skip_element(kv >> 4, depth + 1)?;
                        self.skip_element(kv & 0x0f, depth + 1)?;
                    }
                }
                Ok(())
            }
            STRUCT => {
                let mut last = 0;
                while let Some((_, t)) = self.field_header(&mut last)? {
                    self.skip(t, depth + 1)?;
                }
                Ok(())
            }
            UUID => self.advance(16),
            t => Err(malformed(format!("unknown Thrift type {t}"))),
        }
    }

    /// Skips a list, set or map element: booleans there take a byte each.
    pub fn skip_element(&mut self, ty: u8, depth: u32) -> Result<(), ThriftError> {
        match ty {
            BOOL_TRUE | BOOL_FALSE => self.advance(1),
            t => self.skip(t, depth),
        }
    }
}
