//! Finding encryption in a plaintext footer.
//!
//! A file with an encrypted footer ends in `PARE` and is refused on that alone. A file in
//! plaintext-footer mode ends in `PAR1`, but its `FileMetaData` carries an
//! `encryption_algorithm` (field 8) or `footer_signing_key_metadata` (field 9), and its
//! encrypted column chunks carry `crypto_metadata` (field 8) or `encrypted_column_metadata`
//! (field 9). The `parquet` crate built without its `encryption` feature skips those fields
//! silently, so this module walks the footer's Thrift compact encoding for them: the top-level
//! fields, and each `RowGroup`'s `ColumnChunk`s. Everything else is skipped by type.

/// Where a footer shows encryption.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Encryption {
    /// The file metadata names an encryption algorithm or a footer signing key.
    File,
    /// A column chunk's metadata is encrypted.
    Column { row_group: usize, column: usize },
}

// Thrift compact-protocol type codes.
const BOOL_TRUE: u8 = 1;
const BOOL_FALSE: u8 = 2;
const BYTE: u8 = 3;
const I16: u8 = 4;
const I32: u8 = 5;
const I64: u8 = 6;
const DOUBLE: u8 = 7;
const BINARY: u8 = 8;
const LIST: u8 = 9;
const SET: u8 = 10;
const MAP: u8 = 11;
const STRUCT: u8 = 12;
const UUID: u8 = 13;

/// Nesting deeper than this is refused as corrupt; Parquet's footer nests a few levels.
const MAX_DEPTH: u32 = 64;

/// Scans a serialized `FileMetaData` (the footer without its trailing length and magic) for
/// encryption. Fails if the bytes are not a well-formed Thrift struct as far as it reads.
pub(super) fn find(footer: &[u8]) -> Result<Option<Encryption>, String> {
    let mut c = Cursor {
        buf: footer,
        pos: 0,
    };
    let mut last = 0;
    while let Some((id, ty)) = c.field_header(&mut last)? {
        match (id, ty) {
            (8 | 9, _) => return Ok(Some(Encryption::File)),
            (4, LIST) => {
                let (n, elem) = c.list_header()?;
                for row_group in 0..n {
                    if elem != STRUCT {
                        c.skip_element(elem, 1)?;
                    } else if let Some(column) = c.row_group()? {
                        return Ok(Some(Encryption::Column { row_group, column }));
                    }
                }
            }
            _ => c.skip(ty, 1)?,
        }
    }
    Ok(None)
}

struct Cursor<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl Cursor<'_> {
    fn byte(&mut self) -> Result<u8, String> {
        let b = *self
            .buf
            .get(self.pos)
            .ok_or("the footer ends in the middle of a value")?;
        self.pos += 1;
        Ok(b)
    }

    fn advance(&mut self, n: u64) -> Result<(), String> {
        let end = usize::try_from(n)
            .ok()
            .and_then(|n| self.pos.checked_add(n))
            .filter(|&end| end <= self.buf.len())
            .ok_or("the footer ends in the middle of a value")?;
        self.pos = end;
        Ok(())
    }

    fn varint(&mut self) -> Result<u64, String> {
        let mut value = 0u64;
        for shift in (0..64).step_by(7) {
            let b = self.byte()?;
            value |= u64::from(b & 0x7f) << shift;
            if b & 0x80 == 0 {
                return Ok(value);
            }
        }
        Err("a varint in the footer is too long".into())
    }

    /// The next field's id and type, or `None` at the struct's end.
    fn field_header(&mut self, last: &mut i16) -> Result<Option<(i16, u8)>, String> {
        let b = self.byte()?;
        if b == 0 {
            return Ok(None);
        }
        let ty = b & 0x0f;
        let delta = i16::from(b >> 4);
        let id = if delta == 0 {
            let z = self.varint()?;
            // zigzag
            i16::try_from((z >> 1) as i64 ^ -((z & 1) as i64)).map_err(|_| "bad field id")?
        } else {
            last.checked_add(delta).ok_or("bad field id")?
        };
        *last = id;
        Ok(Some((id, ty)))
    }

    fn list_header(&mut self) -> Result<(usize, u8), String> {
        let b = self.byte()?;
        let n = match b >> 4 {
            15 => self.varint()?,
            n => u64::from(n),
        };
        let n = usize::try_from(n).map_err(|_| "a list in the footer is too long")?;
        Ok((n, b & 0x0f))
    }

    fn skip(&mut self, ty: u8, depth: u32) -> Result<(), String> {
        if depth > MAX_DEPTH {
            return Err("the footer nests too deeply".into());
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
            t => Err(format!("unknown Thrift type {t} in the footer")),
        }
    }

    /// Skips a list, set or map element: booleans there take a byte each.
    fn skip_element(&mut self, ty: u8, depth: u32) -> Result<(), String> {
        match ty {
            BOOL_TRUE | BOOL_FALSE => self.advance(1),
            t => self.skip(t, depth),
        }
    }

    /// Reads a `RowGroup`, returning the first of its columns whose chunk is encrypted.
    fn row_group(&mut self) -> Result<Option<usize>, String> {
        let mut last = 0;
        let mut found = None;
        while let Some((id, ty)) = self.field_header(&mut last)? {
            if id == 1 && ty == LIST {
                let (n, elem) = self.list_header()?;
                for column in 0..n {
                    if elem != STRUCT {
                        self.skip_element(elem, 3)?;
                    } else if self.column_chunk()? && found.is_none() {
                        found = Some(column);
                    }
                }
            } else {
                self.skip(ty, 2)?;
            }
        }
        Ok(found)
    }

    /// Reads a `ColumnChunk`, returning whether it carries encryption metadata.
    fn column_chunk(&mut self) -> Result<bool, String> {
        let mut last = 0;
        let mut encrypted = false;
        while let Some((id, ty)) = self.field_header(&mut last)? {
            encrypted |= id == 8 || id == 9;
            self.skip(ty, 3)?;
        }
        Ok(encrypted)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A short-form field header.
    fn field(delta: u8, ty: u8) -> u8 {
        (delta << 4) | ty
    }

    #[test]
    fn plain_footers_have_no_encryption() {
        // version: i32 = 2; schema: list<struct>[1] = {name: binary "s"}; num_rows: i64 = 3;
        // row_groups: list<struct>[1] = {columns: list<struct>[1] = {file_offset: i64 = 4}};
        // created_by: binary "x"; stop
        let footer = [
            field(1, I32),
            4,
            field(1, LIST),
            0x10 | STRUCT,
            field(4, BINARY),
            1,
            b's',
            0,
            field(1, I64),
            6,
            field(1, LIST),
            0x10 | STRUCT,
            field(1, LIST),
            0x10 | STRUCT,
            field(2, I64),
            8,
            0,
            0,
            field(2, BINARY),
            1,
            b'x',
            0,
        ];
        assert_eq!(find(&footer), Ok(None));
    }

    #[test]
    fn an_encryption_algorithm_is_found() {
        // version, then field 8 (long form): struct { 1: struct {} } (AES_GCM_V1); stop
        let footer = [field(1, I32), 4, STRUCT, 16, field(1, STRUCT), 0, 0, 0];
        assert_eq!(find(&footer), Ok(Some(Encryption::File)));
    }

    #[test]
    fn an_encrypted_column_chunk_is_found() {
        // row_groups (field 4, long form): [ {columns: [ {file_offset}, {file_offset,
        // crypto_metadata: struct { 1: struct {} } } ]} ]
        let footer = [
            LIST,
            8,
            0x10 | STRUCT,
            field(1, LIST),
            0x20 | STRUCT,
            field(2, I64),
            2,
            0,
            field(2, I64),
            2,
            field(6, STRUCT),
            field(1, STRUCT),
            0,
            0,
            0,
            0,
            0,
        ];
        assert_eq!(
            find(&footer),
            Ok(Some(Encryption::Column {
                row_group: 0,
                column: 1
            }))
        );
    }

    #[test]
    fn maps_sets_and_booleans_are_skipped() {
        // 1: map<i32, bool> {1: true}; 2: list<bool> [true, false]; 3: bool true; 4: double
        let footer = [
            field(1, MAP),
            1,
            (I32 << 4) | BOOL_TRUE,
            2,
            1,
            field(1, LIST),
            0x20 | BOOL_TRUE,
            1,
            2,
            field(1, BOOL_TRUE),
            field(1, DOUBLE),
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
        ];
        assert_eq!(find(&footer), Ok(None));
    }

    #[test]
    fn truncated_footers_are_errors() {
        assert!(find(&[field(1, BINARY), 5, b'a']).is_err());
        assert!(find(&[field(1, I32)]).is_err());
        assert!(find(&[]).is_err());
        assert!(find(&[field(1, 15)]).is_err());
    }
}
