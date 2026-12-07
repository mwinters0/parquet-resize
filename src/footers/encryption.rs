//! Finding encryption in a plaintext footer.
//!
//! A file with an encrypted footer ends in `PARE` and is refused on that alone. A file in
//! plaintext-footer mode ends in `PAR1`, but its `FileMetaData` carries an
//! `encryption_algorithm` (field 8) or `footer_signing_key_metadata` (field 9), and its
//! encrypted column chunks carry `crypto_metadata` (field 8) or `encrypted_column_metadata`
//! (field 9). The `parquet` crate built without its `encryption` feature skips those fields
//! silently, so this module walks the footer's Thrift compact encoding ([`crate::thrift`]) for them: the top-level
//! fields, and each `RowGroup`'s `ColumnChunk`s. Everything else is skipped by type.

/// Where a footer shows encryption.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Encryption {
    /// The file metadata names an encryption algorithm or a footer signing key.
    File,
    /// A column chunk's metadata is encrypted.
    Column { row_group: usize, column: usize },
}

use crate::thrift::{Cursor, LIST, STRUCT};

/// Scans a serialized `FileMetaData` (the footer without its trailing length and magic) for
/// encryption. Fails if the bytes are not a well-formed Thrift struct as far as it reads.
pub(super) fn find(footer: &[u8]) -> Result<Option<Encryption>, String> {
    find_in(&mut Cursor::new(footer)).map_err(|e| e.to_string())
}

fn find_in(c: &mut Cursor) -> Result<Option<Encryption>, crate::thrift::ThriftError> {
    let mut last = 0;
    while let Some((id, ty)) = c.field_header(&mut last)? {
        match (id, ty) {
            (8 | 9, _) => return Ok(Some(Encryption::File)),
            (4, LIST) => {
                let (n, elem) = c.list_header()?;
                for row_group in 0..n {
                    if elem != STRUCT {
                        c.skip_element(elem, 1)?;
                    } else if let Some(column) = read_row_group(c)? {
                        return Ok(Some(Encryption::Column { row_group, column }));
                    }
                }
            }
            _ => c.skip(ty, 1)?,
        }
    }
    Ok(None)
}

/// Reads a `RowGroup`, returning the first of its columns whose chunk is encrypted.
fn read_row_group(c: &mut Cursor) -> Result<Option<usize>, crate::thrift::ThriftError> {
    let mut last = 0;
    let mut found = None;
    while let Some((id, ty)) = c.field_header(&mut last)? {
        if id == 1 && ty == LIST {
            let (n, elem) = c.list_header()?;
            for column in 0..n {
                if elem != STRUCT {
                    c.skip_element(elem, 3)?;
                } else if read_column_chunk(c)? && found.is_none() {
                    found = Some(column);
                }
            }
        } else {
            c.skip(ty, 2)?;
        }
    }
    Ok(found)
}

/// Reads a `ColumnChunk`, returning whether it carries encryption metadata.
fn read_column_chunk(c: &mut Cursor) -> Result<bool, crate::thrift::ThriftError> {
    let mut last = 0;
    let mut encrypted = false;
    while let Some((id, ty)) = c.field_header(&mut last)? {
        encrypted |= id == 8 || id == 9;
        c.skip(ty, 3)?;
    }
    Ok(encrypted)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::thrift::{BINARY, BOOL_TRUE, DOUBLE, I32, I64, MAP};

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
