//! Reader and writer for the parts of `.xlsx` files that pg_sheet uses.
//!
//! - [`write()`]: one worksheet holding one Excel Table
//! - [`read()`]: cells, formulas and tables of every worksheet
//! - [`refs`]: references between table columns in formulas
//!
//! No Postgres here, so everything is covered by plain unit tests.

pub mod chart;
pub mod pivot;
mod read;
pub mod refs;
mod text;
mod write;

pub use read::{read, DefinedName, Formula, ReadCell, Sheet, Table, Workbook};
pub use write::{write, Column, Format, NamedValue, OutCell, TableFile};

/// Excel's last row.
pub const MAX_ROWS: usize = 1_048_576;
/// Excel's last column, XFD.
pub const MAX_COLUMNS: usize = 16_384;
/// The longest text Excel keeps in a cell, in UTF-16 units.
pub const MAX_TEXT: usize = 32_767;

/// What a cell holds.
#[derive(Debug, Clone, PartialEq, Default)]
pub enum Value {
    #[default]
    Empty,
    Number(f64),
    Text(String),
    Bool(bool),
    /// `#DIV/0!` etc.
    Error(String),
}

/// `0` is A, `26` is AA.
pub fn column_letters(mut index: usize) -> String {
    let mut letters = Vec::new();
    loop {
        letters.push(b'A' + (index % 26) as u8);
        if index < 26 {
            break;
        }
        index = index / 26 - 1;
    }
    letters.iter().rev().map(|&b| b as char).collect()
}

/// `B7` as zero-based (row, column).
pub fn parse_cell(reference: &str) -> Option<(usize, usize)> {
    let split = reference.find(|c: char| c.is_ascii_digit())?;
    let (letters, digits) = reference.split_at(split);
    if letters.is_empty() || letters.len() > 3 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let mut column = 0;
    for b in letters.bytes() {
        if !b.is_ascii_alphabetic() {
            return None;
        }
        column = column * 26 + usize::from(b.to_ascii_uppercase() - b'A') + 1;
    }
    let row: usize = digits.parse().ok()?;
    (1..=MAX_ROWS)
        .contains(&row)
        .then_some(())
        .filter(|()| column <= MAX_COLUMNS)
        .map(|()| (row - 1, column - 1))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cell_names() {
        for (index, name) in [(0, "A"), (25, "Z"), (26, "AA"), (701, "ZZ"), (16383, "XFD")] {
            assert_eq!(column_letters(index), name);
            assert_eq!(parse_cell(&format!("{name}3")), Some((2, index)));
        }
        for bad in ["", "A", "7", "A0", "XFE1", "A1048577", "A1B", "AAAA1", "é1"] {
            assert_eq!(parse_cell(bad), None, "{bad}");
        }
    }
}

#[cfg(test)]
#[path = "tests.rs"]
mod file_tests;

/// The same file with one text part changed by `edit`, as another program
/// would save it. For tests of what comes back from such programs.
pub fn change_part(
    file: &[u8],
    part: &str,
    edit: impl Fn(String) -> String,
) -> Result<Vec<u8>, String> {
    use std::io::{Cursor, Read, Write};
    let mut zip = zip::ZipArchive::new(Cursor::new(file)).map_err(|e| e.to_string())?;
    let mut out = zip::ZipWriter::new(Cursor::new(Vec::new()));
    for i in 0..zip.len() {
        let mut entry = zip.by_index(i).map_err(|e| e.to_string())?;
        let mut text = String::new();
        entry.read_to_string(&mut text).map_err(|e| e.to_string())?;
        let name = entry.name().to_string();
        out.start_file(&name, zip::write::SimpleFileOptions::default())
            .map_err(|e| e.to_string())?;
        let text = if name == part { edit(text) } else { text };
        out.write_all(text.as_bytes()).map_err(|e| e.to_string())?;
    }
    Ok(out.finish().map_err(|e| e.to_string())?.into_inner())
}
