//! Quoting of identifiers and literals in generated SQL.
//!
//! Sheet, column, schema and table names come from users. Every statement this
//! extension builds must get them from here, never from a bare `format!`.

/// Quote an SQL identifier.
pub fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Quote an SQL string literal. Safe whatever `standard_conforming_strings` is.
pub fn quote_literal(value: &str) -> String {
    let quoted = value.replace('\'', "''");
    if quoted.contains('\\') {
        format!("E'{}'", quoted.replace('\\', "\\\\"))
    } else {
        format!("'{quoted}'")
    }
}

/// Quote `schema.table`.
pub fn qualified(schema: &str, table: &str) -> String {
    format!("{}.{}", quote_ident(schema), quote_ident(table))
}

fn sheet_object(prefix: &str, sheet: &str) -> String {
    qualified("pgsheet", &format!("{prefix}{sheet}"))
}

pub fn overlay_table(sheet: &str) -> String {
    sheet_object("_overlay_", sheet)
}

pub fn audit_table(sheet: &str) -> String {
    sheet_object("_audit_", sheet)
}

pub fn snap_table(sheet: &str) -> String {
    sheet_object("_snap_", sheet)
}

pub fn lock_table(sheet: &str) -> String {
    sheet_object("_lock_", sheet)
}

pub fn view_name(sheet: &str) -> String {
    sheet_object("_view_", sheet)
}

pub fn pivot_view(pivot: &str) -> String {
    sheet_object("_pivot_", pivot)
}

/// At most `bytes` bytes, without splitting a character.
pub fn cut(text: &str, bytes: usize) -> &str {
    let mut end = bytes.min(text.len());
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identifiers_cannot_break_out() {
        assert_eq!(quote_ident("revenue"), "\"revenue\"");
        assert_eq!(quote_ident("a\" , (b"), "\"a\"\" , (b\"");
        assert_eq!(overlay_table("p\"x"), "\"pgsheet\".\"_overlay_p\"\"x\"");
    }

    #[test]
    fn literals_cannot_break_out() {
        assert_eq!(quote_literal("it's"), "'it''s'");
        assert_eq!(quote_literal("a\\'b"), "E'a\\\\''b'");
    }
}
