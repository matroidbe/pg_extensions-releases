//! Text in spreadsheet XML.

/// Escape for element content and attribute values.
///
/// Characters that XML cannot hold are written as `_x0001_`, and a literal
/// `_x0001_` as `_x005F_x0001_`, as the file format defines.
pub fn escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len() + 16);
    for (i, c) in text.char_indices() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\n' => out.push_str("&#10;"),
            '\t' => out.push_str("&#9;"),
            '_' if escape_at(&text[i..]).is_some() => out.push_str("_x005F_"),
            c if (c as u32) < 0x20 || matches!(c, '\u{FFFE}' | '\u{FFFF}') => {
                out.push_str(&format!("_x{:04X}_", c as u32));
            }
            c => out.push(c),
        }
    }
    out
}

/// Undo `_xHHHH_`. XML entities are the XML reader's work.
pub fn unescape(text: &str) -> String {
    if !text.contains("_x") {
        return text.to_string();
    }
    let mut units: Vec<u16> = Vec::with_capacity(text.len());
    let mut rest = text;
    while let Some(c) = rest.chars().next() {
        if let Some(unit) = escape_at(rest) {
            units.push(unit);
            rest = &rest[7..];
        } else {
            units.extend_from_slice(c.encode_utf16(&mut [0; 2]));
            rest = &rest[c.len_utf8()..];
        }
    }
    String::from_utf16_lossy(&units)
}

/// The UTF-16 unit of an `_xHHHH_` at the start of `text`.
fn escape_at(text: &str) -> Option<u16> {
    let bytes = text.as_bytes();
    if bytes.len() < 7 || !text.starts_with("_x") || bytes[6] != b'_' {
        return None;
    }
    let hex = &bytes[2..6];
    if !hex.iter().all(u8::is_ascii_hexdigit) {
        return None;
    }
    u16::from_str_radix(std::str::from_utf8(hex).ok()?, 16).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn control_characters_and_lookalikes_survive() {
        assert_eq!(
            escape("a<b & \"c\"\u{1}"),
            "a&lt;b &amp; &quot;c&quot;_x0001_"
        );
        assert_eq!(escape("_x0041_"), "_x005F_x0041_");
        for text in [
            "_x0041_",
            "\u{1}",
            "\r",
            "_x",
            "_x00_é😀",
            "__x0041__",
            "_xzzzz_",
        ] {
            assert_eq!(unescape(&escape(text)), text);
        }
        assert_eq!(unescape("a_x000D_b"), "a\rb");
    }
}
