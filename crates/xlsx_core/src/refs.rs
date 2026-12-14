//! References between the columns of a table, in formulas.
//!
//! The file has `pipeline[[#This Row],[revenue]]` or `C2`; pg_sheet has
//! `{revenue}`.

use crate::{parse_cell, Formula};

/// Characters that a column name escapes with `'` inside brackets.
const ESCAPED: [char; 5] = ['[', ']', '#', '\'', '@'];

/// `column` in the formula's own row, as written to a file.
pub fn this_row(table: &str, column: &str) -> String {
    format!("{table}[[#This Row],[{}]]", escaped(column))
}

fn escaped(column: &str) -> String {
    let mut name = String::with_capacity(column.len());
    for c in column.chars() {
        if ESCAPED.contains(&c) {
            name.push('\'');
        }
        name.push(c);
    }
    name
}

/// Whole columns, next to each other in the file.
pub fn whole(table: &str, columns: &[String]) -> String {
    match columns {
        [one] => format!("{table}[{}]", escaped(one)),
        [first, .., last] => format!("{table}[[{}]:[{}]]", escaped(first), escaped(last)),
        [] => format!("{table}[]"),
    }
}

/// Whole columns of a table, by name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Area {
    /// `None` is the formula's own table.
    pub table: Option<String>,
    pub columns: Vec<String>,
}

impl Area {
    /// In pg_sheet's notation: `{{revenue}}` or `{{prices}{sku}{price}}`.
    fn stored(&self) -> String {
        let columns: String = self.columns.iter().map(|c| format!("{{{c}}}")).collect();
        match &self.table {
            None if self.columns.len() == 1 => format!("{{{columns}}}"),
            table => format!("{{{{{}}}{columns}}}", table.as_deref().unwrap_or_default()),
        }
    }
}

/// What a file says about whole columns, to be turned into an [`Area`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Whole {
    /// `Prices[sku]`, `Prices[[sku]:[price]]` or `Prices`.
    Table {
        table: Option<String>,
        columns: Columns,
    },
    /// `Prices!$A$2:$C$90` or `A:C`: zero-based rows, if any, and columns.
    Cells {
        sheet: Option<String>,
        rows: Option<(usize, usize)>,
        columns: (usize, usize),
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Columns {
    All,
    List(Vec<String>),
    Span(String, String),
}

/// A single value that is not in the formula's own row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outside {
    /// `$H$1` or `Inputs!B2`, zero-based.
    Cell {
        sheet: Option<String>,
        row: usize,
        column: usize,
    },
    /// `vat_rate`, or `Inputs!vat_rate`.
    Name { sheet: Option<String>, name: String },
}

/// The cell that `Inputs!$B$2` means: worksheet, row and column. `None` if it
/// is anything else, or moves along with the cell that uses it.
pub fn single_cell(text: &str) -> Option<(Option<String>, usize, usize)> {
    let chars: Vec<char> = text.trim().chars().collect();
    let (sheet, start) = if chars.first() == Some(&'\'') {
        let (sheet, next) = quoted_sheet(&chars, 0).ok()?;
        (Some(sheet), next)
    } else {
        match chars.iter().position(|c| *c == '!') {
            Some(end) => (Some(chars[..end].iter().collect()), end + 1),
            None => (None, 0),
        }
    };
    let (cell, end) = word(&chars, start);
    let corner = corner(&cell).filter(|_| end == chars.len())?;
    match (corner.row?, corner.column) {
        ((row, true), (column, true)) => Some((sheet, row, column)),
        _ => None,
    }
}

/// Whether Excel accepts `name` for a cell: not `Q1`, `R` or `TRUE`.
pub fn is_name(name: &str) -> bool {
    let mut chars = name.chars();
    let starts = chars.next().is_some_and(|c| c.is_alphabetic() || c == '_');
    let upper = name.to_ascii_uppercase();
    starts
        && chars.all(|c| c.is_alphanumeric() || matches!(c, '_' | '.'))
        && name.encode_utf16().count() <= 255
        && parse_cell(name).is_none()
        && !matches!(upper.as_str(), "R" | "C" | "RC" | "TRUE" | "FALSE")
        && !crate::write::is_r1c1(name)
}

/// Functions that take any number of cells, so that a range in the own row can
/// be written out: `SUM(C2:E2)` is `SUM({jan},{feb},{mar})`.
const VARIADIC: [&str; 24] = [
    "SUM", "MIN", "MAX", "AVERAGE", "COUNT", "COUNTA", "PRODUCT", "MEDIAN", "AND", "OR", "XOR",
    "CONCAT", "SUMSQ", "AVERAGEA", "MINA", "MAXA", "STDEV", "STDEV.S", "STDEV.P", "VAR", "VAR.S",
    "VAR.P", "GEOMEAN", "HARMEAN",
];

/// `column` as people write it in Excel: `[@revenue]`, `[@[unit price]]`.
pub fn short(column: &str) -> String {
    if !column.is_empty() && column.chars().all(|c| c.is_alphanumeric() || c == '_') {
        format!("[@{column}]")
    } else {
        let full = this_row("", column);
        format!("[@{}", full.trim_start_matches("[[#This Row],"))
    }
}

/// A formula in pg_sheet's notation as people write it in Excel: own cells as
/// [`short`] references, whole columns as `[revenue]` or `prices[sku]`, named
/// values without their `$`.
pub fn to_short(formula: &str) -> String {
    let mut out = String::with_capacity(formula.len());
    let mut rest = formula;
    while let Some(start) = rest.find(['"', '{', '$']) {
        out.push_str(&rest[..start]);
        rest = &rest[start..];
        let done = if let Some(text) = rest.strip_prefix('"') {
            text.find('"').map(|end| {
                out.push_str(&rest[..end + 2]);
                end + 2
            })
        } else if rest.starts_with('$') {
            Some(1)
        } else if rest.starts_with("{{") {
            rest.find("}}").map(|end| {
                let mut groups: Vec<&str> = rest[2..end].split("}{").collect();
                let table = if groups.len() > 1 {
                    groups.remove(0)
                } else {
                    ""
                };
                out.push_str(&match groups.as_slice() {
                    [one] => format!("{table}[{}]", escaped(one)),
                    many => {
                        let list: Vec<String> =
                            many.iter().map(|c| format!("[{}]", escaped(c))).collect();
                        format!("{table}[{}]", list.join(","))
                    }
                });
                end + 2
            })
        } else {
            rest.find('}').map(|end| {
                out.push_str(&short(rest[1..end].trim()));
                end + 1
            })
        };
        match done {
            Some(length) => rest = &rest[length..],
            None => break,
        }
    }
    out + rest
}

/// Where a formula stands and what its references can mean.
pub struct Context<'a> {
    /// Name of the table the cell is in.
    pub table: &'a str,
    /// Zero-based position of the cell.
    pub row: usize,
    pub column: usize,
    /// Our name for the table's column in a worksheet column.
    pub at: &'a dyn Fn(usize) -> Option<String>,
    /// Our name for the column with this header.
    pub named: &'a dyn Fn(&str) -> Option<String>,
    /// The columns that a reference to whole columns means.
    pub whole: &'a dyn Fn(&Whole) -> Result<Area, String>,
    /// What stands for a value outside the table, in pg_sheet's notation. An
    /// error continues "it uses cell H1, ".
    pub outside: &'a dyn Fn(&Outside) -> Result<String, String>,
}

/// A formula from a file with its references as `{column}` and `{{column}}`,
/// starting with `=`.
pub fn to_columns(formula: &Formula, at: &Context) -> Result<String, String> {
    let chars: Vec<char> = formula.text.chars().collect();
    let mut out = String::from("=");
    // The functions around the current position; "" for plain brackets
    let mut functions: Vec<String> = Vec::new();
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        if c == '"' {
            let start = i;
            i += 1;
            // A doubled quote ends one literal and starts the next: same text
            while i < chars.len() && chars[i] != '"' {
                i += 1;
            }
            i = (i + 1).min(chars.len());
            out.extend(&chars[start..i]);
        } else if c == '\'' {
            let (sheet, next) = quoted_sheet(&chars, i)?;
            i = reference(&chars, next, Some(sheet), formula, at, &functions, &mut out)?;
        } else if c == '[' {
            let (found, next) = structured(&chars, i)?;
            out.push_str(&found.meaning(None, at, &functions)?);
            i = next;
        } else if c == '{' {
            return Err("array constants are not supported".to_string());
        } else if c == '(' {
            functions.push(String::new());
            out.push(c);
            i += 1;
        } else if c == ')' {
            functions.pop();
            out.push(c);
            i += 1;
        } else if is_word_start(c) {
            let (word, next) = word(&chars, i);
            match chars.get(next) {
                Some('!') => {
                    let sheet = Some(word);
                    i = reference(&chars, next + 1, sheet, formula, at, &functions, &mut out)?;
                }
                Some('[') => {
                    let own = word.eq_ignore_ascii_case(at.table);
                    let table = (!own).then_some(word);
                    let (found, next) = structured(&chars, next)?;
                    out.push_str(&found.meaning(table, at, &functions)?);
                    i = next;
                }
                Some('(') => {
                    let name = word.strip_prefix("_xlfn.").unwrap_or(&word);
                    let name = name.strip_prefix("_xlws.").unwrap_or(name);
                    out.push_str(name);
                    out.push('(');
                    functions.push(name.to_uppercase());
                    i = next + 1;
                }
                _ => i = reference(&chars, i, None, formula, at, &functions, &mut out)?,
            }
        } else if c.is_ascii_digit() || c == '.' {
            let start = i;
            // Whole, so that the E of 1E5 is not taken for a name
            while i < chars.len() && (chars[i].is_ascii_digit() || chars[i] == '.') {
                i += 1;
            }
            if chars.get(i) == Some(&':') {
                return Err("it uses whole rows".to_string()); // 2:5
            }
            out.extend(&chars[start..i]);
            if matches!(chars.get(i), Some('e' | 'E')) {
                out.push('E');
                i += 1;
                if let Some(sign @ ('+' | '-')) = chars.get(i) {
                    out.push(*sign);
                    i += 1;
                }
            }
        } else {
            out.push(c);
            i += 1;
        }
    }
    Ok(out)
}

fn is_word_start(c: char) -> bool {
    c.is_alphabetic() || matches!(c, '_' | '$' | '\\')
}

fn word(chars: &[char], start: usize) -> (String, usize) {
    let is_part = |c: &&char| c.is_alphanumeric() || matches!(c, '_' | '$' | '.' | '\\');
    let length = chars[start..].iter().take_while(is_part).count();
    (
        chars[start..start + length].iter().collect(),
        start + length,
    )
}

/// `'My sheet'!`, with `''` for a quote in the name.
fn quoted_sheet(chars: &[char], start: usize) -> Result<(String, usize), String> {
    let mut name = String::new();
    let mut i = start + 1;
    loop {
        match (chars.get(i), chars.get(i + 1)) {
            (Some('\''), Some('\'')) => {
                name.push('\'');
                i += 2;
            }
            (Some('\''), Some('!')) => return Ok((name, i + 2)),
            (Some('\''), _) | (None, _) => {
                return Err("it has an unfinished worksheet name".to_string())
            }
            (Some(c), _) => {
                name.push(*c);
                i += 1;
            }
        }
    }
}

/// A corner of a range: `C2`, `$C$2` or only a column.
struct Corner {
    row: Option<(usize, bool)>,
    column: (usize, bool),
}

fn corner(word: &str) -> Option<Corner> {
    let (column_fixed, rest) = match word.strip_prefix('$') {
        Some(rest) => (true, rest),
        None => (false, word),
    };
    let row_fixed = rest.contains('$');
    let plain = rest.replacen('$', "", 1);
    let is_column = !plain.is_empty() && plain.chars().all(|c| c.is_ascii_alphabetic());
    // A column alone: read it as a cell of the first row
    let cell = if is_column {
        format!("{plain}1")
    } else {
        plain
    };
    let (row, column) = parse_cell(&cell)?;
    Some(Corner {
        row: (!is_column).then_some((row, row_fixed)),
        column: (column, column_fixed),
    })
}

/// Cells, ranges, table names and TRUE/FALSE, starting at `chars[i]`.
fn reference(
    chars: &[char],
    i: usize,
    sheet: Option<String>,
    formula: &Formula,
    at: &Context,
    functions: &[String],
    out: &mut String,
) -> Result<usize, String> {
    let (first, next) = word(chars, i);
    if sheet.is_none() && matches!(first.to_ascii_uppercase().as_str(), "TRUE" | "FALSE") {
        out.push_str(&first.to_uppercase());
        return Ok(next);
    }
    // A shared formula is written for its first cell and moves along
    let (first_row, first_column) = formula.written_for;
    let moved = |corner: &Corner| -> Option<(Option<usize>, usize)> {
        let (column, fixed) = corner.column;
        let column = if fixed {
            column
        } else {
            (column + at.column).checked_sub(first_column)?
        };
        let row = match corner.row {
            None => None,
            Some((row, true)) => Some(row),
            Some((row, false)) => Some((row + at.row).checked_sub(first_row)?),
        };
        Some((row, column))
    };

    if chars.get(next) == Some(&':') {
        let (second, end) = word(chars, next + 1);
        let range = corner(&first)
            .as_ref()
            .and_then(moved)
            .zip(corner(&second).as_ref().and_then(moved));
        let Some(((row_a, column_a), (row_b, column_b))) = range else {
            return Err(format!("it uses the range {first}:{second}"));
        };
        let columns = (column_a.min(column_b), column_a.max(column_b));
        let rows = row_a.zip(row_b).map(|(a, b)| (a.min(b), a.max(b)));
        if sheet.is_none() && rows == Some((at.row, at.row)) {
            let names: Option<Vec<String>> = (columns.0..=columns.1).map(at.at).collect();
            let names = names.ok_or_else(|| {
                format!("it uses {first}:{second}, which is partly outside the table")
            })?;
            out.push_str(&written_out(&names, functions)?);
            return Ok(end);
        }
        let area = (at.whole)(&Whole::Cells {
            sheet,
            rows,
            columns,
        })
        .map_err(|e| format!("it uses the range {first}:{second}: {e}"))?;
        out.push_str(&area.stored());
        return Ok(end);
    }

    let Some(corner) = corner(&first).filter(|c| c.row.is_some()) else {
        let value = || {
            let (sheet, name) = (sheet.clone(), first.clone());
            (at.outside)(&Outside::Name { sheet, name })
                .map_err(|reason| format!("it uses the name {first}, {reason}"))
        };
        if sheet.is_some() {
            out.push_str(&value()?);
            return Ok(next);
        }
        // A table's name stands for all its columns
        let own = first.eq_ignore_ascii_case(at.table);
        let area = (at.whole)(&Whole::Table {
            table: (!own).then(|| first.clone()),
            columns: Columns::All,
        });
        match area {
            Ok(area) => out.push_str(&area.stored()),
            Err(_) => out.push_str(&value()?),
        }
        return Ok(next);
    };
    let fixed_row = corner.row.is_some_and(|(_, fixed)| fixed);
    let Some((Some(row), column)) = moved(&corner) else {
        return Err(format!("it uses cell {first}, which does not exist"));
    };
    if sheet.is_none() && row == at.row {
        match (at.at)(column) {
            Some(_) if fixed_row => {
                return Err(format!(
                    "it uses the fixed cell {first}; refer to the column instead"
                ))
            }
            Some(name) => {
                out.push_str(&format!("{{{name}}}"));
                return Ok(next);
            }
            None => {}
        }
    }
    let place = match &sheet {
        Some(sheet) => format!(" of worksheet '{sheet}'"),
        None => String::new(),
    };
    let cell = Outside::Cell { sheet, row, column };
    let value =
        (at.outside)(&cell).map_err(|reason| format!("it uses cell {first}{place}, {reason}"))?;
    out.push_str(&value);
    Ok(next)
}

/// Several cells of the own row as arguments of the function around them.
fn written_out(names: &[String], functions: &[String]) -> Result<String, String> {
    let function = functions.last().map(String::as_str).unwrap_or_default();
    if names.len() > 1 && !VARIADIC.contains(&function) {
        return Err(format!(
            "it uses several cells of its row in {}",
            if function.is_empty() {
                "a calculation"
            } else {
                function
            }
        ));
    }
    let cells: Vec<String> = names.iter().map(|n| format!("{{{n}}}")).collect();
    Ok(cells.join(","))
}

/// The bracket part of a table reference.
struct Structured {
    this_row: bool,
    columns: Columns,
}

impl Structured {
    fn meaning(
        self,
        table: Option<String>,
        at: &Context,
        functions: &[String],
    ) -> Result<String, String> {
        if !self.this_row {
            let area = (at.whole)(&Whole::Table {
                table,
                columns: self.columns,
            })?;
            return Ok(area.stored());
        }
        if let Some(table) = table {
            return Err(format!("it uses a row of another table, {table}"));
        }
        match self.columns {
            Columns::List(names) if names.len() == 1 => {
                let name = &names[0];
                let ours = (at.named)(name);
                let ours = ours.ok_or_else(|| format!("it uses the unknown column {name}"))?;
                Ok(format!("{{{ours}}}"))
            }
            columns => {
                let area = (at.whole)(&Whole::Table {
                    table: None,
                    columns,
                })?;
                written_out(&area.columns, functions)
            }
        }
    }
}

fn structured(chars: &[char], mut i: usize) -> Result<(Structured, usize), String> {
    let mut depth = 0;
    let mut items: Vec<String> = vec![String::new()];
    // After a nested item: only a comma or a colon and another item may follow
    let mut between = false;
    let mut separator = None;
    let mut span = false;
    let mut this_row = false;
    loop {
        let Some(&c) = chars.get(i) else {
            return Err("it has an unfinished table reference".to_string());
        };
        i += 1;
        if between && separator.is_some() && !matches!(c, ' ' | ',' | ':' | '[' | ']') {
            // The next item without its own brackets, as XlsxWriter writes it
            items.push(String::new());
            between = false;
            separator = None;
        }
        match c {
            '\'' => {
                let next = chars.get(i).copied().unwrap_or_default();
                items.last_mut().unwrap().push(next);
                i += 1;
            }
            '[' => {
                depth += 1;
                if depth == 2 {
                    items.push(String::new());
                    between = false;
                    separator = None;
                }
            }
            ']' => {
                depth -= 1;
                if depth == 0 {
                    break;
                }
                between = true;
            }
            '@' if depth == 1 && items.len() == 1 && items[0].is_empty() => this_row = true,
            ',' | ':' if between => {
                separator = Some(c);
                span |= c == ':';
            }
            ' ' if between => {}
            _ if between => return Err("it has a table reference that is not clear".to_string()),
            '#' if items.last().unwrap().is_empty() => items.last_mut().unwrap().push('\0'),
            c => items.last_mut().unwrap().push(c),
        }
    }
    items.retain(|item| !item.trim().is_empty());
    let mut columns = Vec::new();
    for item in items {
        match item.strip_prefix('\0').map(str::to_lowercase).as_deref() {
            None => columns.push(item),
            Some("this row") => this_row = true,
            // With the header or not: there is no header in pg_sheet
            Some("data" | "all") => {}
            Some(part) => return Err(format!("it uses the {part} of a table")),
        }
    }
    let columns = match columns.as_slice() {
        [] => Columns::All,
        [first, last] if span => Columns::Span(first.clone(), last.clone()),
        _ if span => return Err("it has a table reference that is not clear".to_string()),
        _ => Columns::List(columns),
    };
    Ok((Structured { this_row, columns }, i))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn convert(text: &str) -> Result<String, String> {
        convert_at(text, (4, 5), (4, 5))
    }

    /// Columns A to F are id, name, revenue, conf, 'a [b]' and f.
    fn convert_at(text: &str, first: (usize, usize), at: (usize, usize)) -> Result<String, String> {
        let names = ["id", "name", "revenue", "conf", "a [b]", "f"];
        to_columns(
            &Formula {
                text: text.to_string(),
                written_for: first,
            },
            &Context {
                table: "Deals",
                row: at.0,
                column: at.1,
                at: &|c| names.get(c).map(|n| n.to_string()),
                named: &|n| (n != "gone").then(|| n.to_string()),
                whole: &|whole| {
                    let all = || names.map(str::to_string).to_vec();
                    let between = |a: &str, b: &str| {
                        let at = |n: &str| names.iter().position(|x| *x == n).unwrap();
                        names[at(a)..=at(b)].iter().map(|n| n.to_string()).collect()
                    };
                    let (table, columns) = match whole {
                        Whole::Table { table, columns } => (
                            table.clone(),
                            match columns {
                                Columns::All => all(),
                                Columns::List(list) => list.clone(),
                                Columns::Span(a, b) => between(a, b),
                            },
                        ),
                        Whole::Cells {
                            sheet,
                            rows: None | Some((1, 8)),
                            columns: (a, b),
                        } if *b < 6 => (sheet.clone(), between(names[*a], names[*b])),
                        _ => return Err("not whole columns".to_string()),
                    };
                    if matches!(table.as_deref(), Some("tax_rate" | "VAT")) {
                        return Err("no such table".to_string());
                    }
                    Ok(Area { table, columns })
                },
                outside: &|outside| match outside {
                    Outside::Cell {
                        sheet,
                        row: 0,
                        column: 7,
                    } => Ok(match sheet {
                        None => "$vat".to_string(),
                        Some(sheet) => format!("(1+${sheet})"),
                    }),
                    Outside::Name { sheet: None, name } if name == "VAT" => Ok("$vat".to_string()),
                    Outside::Cell { .. } => Err("which is not in its own row".to_string()),
                    Outside::Name { .. } => Err("which is unknown".to_string()),
                },
            },
        )
    }

    #[test]
    fn own_row_references() {
        for (file, ours) in [
            ("Deals[[#This Row],[revenue]]*2", "={revenue}*2"),
            ("deals[[#this row],[revenue]]", "={revenue}"),
            ("[[#This Row],[revenue]]", "={revenue}"),
            ("Deals[@revenue]+Deals[@[a '[b']]]", "={revenue}+{a [b]}"),
            // XlsxWriter's notation
            (
                "Deals[[#This Row],revenue]&Deals[[#This Row], '[x'] y]",
                "={revenue}&{[x] y}",
            ),
            ("C5*$D5", "={revenue}*{conf}"),
            (
                "IF(D5>1E5,\"C5 \"\"x\"\" [y]\",1.5e-3)",
                "=IF({conf}>1E5,\"C5 \"\"x\"\" [y]\",1.5E-3)",
            ),
            ("_xlfn.IFS(TRUE,LOG10(C5))", "=IFS(TRUE,LOG10({revenue}))"),
        ] {
            assert_eq!(convert(file).as_deref(), Ok(ours), "{file}");
        }
    }

    #[test]
    fn column_names_survive_escaping() {
        for name in ["revenue", "a [b]", "50% #1", "it's", "me@x", "a, b:c"] {
            let file = this_row("Deals", name);
            assert_eq!(convert(&file), Ok(format!("={{{name}}}")), "{file}");
        }
    }

    #[test]
    fn short_notation() {
        for (ours, shown) in [
            ("={revenue} * {conf}", "=[@revenue] * [@conf]"),
            (
                "={a [b]}&\"{x} \"\"y\"&{name}",
                "=[@[a '[b']]]&\"{x} \"\"y\"&[@name]",
            ),
            ("=1+{unterminated", "=1+{unterminated"),
        ] {
            assert_eq!(to_short(ours), shown);
        }
        // And back
        assert_eq!(convert(&short("a [b]")), Ok("={a [b]}".to_string()));
        assert_eq!(convert(&short("it's @x")), Ok("={it's @x}".to_string()));
    }

    #[test]
    fn shared_formulas_move_along() {
        // Written for F2, used in F5
        assert_eq!(
            convert_at("C2*2", (1, 5), (4, 5)),
            Ok("={revenue}*2".into())
        );
        // Filled to the right: C becomes D
        assert_eq!(convert_at("C2", (1, 4), (1, 5)), Ok("={conf}".into()));
        assert_eq!(convert_at("$C2", (1, 4), (1, 5)), Ok("={revenue}".into()));
        assert!(convert_at("C$2", (1, 5), (4, 5)).is_err());
    }

    #[test]
    fn whole_columns() {
        for (file, ours) in [
            ("SUM(Deals[revenue])", "=SUM({{revenue}})"),
            ("SUM([revenue])", "=SUM({{revenue}})"),
            ("SUM(Deals[[#Data],[a '[b']]])", "=SUM({{a [b]}})"),
            (
                "VLOOKUP(C5,Prices[[id]:[revenue]],3,0)",
                "=VLOOKUP({revenue},{{Prices}{id}{name}{revenue}},3,0)",
            ),
            ("SUM(Prices[[id],[conf]])", "=SUM({{Prices}{id}{conf}})"),
            ("SUM(C$2:C$9)", "=SUM({{revenue}})"),
            (
                "VLOOKUP(A5,'My ''x'' sheet'!$A:C,2)",
                "=VLOOKUP({id},{{My 'x' sheet}{id}{name}{revenue}},2)",
            ),
            ("SUM(Other!C2:C9)", "=SUM({{Other}{revenue}})"),
        ] {
            let result = convert_at(file, (4, 5), (4, 5));
            let result = if file.contains("C2:C9") {
                convert_at(file, (1, 5), (1, 5)) // written for the first row
            } else {
                result
            };
            assert_eq!(result.as_deref(), Ok(ours), "{file}");
        }
        assert_eq!(
            to_short(
                "=SUM({{revenue}})/SUM({{prices}{a [b]}})&\"{{x}}\"&VLOOKUP({id},{{p}{a}{b}},2)"
            ),
            "=SUM([revenue])/SUM(prices[a '[b']])&\"{{x}}\"&VLOOKUP([@id],p[[a],[b]],2)"
        );
    }

    #[test]
    fn single_values() {
        for (file, ours) in [
            ("C5*$H$1", "={revenue}*$vat"),
            ("C5*H1", "={revenue}*$vat"),
            ("C5*VAT+1", "={revenue}*$vat+1"),
            ("2*Inputs!$H$1", "=2*(1+$Inputs)"),
            ("SUM(C5:E5,$H$1)", "=SUM({revenue},{conf},{a [b]},$vat)"),
        ] {
            assert_eq!(convert(file).as_deref(), Ok(ours), "{file}");
        }
        // H1 in row 5 is another cell in row 6
        assert!(convert_at("H1", (4, 5), (5, 5)).is_err());
        assert_eq!(convert_at("H$1", (4, 5), (5, 5)), Ok("=$vat".to_string()));
        assert_eq!(
            to_short("={net}*$vat_rate&\"$x\""),
            "=[@net]*vat_rate&\"$x\""
        );
        for (text, cell) in [
            ("Inputs!$B$2", Some((Some("Inputs"), 1, 1))),
            ("'My ''x'''!$A$10", Some((Some("My 'x'"), 9, 0))),
            ("$C$1", Some((None, 0, 2))),
            ("Inputs!B2", None),
            ("Inputs!$B$2:$B$3", None),
            ("Inputs!$B$2*2", None),
            ("0.21", None),
        ] {
            let cell = cell.map(|(s, r, c)| (s.map(str::to_string), r, c));
            assert_eq!(single_cell(text), cell, "{text}");
        }
        for name in ["vat_rate", "btw", "_x", "taux.réduit", "rate"] {
            assert!(is_name(name), "{name}");
        }
        for name in ["q1", "vat21", "r", "R1C1", "true", "1st", "a b", "", "$x"] {
            assert!(!is_name(name), "{name}");
        }
    }

    #[test]
    fn several_cells_of_the_own_row() {
        for (file, ours) in [
            ("SUM(C5:E5)", "=SUM({revenue},{conf},{a [b]})"),
            ("_xlfn.STDEV.S($C5:D5)*2", "=STDEV.S({revenue},{conf})*2"),
            (
                "MAX(Deals[[#This Row],[name]:[conf]],1)",
                "=MAX({name},{revenue},{conf},1)",
            ),
            ("SUM(Deals[@[revenue]:[conf]])", "=SUM({revenue},{conf})"),
        ] {
            assert_eq!(convert(file).as_deref(), Ok(ours), "{file}");
        }
        for file in ["COUNTIF(C5:E5,1)", "C5:E5", "SUM((C5:E5))", "SUM(C5:H5)"] {
            assert!(convert(file).is_err(), "{file}");
        }
    }

    #[test]
    fn other_references_are_refused() {
        for (file, reason) in [
            ("C4", "not in its own row"),
            ("$C$5", "fixed cell"),
            ("Z5", "not in its own row"),
            ("SUM(C2:C7)", "range C2:C7"),
            ("SUM(2:5)", "whole rows"),
            ("Deals[[#Totals],[revenue]]", "the totals of a table"),
            ("Other[@x]", "a row of another table"),
            ("Sheet2!C5", "C5 of worksheet 'Sheet2'"),
            ("'My sheet'!C5", "C5 of worksheet 'My sheet'"),
            ("tax_rate*2", "the name tax_rate"),
            ("SUM({1,2})", "array constants"),
            ("Deals[[#This Row],[x", "unfinished"),
            ("Deals[@gone]", "unknown column gone"),
        ] {
            let error = convert(file).expect_err(file);
            assert!(error.contains(reason), "{file}: {error}");
        }
    }
}
