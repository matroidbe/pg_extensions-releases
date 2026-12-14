//! Formula parser for pg_sheet.
//!
//! Turns Excel-like formulas (`=IF({score} > 0.5, {value}, 0)`) into a syntax
//! tree. [`crate::translate`] compiles the tree to SQL.
//!
//! - Formulas start with '='
//! - Cell references: A1, B2, AA10, and ranges: A1:A10
//! - Column references: {revenue}; a bare word that is no cell or function
//!   name is one too
//! - Named values: $vat_rate
//! - Operators by Excel's precedence: unary -, %, ^, * /, + -, &, comparison.
//!   Unary minus binds tighter than ^, and ^ is left-associative:
//!   `-2^2` is 4 and `2^3^2` is 64.

use crate::names;
use crate::translate;
use crate::types::{CellRange, CellRef, ParsedFormula};

/// Excel's own limit on the length of a formula.
const MAX_FORMULA_LEN: usize = 8192;

/// Excel's own limit on nested functions.
const MAX_DEPTH: usize = 64;

/// Bounds the syntax tree of a long chain such as `1+1+1+...`.
const MAX_OPERATORS: usize = 500;

/// Whole columns, of the formula's own sheet or another one.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Area {
    /// `None` is the own sheet.
    pub sheet: Option<String>,
    pub columns: Vec<String>,
}

impl Area {
    /// As stored in a formula.
    pub fn text(&self) -> String {
        let columns: String = self.columns.iter().map(|c| format!("{{{c}}}")).collect();
        match &self.sheet {
            None if self.columns.len() == 1 => format!("{{{columns}}}"),
            sheet => format!("{{{{{}}}{columns}}}", sheet.as_deref().unwrap_or_default()),
        }
    }

    /// From the names between braces: one is an own column, otherwise the
    /// first is the sheet.
    fn from_groups(mut groups: Vec<String>) -> Result<Self, String> {
        if groups.len() < 2 {
            return Ok(Self {
                sheet: None,
                columns: groups,
            });
        }
        let sheet = groups.remove(0);
        if groups.iter().any(String::is_empty) {
            return Err("A column name is missing between { and }".to_string());
        }
        Ok(Self {
            sheet: Some(sheet).filter(|s| !s.is_empty()),
            columns: groups,
        })
    }
}

/// Token types for the formula lexer.
#[derive(Debug, Clone, PartialEq)]
pub enum Token {
    Number(f64),
    String(String),
    Bool(bool),
    CellRef(CellRef),
    Range(CellRef, CellRef),
    ColRef(String), // {column_name}
    Area(Area),     // {{column_name}}, {{sheet}{column}...}
    Name(String),   // $vat_rate
    Function(String),
    Operator(char),
    Comparison(String), // >=, <=, <>, ==
    Comma,
    LParen,
    RParen,
    Colon,
}

/// Tokenize a formula string (without the leading '=').
#[cfg(test)]
pub fn tokenize(input: &str) -> Result<Vec<Token>, String> {
    Ok(tokenize_spanned(input)?.into_iter().map(|t| t.0).collect())
}

/// Tokens with their start and end, counted in characters.
fn tokenize_spanned(input: &str) -> Result<Vec<(Token, usize, usize)>, String> {
    let mut spanned: Vec<(Token, usize, usize)> = Vec::new();
    let chars: Vec<char> = input.chars().collect();
    let mut i = 0;

    while i < chars.len() {
        let token_start = i;
        let mut tokens: Vec<Token> = Vec::new();
        match chars[i] {
            ' ' | '\t' | '\n' | '\r' => {
                i += 1;
            }
            '(' => {
                tokens.push(Token::LParen);
                i += 1;
            }
            ')' => {
                tokens.push(Token::RParen);
                i += 1;
            }
            ',' => {
                tokens.push(Token::Comma);
                i += 1;
            }
            ':' => {
                tokens.push(Token::Colon);
                i += 1;
            }
            '+' | '-' | '*' | '/' | '^' | '&' | '%' => {
                tokens.push(Token::Operator(chars[i]));
                i += 1;
            }
            '>' => {
                if i + 1 < chars.len() && chars[i + 1] == '=' {
                    tokens.push(Token::Comparison(">=".to_string()));
                    i += 2;
                } else {
                    tokens.push(Token::Comparison(">".to_string()));
                    i += 1;
                }
            }
            '<' => {
                if i + 1 < chars.len() && chars[i + 1] == '=' {
                    tokens.push(Token::Comparison("<=".to_string()));
                    i += 2;
                } else if i + 1 < chars.len() && chars[i + 1] == '>' {
                    tokens.push(Token::Comparison("<>".to_string()));
                    i += 2;
                } else {
                    tokens.push(Token::Comparison("<".to_string()));
                    i += 1;
                }
            }
            '=' => {
                tokens.push(Token::Comparison("=".to_string()));
                i += 1;
            }
            '"' => {
                // String literal
                i += 1;
                let mut s = String::new();
                loop {
                    match (chars.get(i), chars.get(i + 1)) {
                        (Some('"'), Some('"')) => {
                            s.push('"'); // "" is an escaped quote
                            i += 2;
                        }
                        (Some('"'), _) => break,
                        (Some(c), _) => {
                            s.push(*c);
                            i += 1;
                        }
                        (None, _) => return Err("Unterminated string literal".to_string()),
                    }
                }
                tokens.push(Token::String(s));
                i += 1; // skip closing quote
            }
            '{' if chars.get(i + 1) == Some(&'{') => {
                i += 1;
                let mut groups = Vec::new();
                while chars.get(i) == Some(&'{') {
                    let length = chars[i..].iter().position(|c| *c == '}');
                    let end = i + length.ok_or("Unterminated column reference {{")?;
                    groups.push(
                        chars[i + 1..end]
                            .iter()
                            .collect::<String>()
                            .trim()
                            .to_string(),
                    );
                    i = end + 1;
                }
                if chars.get(i) != Some(&'}') {
                    return Err("Unterminated column reference {{".to_string());
                }
                i += 1;
                tokens.push(Token::Area(Area::from_groups(groups)?));
            }
            '{' => {
                // Column reference: {column_name}
                i += 1;
                let start = i;
                while i < chars.len() && chars[i] != '}' {
                    i += 1;
                }
                if i >= chars.len() {
                    return Err("Unterminated column reference {".to_string());
                }
                let name: String = chars[start..i].iter().collect();
                tokens.push(Token::ColRef(name.trim().to_string()));
                i += 1; // skip }
            }
            '$' => {
                i += 1;
                let is_part = |c: &&char| c.is_alphanumeric() || matches!(c, '_' | '.');
                let length = chars[i..].iter().take_while(is_part).count();
                let name: String = chars[i..i + length].iter().collect();
                if !xlsx_core::refs::is_name(&name) {
                    return Err(format!("'${name}' is not a named value, such as $vat_rate"));
                }
                tokens.push(Token::Name(name.to_lowercase()));
                i += length;
            }
            c if c.is_ascii_digit() || c == '.' => {
                // Number
                let start = i;
                while i < chars.len() && (chars[i].is_ascii_digit() || chars[i] == '.') {
                    i += 1;
                }
                // Exponent: 1E5, 2.5e-3
                if matches!(chars.get(i), Some('e' | 'E')) {
                    let sign = usize::from(matches!(chars.get(i + 1), Some('+' | '-')));
                    if chars.get(i + 1 + sign).is_some_and(char::is_ascii_digit) {
                        i += 1 + sign;
                        while i < chars.len() && chars[i].is_ascii_digit() {
                            i += 1;
                        }
                    }
                }
                let num_str: String = chars[start..i].iter().collect();
                match num_str.parse::<f64>() {
                    Ok(n) if n.is_finite() => tokens.push(Token::Number(n)),
                    _ => return Err(format!("Invalid number: {}", num_str)),
                }
            }
            c if c.is_ascii_alphabetic() || c == '_' => {
                // Could be: function name, cell reference, TRUE/FALSE
                let start = i;
                let is_word = |c: &char| c.is_ascii_alphanumeric() || *c == '_';
                while chars.get(i).is_some_and(is_word) {
                    i += 1;
                }
                // A dot belongs to function names only: STDEV.S(
                let dotted = chars[i..]
                    .iter()
                    .take_while(|c| is_word(c) || **c == '.')
                    .count();
                if chars.get(i + dotted) == Some(&'(') {
                    i += dotted;
                }
                let word: String = chars[start..i].iter().collect();

                match word.to_uppercase().as_str() {
                    // Before cell references: LOG10( is a function, not cell LOG10
                    _ if chars.get(i) == Some(&'(') => {
                        tokens.push(Token::Function(word.to_uppercase()));
                    }
                    "TRUE" => tokens.push(Token::Bool(true)),
                    "FALSE" => tokens.push(Token::Bool(false)),
                    _ => {
                        // Check if it's a cell reference (letters followed by digits)
                        if let Some(cell_ref) = parse_cell_ref_str(&word) {
                            // Peek ahead for range (A1:B10)
                            if i < chars.len() && chars[i] == ':' {
                                let colon_pos = i;
                                i += 1;
                                let range_start = i;
                                while i < chars.len()
                                    && (chars[i].is_ascii_alphanumeric() || chars[i] == '_')
                                {
                                    i += 1;
                                }
                                let end_word: String = chars[range_start..i].iter().collect();
                                if let Some(end_ref) = parse_cell_ref_str(&end_word) {
                                    tokens.push(Token::Range(cell_ref, end_ref));
                                } else {
                                    // Not a valid range, push cell ref and colon separately
                                    tokens.push(Token::CellRef(cell_ref));
                                    tokens.push(Token::Colon);
                                    i = colon_pos + 1;
                                }
                            } else {
                                tokens.push(Token::CellRef(cell_ref));
                            }
                        } else {
                            // Treat as column reference (unquoted)
                            tokens.push(Token::ColRef(word));
                        }
                    }
                }
            }
            c => {
                return Err(format!("Unexpected character: '{}'", c));
            }
        }
        spanned.extend(tokens.into_iter().map(|t| (t, token_start, i)));
    }

    Ok(spanned)
}

/// Try to parse a string as a cell reference (e.g., "A1", "BC42").
fn parse_cell_ref_str(s: &str) -> Option<CellRef> {
    let chars: Vec<char> = s.chars().collect();

    // Must start with letters and end with digits
    let mut letter_end = 0;
    while letter_end < chars.len() && chars[letter_end].is_ascii_alphabetic() {
        letter_end += 1;
    }

    // Excel's last column is XFD, so a longer word is a name: revenue2
    if letter_end == 0 || letter_end > 3 || letter_end >= chars.len() {
        return None;
    }

    let col: String = chars[..letter_end].iter().collect();
    let row_str: String = chars[letter_end..].iter().collect();

    // All remaining chars must be digits
    if !row_str.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }

    match row_str.parse::<u32>() {
        Ok(row) if row > 0 => Some(CellRef::new(&col, row)),
        _ => None,
    }
}

/// A formula's syntax tree.
#[derive(Debug, Clone, PartialEq)]
pub enum Expr {
    Number(f64),
    Text(String),
    Bool(bool),
    Column(String),
    /// A cell, range or whole-column reference. Needs a grid to evaluate.
    Grid,
    Area(Area),
    Call(String, Vec<Expr>),
    Negate(Box<Expr>),
    Percent(Box<Expr>),
    Binary(BinaryOp, Box<Expr>, Box<Expr>),
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum BinaryOp {
    Add,
    Sub,
    Mul,
    Div,
    Pow,
    Concat,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

impl BinaryOp {
    fn from_token(token: &Token) -> Option<Self> {
        Some(match token {
            Token::Operator('+') => Self::Add,
            Token::Operator('-') => Self::Sub,
            Token::Operator('*') => Self::Mul,
            Token::Operator('/') => Self::Div,
            Token::Operator('^') => Self::Pow,
            Token::Operator('&') => Self::Concat,
            Token::Comparison(c) => match c.as_str() {
                "=" => Self::Eq,
                "<>" => Self::Ne,
                "<" => Self::Lt,
                "<=" => Self::Le,
                ">" => Self::Gt,
                ">=" => Self::Ge,
                _ => return None,
            },
            _ => return None,
        })
    }

    pub fn precedence(self) -> u8 {
        match self {
            Self::Pow => 5,
            Self::Mul | Self::Div => 4,
            Self::Add | Self::Sub => 3,
            Self::Concat => 2,
            _ => 1,
        }
    }
}

struct Parser<'a> {
    tokens: &'a [(Token, usize, usize)],
    pos: usize,
    depth: usize,
    operators: usize,
}

impl Parser<'_> {
    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos).map(|t| &t.0)
    }

    fn eat(&mut self, token: &Token) -> bool {
        let found = self.peek() == Some(token);
        self.pos += usize::from(found);
        found
    }

    fn expression(&mut self, min_precedence: u8) -> Result<Expr, String> {
        self.depth += 1;
        if self.depth > MAX_DEPTH {
            return Err(format!("Formula is nested more than {MAX_DEPTH} levels"));
        }
        let mut left = self.operand()?;
        while let Some(op) = self.peek().and_then(BinaryOp::from_token) {
            if op.precedence() < min_precedence {
                break;
            }
            self.operators += 1;
            if self.operators > MAX_OPERATORS {
                return Err(format!("Formula has more than {MAX_OPERATORS} operators"));
            }
            self.pos += 1;
            let right = self.expression(op.precedence() + 1)?;
            left = Expr::Binary(op, Box::new(left), Box::new(right));
        }
        self.depth -= 1;
        Ok(left)
    }

    /// A value with its signs and percent signs.
    fn operand(&mut self) -> Result<Expr, String> {
        let mut negative = false;
        loop {
            if self.eat(&Token::Operator('-')) {
                negative = !negative;
            } else if !self.eat(&Token::Operator('+')) {
                break;
            }
        }
        let mut value = self.primary()?;
        if self.eat(&Token::Colon) {
            self.primary()?;
            value = Expr::Grid; // A:A
        }
        if negative {
            value = Expr::Negate(Box::new(value));
        }
        while self.eat(&Token::Operator('%')) {
            value = Expr::Percent(Box::new(value));
        }
        Ok(value)
    }

    fn primary(&mut self) -> Result<Expr, String> {
        let token = self.peek().cloned().ok_or("Formula ends unexpectedly")?;
        self.pos += 1;
        match token {
            Token::Number(n) => Ok(Expr::Number(n)),
            Token::String(s) => Ok(Expr::Text(s)),
            Token::Bool(b) => Ok(Expr::Bool(b)),
            Token::ColRef(name) => Ok(Expr::Column(name)),
            Token::Name(name) => Ok(Expr::Column(names::column(&name))),
            Token::CellRef(_) | Token::Range(_, _) => Ok(Expr::Grid),
            Token::Area(area) => Ok(Expr::Area(area)),
            Token::LParen => {
                let inner = self.expression(0)?;
                if !self.eat(&Token::RParen) {
                    return Err("Missing ')'".to_string());
                }
                Ok(inner)
            }
            Token::Function(name) => {
                self.pos += 1; // '(', which made it a function
                let mut args = Vec::new();
                if self.eat(&Token::RParen) {
                    return Ok(Expr::Call(name, args));
                }
                loop {
                    args.push(self.expression(0)?);
                    if self.eat(&Token::RParen) {
                        return Ok(Expr::Call(name, args));
                    }
                    if !self.eat(&Token::Comma) {
                        return Err(format!("Expected ',' or ')' in {name}()"));
                    }
                }
            }
            other => Err(format!("Unexpected {}", describe(&other))),
        }
    }
}

fn describe(token: &Token) -> String {
    match token {
        Token::Operator(c) => format!("'{c}'"),
        Token::Comparison(c) => format!("'{c}'"),
        Token::Comma => "','".to_string(),
        Token::RParen => "')'".to_string(),
        Token::Colon => "':'".to_string(),
        other => format!("{other:?}"),
    }
}

/// The part after '=', checked for length.
fn formula_body(formula: &str) -> Result<&str, String> {
    if formula.len() > MAX_FORMULA_LEN {
        return Err(format!("Formula is longer than {MAX_FORMULA_LEN} bytes"));
    }
    formula
        .trim()
        .strip_prefix('=')
        .ok_or_else(|| "Formula must start with '='".to_string())
}

/// Parse a formula into its syntax tree.
pub fn parse_expr(formula: &str) -> Result<Expr, String> {
    parse_tokens(&tokenize_spanned(formula_body(formula)?)?)
}

fn parse_tokens(tokens: &[(Token, usize, usize)]) -> Result<Expr, String> {
    let mut parser = Parser {
        tokens,
        pos: 0,
        depth: 0,
        operators: 0,
    };
    let expr = parser.expression(0)?;
    match parser.peek() {
        None => Ok(expr),
        Some(token) => Err(format!("Unexpected {}", describe(token))),
    }
}

/// Parse a formula string and extract metadata.
///
/// `sql` is a preview: the columns' types are not known here.
pub fn parse_formula(formula: &str) -> Result<ParsedFormula, String> {
    let tokens = tokenize_spanned(formula_body(formula)?)?;
    let expr = parse_tokens(&tokens)?;

    let mut cell_refs = Vec::new();
    let mut col_refs = Vec::new();
    let mut functions = Vec::new();
    let mut areas: Vec<Area> = Vec::new();
    let mut names = Vec::new();

    for (token, _, _) in tokens {
        match token {
            Token::CellRef(r) => cell_refs.push(r),
            Token::Range(start, end) => {
                cell_refs.push(start);
                cell_refs.push(end);
            }
            Token::Area(area) if !areas.contains(&area) => areas.push(area),
            Token::ColRef(name) if !col_refs.contains(&name) => col_refs.push(name),
            Token::Name(name) if !names.contains(&name) => names.push(name),
            Token::Function(name) if !functions.contains(&name) => functions.push(name),
            _ => {}
        }
    }

    let sql = translate::preview(&expr).ok();

    Ok(ParsedFormula {
        text: formula.trim().to_string(),
        cell_refs,
        col_refs,
        areas,
        names,
        functions,
        sql_translatable: sql.is_some(),
        sql,
    })
}

/// Rewrite references to column `old` as `new`. `sheet` is `None` for the
/// formula's own sheet.
pub fn rename_column_ref(
    formula: &str,
    sheet: Option<&str>,
    old: &str,
    new: &str,
) -> Result<String, String> {
    rewrite_refs(formula, |token| match token {
        Token::ColRef(name) if sheet.is_none() && name == old => Some(format!("{{{new}}}")),
        Token::Area(area)
            if area.sheet.as_deref() == sheet && area.columns.iter().any(|c| c == old) =>
        {
            let mut area = area.clone();
            for column in area.columns.iter_mut().filter(|c| *c == old) {
                *column = new.to_string();
            }
            Some(area.text())
        }
        _ => None,
    })
}

/// Replace tokens for which `change` gives a text; the rest stays as typed.
fn rewrite_refs(
    formula: &str,
    change: impl Fn(&Token) -> Option<String>,
) -> Result<String, String> {
    let body = formula_body(formula)?;
    let chars: Vec<char> = body.chars().collect();
    let mut result = String::from("=");
    let mut copied = 0;
    for (token, start, end) in tokenize_spanned(body)? {
        if let Some(text) = change(&token) {
            result.extend(&chars[copied..start]);
            result.push_str(&text);
            copied = end;
        }
    }
    result.extend(&chars[copied..]);
    Ok(result)
}

/// Expand a range (A1:A5) into individual cell references.
pub fn expand_range(range: &CellRange) -> Vec<CellRef> {
    let mut refs = Vec::new();
    let start_col = range.start.col_index();
    let end_col = range.end.col_index();
    let start_row = range.start.row;
    let end_row = range.end.row;

    for col_idx in start_col..=end_col {
        let col = index_to_col_letter(col_idx);
        for row in start_row..=end_row {
            refs.push(CellRef::new(&col, row));
        }
    }
    refs
}

/// Convert a 0-based column index to letter(s): 0=A, 1=B, ..., 25=Z, 26=AA.
fn index_to_col_letter(mut idx: u32) -> String {
    let mut result = String::new();
    loop {
        result.insert(0, (b'A' + (idx % 26) as u8) as char);
        if idx < 26 {
            break;
        }
        idx = idx / 26 - 1;
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn named_values() {
        let parsed = parse_formula("={net}*(1+$VAT_rate)&\"$x\"").unwrap();
        assert_eq!(parsed.names, ["vat_rate"]);
        assert_eq!(parsed.col_refs, ["net"]);
        for bad in ["=$", "=$1", "=$H$1", "=$q1", "=2$"] {
            assert!(parse_formula(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn test_tokenize_simple_math() {
        let tokens = tokenize("1 + 2 * 3").unwrap();
        assert_eq!(tokens.len(), 5);
        assert!(matches!(tokens[0], Token::Number(n) if n == 1.0));
        assert!(matches!(tokens[1], Token::Operator('+')));
    }

    #[test]
    fn test_tokenize_cell_ref() {
        let tokens = tokenize("A1 + B2").unwrap();
        assert_eq!(tokens.len(), 3);
        assert!(matches!(&tokens[0], Token::CellRef(r) if r.col == "A" && r.row == 1));
        assert!(matches!(&tokens[2], Token::CellRef(r) if r.col == "B" && r.row == 2));
    }

    #[test]
    fn test_tokenize_range() {
        let tokens = tokenize("SUM(A1:A10)").unwrap();
        assert_eq!(tokens.len(), 4);
        assert!(matches!(&tokens[0], Token::Function(name) if name == "SUM"));
        assert!(matches!(&tokens[2], Token::Range(s, e) if s.row == 1 && e.row == 10));
    }

    #[test]
    fn test_tokenize_col_ref() {
        let tokens = tokenize("{revenue} * {confidence}").unwrap();
        assert_eq!(tokens.len(), 3);
        assert!(matches!(&tokens[0], Token::ColRef(name) if name == "revenue"));
        assert!(matches!(&tokens[2], Token::ColRef(name) if name == "confidence"));
    }

    #[test]
    fn test_parse_formula_col_refs() {
        let parsed = parse_formula("={revenue} * {confidence}").unwrap();
        assert!(parsed.col_refs.contains(&"revenue".to_string()));
        assert!(parsed.col_refs.contains(&"confidence".to_string()));
        assert!(parsed.cell_refs.is_empty());
        assert!(parsed.sql_translatable);
        let sql = parsed.sql.unwrap();
        assert!(sql.contains("\"revenue\"") && sql.contains("\"confidence\""));
    }

    #[test]
    fn test_parse_formula_if() {
        let parsed = parse_formula("=IF({confidence} > 0.5, {revenue}, 0)").unwrap();
        assert!(parsed.sql_translatable);
        assert!(parsed.sql.unwrap().contains("CASE"));
    }

    #[test]
    fn test_parse_formula_cell_refs_not_translatable() {
        let parsed = parse_formula("=A1 + B2").unwrap();
        assert!(!parsed.sql_translatable);
        assert!(parsed.sql.is_none());
        assert_eq!(parsed.cell_refs.len(), 2);
    }

    #[test]
    fn test_cell_ref_col_index() {
        assert_eq!(CellRef::new("A", 1).col_index(), 0);
        assert_eq!(CellRef::new("B", 1).col_index(), 1);
        assert_eq!(CellRef::new("Z", 1).col_index(), 25);
        assert_eq!(CellRef::new("AA", 1).col_index(), 26);
    }

    #[test]
    fn test_expand_range() {
        let range = CellRange {
            start: CellRef::new("A", 1),
            end: CellRef::new("B", 3),
        };
        let refs = expand_range(&range);
        assert_eq!(refs.len(), 6); // A1,A2,A3,B1,B2,B3
    }

    #[test]
    fn test_index_to_col_letter() {
        assert_eq!(index_to_col_letter(0), "A");
        assert_eq!(index_to_col_letter(25), "Z");
        assert_eq!(index_to_col_letter(26), "AA");
    }

    fn num(n: f64) -> Box<Expr> {
        Box::new(Expr::Number(n))
    }

    #[test]
    fn precedence_follows_excel() {
        // -2^2 is (-2)^2
        assert_eq!(
            parse_expr("=-2^2").unwrap(),
            Expr::Binary(BinaryOp::Pow, Box::new(Expr::Negate(num(2.0))), num(2.0))
        );
        // 2^3^2 is (2^3)^2
        assert_eq!(
            parse_expr("=2^3^2").unwrap(),
            Expr::Binary(
                BinaryOp::Pow,
                Box::new(Expr::Binary(BinaryOp::Pow, num(2.0), num(3.0))),
                num(2.0)
            )
        );
        assert_eq!(
            parse_expr("=1+2*3").unwrap(),
            parse_expr("=1+(2*3)").unwrap()
        );
        assert_eq!(
            parse_expr("=1-2-3>4").unwrap(),
            parse_expr("=((1-2)-3)>4").unwrap()
        );
        assert_eq!(parse_expr("=10%").unwrap(), Expr::Percent(num(10.0)));
    }

    #[test]
    fn literals() {
        assert_eq!(parse_expr("=1E5").unwrap(), Expr::Number(1e5));
        assert_eq!(parse_expr("=2.5e-3").unwrap(), Expr::Number(0.0025));
        assert_eq!(
            parse_expr("=\"say \"\"hi\"\"\"").unwrap(),
            Expr::Text("say \"hi\"".to_string())
        );
        assert!(parse_expr("=1E999").is_err());
    }

    #[test]
    fn names_that_look_like_cells() {
        assert_eq!(
            parse_expr("=LOG10(1)").unwrap(),
            Expr::Call("LOG10".to_string(), vec![Expr::Number(1.0)])
        );
        assert_eq!(
            parse_expr("=revenue2").unwrap(),
            Expr::Column("revenue2".to_string())
        );
        assert_eq!(parse_expr("=A:A").unwrap(), Expr::Grid);
    }

    #[test]
    fn syntax_errors_are_reported() {
        for bad in [
            "=", "=1+", "=(1", "=SUM(1", "=SUM(,)", "={a} {b}", "=1)", "a",
        ] {
            assert!(parse_expr(bad).is_err(), "{bad} should not parse");
        }
        let deep = format!("={}1{}", "(".repeat(5000), ")".repeat(3000));
        assert!(parse_expr(&deep).is_err());
        assert!(parse_expr(&format!("=1{}", "+1".repeat(2000))).is_err());
    }

    #[test]
    fn renaming_a_column_leaves_the_rest_alone() {
        assert_eq!(
            rename_column_ref("= {a} * a + \"a\" & {ab}", None, "a", "b c").unwrap(),
            "= {b c} * {b c} + \"a\" & {ab}"
        );
    }
}
