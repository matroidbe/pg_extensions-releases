//! Model text to tokens. `sql { ... }` comes out as one token, its text
//! untouched, so SQL needs no escaping inside a model.

use super::Error;

#[derive(Debug, Clone, PartialEq)]
pub(super) enum Token {
    Ident(String),
    Number(f64),
    Text(String),
    /// `$name`
    Param(String),
    /// The text between the braces of `sql { ... }`, and where it starts.
    Sql(String, usize),
    Symbol(&'static str),
    End,
}

/// Longest first, so that `<=` is not read as `<`.
const SYMBOLS: [&str; 22] = [
    "..", "<=", ">=", "==", "!=", "<>", "<", ">", "=", "(", ")", "[", "]", "{", "}", ",", ":", ".",
    "+", "-", "*", "/",
];

pub(super) fn tokens(source: &str) -> Result<Vec<(Token, usize)>, Error> {
    let mut lexer = Lexer { source, at: 0 };
    let mut out = Vec::new();
    loop {
        lexer.skip_space();
        let start = lexer.at;
        let token = lexer.token()?;
        let end = token == Token::End;
        out.push((token, start));
        if end {
            return Ok(out);
        }
    }
}

fn starts_name(c: char) -> bool {
    c.is_alphabetic() || c == '_'
}

struct Lexer<'a> {
    source: &'a str,
    at: usize,
}

impl<'a> Lexer<'a> {
    fn rest(&self) -> &'a str {
        &self.source[self.at..]
    }

    fn take_while(&mut self, keep: impl Fn(char) -> bool) -> &'a str {
        let rest = self.rest();
        let end = rest.find(|c| !keep(c)).unwrap_or(rest.len());
        self.at += end;
        &rest[..end]
    }

    fn skip_space(&mut self) {
        loop {
            self.take_while(char::is_whitespace);
            if !self.rest().starts_with("--") {
                return;
            }
            self.take_while(|c| c != '\n');
        }
    }

    fn name(&mut self) -> String {
        self.take_while(|c| c.is_alphanumeric() || c == '_').into()
    }

    fn token(&mut self) -> Result<Token, Error> {
        let start = self.at;
        let Some(c) = self.rest().chars().next() else {
            return Ok(Token::End);
        };
        if starts_name(c) {
            let name = self.name();
            if name == "sql" {
                let after = self.at;
                self.skip_space();
                if self.rest().starts_with('{') {
                    return self.sql();
                }
                self.at = after;
            }
            return Ok(Token::Ident(name));
        }
        if c.is_ascii_digit() {
            return self.number();
        }
        if c == '\'' {
            let end = quoted_end(self.source, start, '\'');
            let end = end.ok_or_else(|| Error::new(start, "this text has no closing quote"))?;
            self.at = end;
            let text = &self.source[start + 1..end - 1];
            return Ok(Token::Text(text.replace("''", "'")));
        }
        if c == '$' {
            self.at += 1;
            return match self.rest().chars().next() {
                Some(c) if starts_name(c) => Ok(Token::Param(self.name())),
                _ => Err(Error::new(start, "expected a parameter name after $")),
            };
        }
        match SYMBOLS.iter().find(|s| self.rest().starts_with(**s)) {
            Some(symbol) => {
                self.at += symbol.len();
                Ok(Token::Symbol(symbol))
            }
            None => Err(Error::new(start, format!("unexpected character {c:?}"))),
        }
    }

    fn number(&mut self) -> Result<Token, Error> {
        let start = self.at;
        let digits = |c: char| c.is_ascii_digit();
        self.take_while(digits);
        // `0..90` is a range, not a number with two points.
        let mut after = self.rest().chars();
        if after.next() == Some('.') && after.next().is_some_and(digits) {
            self.at += 1;
            self.take_while(digits);
        }
        let text = &self.source[start..self.at];
        text.parse()
            .map(Token::Number)
            .map_err(|_| Error::new(start, format!("{text} is not a number")))
    }

    fn sql(&mut self) -> Result<Token, Error> {
        let open = self.at;
        let mut depth = 0;
        let end = scan_sql(self.source, open, |c, _| {
            match c {
                '{' => depth += 1,
                '}' => depth -= 1,
                _ => {}
            }
            depth == 0
        });
        let end = end.ok_or_else(|| Error::new(open, "this sql block has no closing }"))?;
        self.at = end + 1;
        Ok(Token::Sql(self.source[open + 1..end].into(), open + 1))
    }
}

/// The end of a quoted part that starts at `at`, past its closing quote. A
/// doubled quote stays inside.
fn quoted_end(source: &str, at: usize, quote: char) -> Option<usize> {
    let mut from = at + 1;
    loop {
        from += source[from..].find(quote)? + 1;
        if !source[from..].starts_with(quote) {
            return Some(from);
        }
        from += 1;
    }
}

/// Walk SQL from `at`, calling `stop(char, position)` for every character that
/// is not inside a string, quoted name, comment or dollar-quoted body. Returns
/// the position `stop` accepted.
pub(super) fn scan_sql(
    source: &str,
    at: usize,
    mut stop: impl FnMut(char, usize) -> bool,
) -> Option<usize> {
    let mut at = at;
    let mut previous = ' ';
    while let Some(c) = source[at..].chars().next() {
        let rest = &source[at..];
        let part_of_name = previous.is_alphanumeric() || previous == '_';
        previous = c;
        let skipped = if c == '\'' || c == '"' {
            Some(quoted_end(source, at, c)?)
        } else if rest.starts_with("--") {
            Some(rest.find('\n').map_or(source.len(), |n| at + n))
        } else if rest.starts_with("/*") {
            Some(at + rest.find("*/")? + 2)
        } else if c == '$' && !part_of_name {
            dollar_quote(source, at)
        } else {
            None
        };
        match skipped {
            Some(end) => at = end,
            None if stop(c, at) => return Some(at),
            None => at += c.len_utf8(),
        }
    }
    None
}

/// The end of a `$tag$ ... $tag$` body that starts at `at`, if one does.
fn dollar_quote(source: &str, at: usize) -> Option<usize> {
    let rest = &source[at + 1..];
    let tag = rest.find(|c: char| !(c.is_alphanumeric() || c == '_'))?;
    if !rest[tag..].starts_with('$') {
        return None;
    }
    let mark = &source[at..at + tag + 2];
    let body = at + mark.len();
    Some(body + source[body..].find(mark)? + mark.len())
}
