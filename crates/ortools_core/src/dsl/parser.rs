//! Tokens to [`Program`], with every name checked. What only the data can tell,
//! such as whether a set has a column, is left to `expand`.

use super::ast::*;
use super::lexer::{scan_sql, tokens, Token};
use super::Error;
use crate::model::{Cmp, Direction};

pub(super) fn parse(source: &str) -> Result<Program, Error> {
    let mut p = Parser::new(source)?;
    let program = p.program()?;
    p.end()?;
    Ok(program)
}

/// Expressions nest at most this deep, so that no text overflows the stack.
const MAX_DEPTH: usize = 100;

pub(super) struct Parser {
    tokens: Vec<(Token, usize)>,
    next: usize,
    depth: usize,
    program: Program,
    /// The rows in scope, innermost last: alias and set.
    scope: Vec<(String, String)>,
    /// Whether an interval may stand here, rather than its start or end.
    interval_allowed: bool,
}

impl Parser {
    pub fn new(source: &str) -> Result<Self, Error> {
        Ok(Parser {
            tokens: tokens(source)?,
            next: 0,
            depth: 0,
            program: Program {
                name: String::new(),
                params: Vec::new(),
                sets: Vec::new(),
                vars: Vec::new(),
                constraints: Vec::new(),
                goals: Vec::new(),
            },
            scope: Vec::new(),
            interval_allowed: false,
        })
    }

    /// Read text about another model: its parameters and variables are known.
    pub fn use_names_of(&mut self, program: &Program) {
        self.program = program.clone();
    }

    // ---- tokens ----

    fn peek(&self) -> &Token {
        &self.tokens[self.next].0
    }

    pub fn at(&self) -> usize {
        self.tokens[self.next].1
    }

    /// The token after the next one.
    fn second(&self) -> &Token {
        let last = self.tokens.len() - 1;
        &self.tokens[(self.next + 1).min(last)].0
    }

    pub fn expected<T>(&self, what: &str) -> Result<T, Error> {
        let found = match self.peek() {
            Token::Ident(name) => name.clone(),
            Token::Number(n) => n.to_string(),
            Token::Text(text) => format!("'{text}'"),
            Token::Param(name) => format!("${name}"),
            Token::Sql(..) => "sql { ... }".into(),
            Token::Symbol(s) => s.to_string(),
            Token::End => "the end of the text".into(),
        };
        Err(Error::new(
            self.at(),
            format!("expected {what}, found {found}"),
        ))
    }

    pub fn accept(&mut self, symbol: &str) -> bool {
        let found = matches!(self.peek(), Token::Symbol(s) if *s == symbol);
        if found {
            self.next += 1;
        }
        found
    }

    pub fn expect(&mut self, symbol: &str) -> Result<(), Error> {
        if self.accept(symbol) {
            return Ok(());
        }
        self.expected(symbol)
    }

    fn is_word(&self, word: &str) -> bool {
        matches!(self.peek(), Token::Ident(name) if name == word)
    }

    pub fn accept_word(&mut self, word: &str) -> bool {
        let found = self.is_word(word);
        if found {
            self.next += 1;
        }
        found
    }

    pub fn expect_word(&mut self, word: &str) -> Result<(), Error> {
        if self.accept_word(word) {
            return Ok(());
        }
        self.expected(word)
    }

    pub fn name(&mut self, what: &str) -> Result<String, Error> {
        match self.peek().clone() {
            Token::Ident(name) => {
                self.next += 1;
                Ok(name)
            }
            _ => self.expected(what),
        }
    }

    pub fn number(&mut self, what: &str) -> Result<f64, Error> {
        let sign = if self.accept("-") { -1.0 } else { 1.0 };
        match *self.peek() {
            Token::Number(n) => {
                self.next += 1;
                Ok(sign * n)
            }
            _ => self.expected(what),
        }
    }

    /// Skip the unit of `per minute of run`, if there is one.
    pub fn accept_of(&mut self) -> Result<bool, Error> {
        let found = matches!(self.second(), Token::Ident(w) if w == "of");
        if found {
            self.name("a unit of time")?;
            self.expect_word("of")?;
        }
        Ok(found)
    }

    pub fn priority(&mut self) -> Result<i64, Error> {
        let at = self.at();
        let n = self.number("a priority")?;
        if n.fract() != 0.0 {
            return Err(Error::new(at, "a priority is a whole number"));
        }
        Ok(n as i64)
    }

    pub fn end(&mut self) -> Result<(), Error> {
        if *self.peek() == Token::End {
            return Ok(());
        }
        self.expected("nothing after the closing }")
    }

    // ---- declarations ----

    fn program(&mut self) -> Result<Program, Error> {
        self.expect_word("model")?;
        self.program.name = self.name("a name for the model")?;
        self.params()?;
        self.expect("{")?;
        while !self.accept("}") {
            let at = self.at();
            match self
                .name("set, var, interval, constraint, minimize or maximize")?
                .as_str()
            {
                "set" => self.set(at)?,
                "var" => self.var(at, false)?,
                "interval" => self.var(at, true)?,
                "constraint" => self.constraint(at)?,
                "minimize" => self.goal(at, Direction::Minimize)?,
                "maximize" => self.goal(at, Direction::Maximize)?,
                other => {
                    return Err(Error::new(
                        at,
                        format!(
                            "expected set, var, interval, constraint, minimize or maximize, \
                             found {other}"
                        ),
                    ))
                }
            }
        }
        Ok(self.program.clone())
    }

    fn params(&mut self) -> Result<(), Error> {
        self.expect("(")?;
        while !self.accept(")") {
            let at = self.at();
            let name = self.name("a parameter name or )")?;
            if self.program.params.iter().any(|p| p.name == name) {
                return Err(Error::new(at, format!("parameter {name} is defined twice")));
            }
            // Only words and [] reach the SQL, so a type cannot carry more.
            let mut sql_type = self.name("a type")?;
            while let Token::Ident(word) = self.peek().clone() {
                self.next += 1;
                sql_type = format!("{sql_type} {word}");
            }
            if self.accept("[") {
                self.expect("]")?;
                sql_type.push_str("[]");
            }
            self.program.params.push(Param { name, sql_type });
            if !self.accept(",") {
                self.expect(")")?;
                break;
            }
        }
        Ok(())
    }

    fn set(&mut self, at: At) -> Result<(), Error> {
        let name = self.new_name(at)?;
        self.expect("=")?;
        let sql = self.sql()?;
        self.program.sets.push(Set { name, sql, at });
        Ok(())
    }

    /// A name that no set or variable has yet.
    fn new_name(&mut self, at: At) -> Result<String, Error> {
        let name = self.name("a name")?;
        let p = &self.program;
        if p.sets.iter().any(|s| s.name == name) || p.vars.iter().any(|v| v.name == name) {
            return Err(Error::new(at, format!("{name} is defined twice")));
        }
        Ok(name)
    }

    pub fn sql(&mut self) -> Result<Sql, Error> {
        let Token::Sql(text, start) = self.peek().clone() else {
            return self.expected("sql { ... }");
        };
        self.next += 1;
        // Cut at every $name outside strings and comments.
        let mut marks = Vec::new();
        scan_sql(&text, 0, |c, at| {
            if c == '$' {
                marks.push(at);
            }
            false
        });
        let mut sql = Sql {
            text: Vec::new(),
            params: Vec::new(),
        };
        let mut from = 0;
        for at in marks {
            let name: String = text[at + 1..]
                .chars()
                .take_while(|c| c.is_alphanumeric() || *c == '_')
                .collect();
            sql.text.push(text[from..at].into());
            sql.params.push(self.param(&name, start + at)?);
            from = at + 1 + name.len();
        }
        let last = text[from..].trim_end();
        sql.text.push(last.strip_suffix(';').unwrap_or(last).into());
        Ok(sql)
    }

    fn param(&self, name: &str, at: At) -> Result<usize, Error> {
        let found = self.program.params.iter().position(|p| p.name == name);
        found.ok_or_else(|| Error::new(at, format!("${name} is not a parameter of this model")))
    }

    fn known_set(&self, name: &str, at: At) -> Result<(), Error> {
        if self.program.sets.iter().any(|s| s.name == name) {
            return Ok(());
        }
        Err(Error::new(at, format!("there is no set {name} above")))
    }

    fn var(&mut self, at: At, interval: bool) -> Result<(), Error> {
        let name = self.new_name(at)?;
        let mut index: Vec<Bind> = Vec::new();
        if self.accept("[") {
            loop {
                let at = self.at();
                let first = self.name("a set")?;
                let (alias, set) = if self.accept_word("in") {
                    (first, self.name("a set")?)
                } else {
                    (first.clone(), first)
                };
                self.known_set(&set, at)?;
                if index.iter().any(|b| b.alias == alias) {
                    let message = format!("{alias} is used twice: name them, as in a in {set}");
                    return Err(Error::new(at, message));
                }
                index.push(Bind {
                    alias,
                    set,
                    filter: Vec::new(),
                    at,
                });
                if !self.accept(",") {
                    break;
                }
            }
            self.expect("]")?;
        }
        let within = if self.accept_word("in") {
            let at = self.at();
            let set = self.name("a set")?;
            self.known_set(&set, at)?;
            if index.is_empty() {
                return Err(Error::new(
                    at,
                    format!("{name} has no index to look up in {set}"),
                ));
            }
            Some(set)
        } else {
            None
        };
        self.expect(":")?;
        let depth = self.enter(&index);
        let domain = if interval {
            let duration = self.expr()?;
            self.expect_word("within")?;
            let (from, until) = self.range()?;
            DomainDecl::Interval {
                duration,
                from,
                until,
            }
        } else {
            self.domain()?
        };
        self.scope.truncate(depth);
        self.program.vars.push(VarDecl {
            name,
            index,
            within,
            domain,
            at,
        });
        Ok(())
    }

    fn domain(&mut self) -> Result<DomainDecl, Error> {
        Ok(match self.name("bool, int or real")?.as_str() {
            "bool" => DomainDecl::Bool,
            "int" => {
                let (min, max) = self.range()?;
                DomainDecl::Int(min, max)
            }
            "real" => {
                let (min, max) = self.range()?;
                DomainDecl::Real(min, max)
            }
            other => {
                let message = format!("expected bool, int or real, found {other}");
                return Err(Error::new(self.tokens[self.next - 1].1, message));
            }
        })
    }

    fn range(&mut self) -> Result<(Expr, Expr), Error> {
        let min = self.expr()?;
        self.expect("..")?;
        Ok((min, self.expr()?))
    }

    fn constraint(&mut self, at: At) -> Result<(), Error> {
        let name = self.name("a name for the constraint")?;
        if self.program.constraints.iter().any(|c| c.name == name) {
            return Err(Error::new(
                at,
                format!("constraint {name} is defined twice"),
            ));
        }
        self.expect(":")?;
        let depth = self.scope.len();
        let binds = if self.accept_word("for") {
            let binds = self.binds()?;
            self.expect(":")?;
            binds
        } else {
            Vec::new()
        };
        let body = self.body()?;
        self.scope.truncate(depth);
        self.program.constraints.push(ConstraintDecl {
            name,
            binds,
            body,
            at,
        });
        Ok(())
    }

    fn body(&mut self) -> Result<Body, Error> {
        if self.accept_word("exactly_one") {
            return Ok(Body::ExactlyOne(self.members()?));
        }
        if self.accept_word("at_most_one") {
            return Ok(Body::AtMostOne(self.members()?));
        }
        if self.is_word("running") && matches!(self.second(), Token::Symbol("(")) {
            self.next += 1;
            return self.running();
        }
        let left = self.expr()?;
        let cmp = match self.peek() {
            Token::Symbol("<=") => Cmp::Le,
            Token::Symbol(">=") => Cmp::Ge,
            Token::Symbol("=" | "==") => Cmp::Eq,
            Token::Symbol(s @ ("<" | ">" | "!=" | "<>")) => {
                let message = format!("a constraint cannot use {s}: use <=, >= or =");
                return Err(Error::new(self.at(), message));
            }
            _ => return self.expected("<=, >= or ="),
        };
        self.next += 1;
        Ok(Body::Compare(left, cmp, self.expr()?))
    }

    /// `running(s in step: run[s]) <= 2`, or with what each needs:
    /// `running(s in step: s.cooks * run[s]) <= 5`.
    fn running(&mut self) -> Result<Body, Error> {
        self.expect("(")?;
        let mut members = Vec::new();
        loop {
            let depth = self.scope.len();
            let binds = self.optional_binds()?;
            self.interval_allowed = true;
            let expr = self.product()?;
            self.interval_allowed = false;
            let (demand, var) = match expr.kind {
                Kind::Binary('*', demand, var) => (Some(*demand), *var),
                _ => (None, expr),
            };
            match &var.kind {
                Kind::Var(name, _) | Kind::Name(name) if self.is_interval(name) => {}
                _ => return Err(Error::new(var.at, "expected an interval here")),
            }
            self.scope.truncate(depth);
            members.push((Member { binds, var }, demand));
            if !self.accept(",") {
                break;
            }
        }
        self.expect(")")?;
        self.expect("<=")?;
        Ok(Body::Running(members, self.expr()?))
    }

    fn optional_binds(&mut self) -> Result<Vec<Bind>, Error> {
        if !matches!(self.second(), Token::Ident(w) if w == "in") {
            return Ok(Vec::new());
        }
        let binds = self.binds()?;
        self.expect(":")?;
        Ok(binds)
    }

    fn is_interval(&self, var: &str) -> bool {
        let mut vars = self.program.vars.iter();
        vars.any(|v| v.name == var && matches!(v.domain, DomainDecl::Interval { .. }))
    }

    fn members(&mut self) -> Result<Vec<Member>, Error> {
        self.expect("(")?;
        let mut members = Vec::new();
        loop {
            let depth = self.scope.len();
            let binds = self.optional_binds()?;
            let var = self.expr()?;
            match &var.kind {
                Kind::Var(name, _) | Kind::Name(name) if self.is_bool(name) => {}
                _ => return Err(Error::new(var.at, "expected a bool variable here")),
            }
            self.scope.truncate(depth);
            members.push(Member { binds, var });
            if !self.accept(",") {
                break;
            }
        }
        self.expect(")")?;
        Ok(members)
    }

    fn is_bool(&self, var: &str) -> bool {
        let mut vars = self.program.vars.iter();
        vars.any(|v| v.name == var && v.domain == DomainDecl::Bool)
    }

    fn goal(&mut self, at: At, direction: Direction) -> Result<(), Error> {
        let mut priority = 1;
        let mut weight = 1.0;
        loop {
            if self.is_word("priority") && matches!(self.second(), Token::Number(_)) {
                self.next += 1;
                priority = self.priority()?;
            } else if self.is_word("weight") && matches!(self.second(), Token::Number(_)) {
                self.next += 1;
                weight = self.number("a weight")?;
            } else {
                break;
            }
        }
        let name = self.name("a name for the goal")?;
        if self.program.goals.iter().any(|g| g.name == name) {
            return Err(Error::new(at, format!("goal {name} is defined twice")));
        }
        self.expect(":")?;
        let expr = self.expr()?;
        self.program.goals.push(GoalDecl {
            name,
            direction,
            priority,
            weight,
            expr,
            at,
        });
        Ok(())
    }

    // ---- rows ----

    fn enter(&mut self, binds: &[Bind]) -> usize {
        let depth = self.scope.len();
        let names = binds.iter().map(|b| (b.alias.clone(), b.set.clone()));
        self.scope.extend(names);
        depth
    }

    /// `e in employee where e.role = s.role, s in shift`. Stays in scope until
    /// the caller truncates it.
    fn binds(&mut self) -> Result<Vec<Bind>, Error> {
        let mut binds = Vec::new();
        loop {
            let at = self.at();
            let alias = self.name("a name for the row")?;
            self.expect_word("in")?;
            let set_at = self.at();
            let set = self.name("a set")?;
            self.known_set(&set, set_at)?;
            if self.scope.iter().any(|(a, _)| *a == alias) {
                return Err(Error::new(at, format!("{alias} already names another row")));
            }
            self.scope.push((alias.clone(), set.clone()));
            let mut filter = Vec::new();
            if self.accept_word("where") {
                loop {
                    let left = self.expr()?;
                    if !(self.accept("=") || self.accept("==")) {
                        return self.expected("= (other conditions belong in the sql of the set)");
                    }
                    filter.push((left, self.expr()?));
                    if !self.accept_word("and") {
                        break;
                    }
                }
            }
            binds.push(Bind {
                alias,
                set,
                filter,
                at,
            });
            if !self.accept(",") {
                return Ok(binds);
            }
        }
    }

    // ---- expressions ----

    fn expr(&mut self) -> Result<Expr, Error> {
        self.depth += 1;
        if self.depth > MAX_DEPTH {
            return Err(Error::new(self.at(), "this is nested too deeply"));
        }
        let mut left = self.product()?;
        while let Token::Symbol(op @ ("+" | "-")) = *self.peek() {
            left = self.binary(left, op, Self::product)?;
        }
        self.depth -= 1;
        Ok(left)
    }

    fn product(&mut self) -> Result<Expr, Error> {
        let mut left = self.unary()?;
        while let Token::Symbol(op @ ("*" | "/")) = *self.peek() {
            left = self.binary(left, op, Self::unary)?;
        }
        Ok(left)
    }

    fn binary(
        &mut self,
        left: Expr,
        op: &str,
        right: fn(&mut Self) -> Result<Expr, Error>,
    ) -> Result<Expr, Error> {
        let at = self.at();
        self.next += 1;
        let right = right(self)?;
        let op = op.chars().next().unwrap_or('+');
        Ok(Expr {
            kind: Kind::Binary(op, Box::new(left), Box::new(right)),
            at,
        })
    }

    fn unary(&mut self) -> Result<Expr, Error> {
        let at = self.at();
        let mut negative = false;
        while self.accept("-") {
            negative = !negative;
        }
        let inner = self.atom()?;
        if !negative {
            return Ok(inner);
        }
        Ok(Expr {
            kind: Kind::Negate(Box::new(inner)),
            at,
        })
    }

    fn atom(&mut self) -> Result<Expr, Error> {
        let at = self.at();
        if self.accept("(") {
            let inner = self.expr()?;
            self.expect(")")?;
            return Ok(inner);
        }
        let kind = match self.peek().clone() {
            Token::Number(n) => {
                self.next += 1;
                Kind::Number(n)
            }
            Token::Text(text) => {
                self.next += 1;
                Kind::Text(text)
            }
            Token::Param(name) => {
                self.next += 1;
                Kind::Param(self.param(&name, at)?)
            }
            Token::Ident(name) => {
                self.next += 1;
                self.named(name, at)?
            }
            _ => return self.expected("a value"),
        };
        Ok(Expr { kind, at })
    }

    fn named(&mut self, name: String, at: At) -> Result<Kind, Error> {
        if name == "sum" && self.accept("(") {
            let depth = self.scope.len();
            let binds = self.binds()?;
            self.expect(":")?;
            let body = self.expr()?;
            self.scope.truncate(depth);
            self.expect(")")?;
            return Ok(Kind::Sum(binds, Box::new(body)));
        }
        if matches!(name.as_str(), "start" | "end") && self.accept("(") {
            self.interval_allowed = true;
            let task = self.atom()?;
            self.interval_allowed = false;
            match &task.kind {
                Kind::Var(var, _) | Kind::Name(var) if self.is_interval(var) => {}
                _ => return Err(Error::new(task.at, "expected an interval here")),
            }
            self.expect(")")?;
            return Ok(if name == "start" {
                Kind::Start(Box::new(task))
            } else {
                Kind::End(Box::new(task))
            });
        }
        if self.scope.iter().any(|(alias, _)| *alias == name) {
            if self.accept(".") {
                let column = self.name("a column")?;
                return Ok(Kind::Column(name, column));
            }
            return Ok(Kind::Name(name));
        }
        let var = self.program.vars.iter().find(|v| v.name == name);
        let Some(var) = var else {
            return Err(Error::new(
                at,
                format!("{name} is not a variable above, nor a row in scope"),
            ));
        };
        let takes = var.index.len();
        if matches!(var.domain, DomainDecl::Interval { .. }) && !self.interval_allowed {
            let message = format!("{name} is an interval: use start({name}...) or end({name}...)");
            return Err(Error::new(at, message));
        }
        // Not inside its own index.
        let allowed = std::mem::take(&mut self.interval_allowed);
        let mut index = Vec::new();
        if self.accept("[") {
            loop {
                index.push(self.expr()?);
                if !self.accept(",") {
                    break;
                }
            }
            self.expect("]")?;
        }
        self.interval_allowed = allowed;
        if index.len() != takes {
            let message = format!("{name} takes {takes} index values, found {}", index.len());
            return Err(Error::new(at, message));
        }
        Ok(if takes == 0 {
            Kind::Name(name)
        } else {
            Kind::Var(name, index)
        })
    }
}
