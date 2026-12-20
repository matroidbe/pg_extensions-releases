//! The model language: a problem as text over sets of rows.
//!
//! ```text
//! model roster() {
//!   set employee = sql { SELECT id, rate FROM hr.employee }
//!   set shift    = sql { SELECT id FROM hr.shift }
//!   var works[employee, shift]: bool
//!   constraint staffed: for s in shift: exactly_one(e in employee: works[e, s])
//!   minimize wages: sum(e in employee, s in shift: e.rate * works[e, s])
//! }
//! ```
//!
//! [`parse`] checks everything the text alone can tell. [`expand`] asks the host
//! for the rows and builds a [`Model`](crate::model::Model). [`run`] solves it.
//! Design: `design/pg_ortools/model.md`.

mod ast;
mod expand;
mod lexer;
mod parser;
mod replan;
mod report;
mod saved;

pub use ast::{Param, Program};
pub use expand::{Expanded, Family, NamedGoal};
pub use report::{explain, run};

use serde_json::{Map, Value};

/// What is wrong with a model, and where in its text.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
#[error("{}{message}", match place { Some((line, column)) => format!("line {line}, column {column}: "), None => String::new() })]
pub struct Error {
    pub message: String,
    /// Line and column, counted from 1.
    pub place: Option<(usize, usize)>,
    at: Option<usize>,
}

impl Error {
    fn new(at: usize, message: impl Into<String>) -> Self {
        Error {
            at: Some(at),
            ..Error::plain(message)
        }
    }

    /// An error about the data or the call, not the text.
    pub fn plain(message: impl Into<String>) -> Self {
        Error {
            message: message.into(),
            place: None,
            at: None,
        }
    }

    fn locate(mut self, source: &str) -> Self {
        self.place = self.at.map(|at| {
            let before = &source[..at];
            let line = before.rsplit('\n').next().unwrap_or_default();
            (before.matches('\n').count() + 1, line.chars().count() + 1)
        });
        self
    }
}

/// One SQL query of a model.
#[derive(Debug, Clone, PartialEq)]
pub struct Query {
    pub text: String,
    /// The text form of each placeholder's value, in order; `None` is NULL.
    pub args: Vec<Option<String>>,
}

/// The host's database.
pub trait Rows {
    /// Run `query` and return its rows, columns by name.
    fn rows(&mut self, query: &Query) -> Result<Vec<Map<String, Value>>, String>;

    /// How argument `n` (from 1) is written in SQL. The default is PostgreSQL's.
    fn placeholder(&self, n: usize, sql_type: &str) -> String {
        format!("(${n}::text::{sql_type})")
    }
}

/// Parse a model and check every name in it.
pub fn parse(source: &str) -> Result<Program, Error> {
    parser::parse(source).map_err(|e| e.locate(source))
}

/// Parse `source` and fill it with data. `params` is a JSON object.
pub fn expand(source: &str, params: &Value, rows: &mut dyn Rows) -> Result<Expanded, Error> {
    let program = parse(source)?;
    expand::expand(&program, params, rows).map_err(|e| e.locate(source))
}

/// What a `replan` block is called and which model it is for.
pub fn replan_names(source: &str) -> Result<(String, String), Error> {
    replan::header(source).map_err(|e| e.locate(source))
}

/// Check a `replan` block against its model.
pub fn check_replan(source: &str, model: &str) -> Result<(), Error> {
    let program = parse(model)?;
    replan::parse(source, &program)
        .map(|_| ())
        .map_err(|e| e.locate(source))
}

/// Fill `model` with data, starting from the plan in use as `source` says. [`run`]
/// then also reports the `changes`.
pub fn expand_replan(
    source: &str,
    model: &str,
    params: &Value,
    rows: &mut dyn Rows,
) -> Result<Expanded, Error> {
    let mut expanded = expand(model, params, rows)?;
    let program = parse(model)?;
    let mut fill = || {
        let replan = replan::parse(source, &program)?;
        let current = replan::current(&replan, &program, params, rows)?;
        replan::apply(&mut expanded, &replan, &program, &current, params, rows)?;
        expanded.current = Some(current);
        Ok(())
    };
    fill().map_err(|e: Error| e.locate(source))?;
    Ok(expanded)
}

/// The plan in use, in a form that is equal when the plan is.
pub fn current_plan(
    source: &str,
    model: &str,
    params: &Value,
    rows: &mut dyn Rows,
) -> Result<Value, Error> {
    let program = parse(model)?;
    let mut read = || replan::current(&replan::parse(source, &program)?, &program, params, rows);
    let current = read().map_err(|e| e.locate(source))?;
    Ok(current.to_json())
}

impl Expanded {
    /// The plan a replan started from, as [`current_plan`] gives it.
    pub fn based_on(&self) -> Option<Value> {
        self.current.as_ref().map(|c| c.to_json())
    }
}
