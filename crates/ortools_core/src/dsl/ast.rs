//! What a model text says, before any data is read.

use crate::model::{Cmp, Direction};

/// A model as written.
#[derive(Debug, Clone, PartialEq)]
pub struct Program {
    pub name: String,
    pub params: Vec<Param>,
    pub(super) sets: Vec<Set>,
    pub(super) vars: Vec<VarDecl>,
    pub(super) constraints: Vec<ConstraintDecl>,
    pub(super) goals: Vec<GoalDecl>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Param {
    pub name: String,
    /// A SQL type name, built from plain words only.
    pub sql_type: String,
}

/// Where in the source something stands, for errors.
pub(super) type At = usize;

#[derive(Debug, Clone, PartialEq)]
pub(super) struct Set {
    pub name: String,
    pub sql: Sql,
    pub at: At,
}

/// SQL text cut at its parameters: `text[0] params[0] text[1] ...`.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct Sql {
    pub text: Vec<String>,
    /// Positions in [`Program::params`].
    pub params: Vec<usize>,
}

#[derive(Debug, Clone, PartialEq)]
pub(super) struct VarDecl {
    pub name: String,
    pub index: Vec<Bind>,
    /// The set that lists the combinations that exist.
    pub within: Option<String>,
    pub domain: DomainDecl,
    pub at: At,
}

#[derive(Debug, Clone, PartialEq)]
pub(super) enum DomainDecl {
    Bool,
    Int(Expr, Expr),
    Real(Expr, Expr),
    /// A task: how long it takes, and the first and last moment it may run.
    Interval {
        duration: Expr,
        from: Expr,
        until: Expr,
    },
}

/// `e in employee where e.role = s.role`.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct Bind {
    pub alias: String,
    pub set: String,
    pub filter: Vec<(Expr, Expr)>,
    pub at: At,
}

#[derive(Debug, Clone, PartialEq)]
pub(super) struct ConstraintDecl {
    pub name: String,
    pub binds: Vec<Bind>,
    pub body: Body,
    pub at: At,
}

#[derive(Debug, Clone, PartialEq)]
pub(super) enum Body {
    Compare(Expr, Cmp, Expr),
    ExactlyOne(Vec<Member>),
    AtMostOne(Vec<Member>),
    /// The running tasks, each with what it needs (1 when not said), and how
    /// much there is.
    Running(Vec<(Member, Option<Expr>)>, Expr),
}

/// One argument of `exactly_one`: a variable, or one per row.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct Member {
    pub binds: Vec<Bind>,
    pub var: Expr,
}

#[derive(Debug, Clone, PartialEq)]
pub(super) struct GoalDecl {
    pub name: String,
    pub direction: Direction,
    pub priority: i64,
    pub weight: f64,
    pub expr: Expr,
    pub at: At,
}

#[derive(Debug, Clone, PartialEq)]
pub(super) struct Expr {
    pub kind: Kind,
    pub at: At,
}

#[derive(Debug, Clone, PartialEq)]
pub(super) enum Kind {
    Number(f64),
    Text(String),
    /// Position in [`Program::params`].
    Param(usize),
    /// A row of a set, or a variable without an index.
    Name(String),
    Column(String, String),
    Var(String, Vec<Expr>),
    /// When a task starts, or ends.
    Start(Box<Expr>),
    End(Box<Expr>),
    Sum(Vec<Bind>, Box<Expr>),
    Negate(Box<Expr>),
    Binary(char, Box<Expr>, Box<Expr>),
}
