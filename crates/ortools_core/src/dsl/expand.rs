//! [`Program`] plus rows to a [`Model`]: one variable and one rule per row.

use super::ast::*;
use super::replan::Current;
use super::{Error, Query, Rows};
use crate::model::{Cmp, Direction, Domain, LinExpr, Model, Rule, Task, VarId};
use crate::solve::Goal;
use serde_json::{Map, Value as Json};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::ops::Range;
use std::sync::Arc;

/// Larger than any solver here finishes, and small enough to build in memory.
const MAX_SIZE: usize = 5_000_000;

/// A value from a table or the text.
#[derive(Debug, Clone)]
pub(super) enum Value {
    Null,
    Bool(bool),
    Int(i64),
    Number(f64),
    Text(Arc<str>),
}

impl Value {
    pub fn read(json: &Json) -> Value {
        match json {
            Json::Null => Value::Null,
            Json::Bool(b) => Value::Bool(*b),
            Json::Number(n) => match n.as_i64() {
                Some(n) => Value::Int(n),
                None => Value::number(n.as_f64().unwrap_or(f64::NAN)),
            },
            Json::String(s) => Value::Text(s.as_str().into()),
            other => Value::Text(other.to_string().into()),
        }
    }

    /// 5.0 and 5 are the same key.
    fn number(n: f64) -> Value {
        if n.fract() == 0.0 && n.abs() < 9e15 {
            Value::Int(n as i64)
        } else {
            Value::Number(n)
        }
    }

    fn as_number(&self) -> Option<f64> {
        match self {
            Value::Int(n) => Some(*n as f64),
            Value::Number(n) => Some(*n),
            Value::Bool(b) => Some(f64::from(u8::from(*b))),
            _ => None,
        }
    }

    pub fn to_json(&self) -> Json {
        match self {
            Value::Null => Json::Null,
            Value::Bool(b) => (*b).into(),
            Value::Int(n) => (*n).into(),
            Value::Number(n) => (*n).into(),
            Value::Text(s) => s.as_ref().into(),
        }
    }
}

impl std::fmt::Display for Value {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Value::Null => f.write_str("null"),
            Value::Bool(b) => write!(f, "{b}"),
            Value::Int(n) => write!(f, "{n}"),
            Value::Number(n) => write!(f, "{n}"),
            Value::Text(s) => f.write_str(s),
        }
    }
}

impl PartialEq for Value {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Value::Null, Value::Null) => true,
            (Value::Bool(a), Value::Bool(b)) => a == b,
            (Value::Int(a), Value::Int(b)) => a == b,
            (Value::Number(a), Value::Number(b)) => a.to_bits() == b.to_bits(),
            (Value::Text(a), Value::Text(b)) => a == b,
            _ => false,
        }
    }
}
impl Eq for Value {}

impl Hash for Value {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            Value::Null => 0u8.hash(state),
            Value::Bool(b) => b.hash(state),
            Value::Int(n) => n.hash(state),
            Value::Number(n) => n.to_bits().hash(state),
            Value::Text(s) => s.hash(state),
        }
    }
}

/// The rows of one set.
struct Table {
    name: String,
    columns: Vec<String>,
    rows: Vec<Vec<Value>>,
    /// Position of `id` in `columns`, for a set that has one.
    id: Option<usize>,
    ids: HashSet<Value>,
}

impl Table {
    fn read(set: &Set, rows: Vec<Map<String, Json>>) -> Result<Table, Error> {
        let error = |message: String| Error::new(set.at, format!("set {}: {message}", set.name));
        if rows.len() > MAX_SIZE {
            return Err(error(format!("more than {MAX_SIZE} rows")));
        }
        let columns: Vec<String> = match rows.first() {
            Some(first) => first.keys().cloned().collect(),
            None => Vec::new(),
        };
        let cells = |row: &Map<String, Json>| -> Vec<Value> {
            let cell = |c| row.get(c).map_or(Value::Null, Value::read);
            columns.iter().map(cell).collect()
        };
        let rows: Vec<Vec<Value>> = rows.iter().map(cells).collect();
        let id = columns.iter().position(|c| c == "id");
        let mut ids = HashSet::new();
        for row in &rows {
            let Some(key) = id.map(|i| row[i].clone()) else {
                break;
            };
            if key == Value::Null {
                return Err(error("a row has no id".into()));
            }
            if let Some(twice) = ids.replace(key) {
                return Err(error(format!("id {twice} appears twice")));
            }
        }
        Ok(Table {
            name: set.name.clone(),
            columns,
            rows,
            id,
            ids,
        })
    }

    /// How an error calls a row: its id, or all its columns.
    fn label(&self, row: &[Value]) -> String {
        match self.id {
            Some(i) => format!("{} {}", self.name, row[i]),
            None => {
                let cells = self.columns.iter().zip(row);
                let cells: Vec<String> = cells.map(|(c, v)| format!("{c} {v}")).collect();
                format!("{} ({})", self.name, cells.join(", "))
            }
        }
    }
}

/// The variables of one declaration.
pub struct Family {
    pub name: String,
    /// What each index value is called.
    pub columns: Vec<String>,
    pub(super) keys: Vec<(Vec<Value>, VarId)>,
    pub(super) by_key: HashMap<Vec<Value>, VarId>,
    pub(super) shape: Shape,
}

/// What the values of a family mean.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub(super) enum Shape {
    Bool,
    Number,
    /// Starts; how long each takes, in the order of the keys.
    Interval(Vec<i64>),
}

/// A goal as written, to report its value.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct NamedGoal {
    pub name: String,
    pub priority: i64,
    pub direction: Direction,
    pub expr: LinExpr,
}

/// A model text filled with data, ready to solve.
pub struct Expanded {
    pub model: Model,
    /// What to optimise, most important first.
    pub goals: Vec<Goal>,
    pub named_goals: Vec<NamedGoal>,
    pub vars: Vec<Family>,
    /// Which of the model's constraints each declaration became.
    pub families: Vec<(String, Range<usize>)>,
    /// Rows per set.
    pub sets: Vec<(String, usize)>,
    /// Per variable, how many references named a row outside its sets.
    pub ignored: BTreeMap<String, usize>,
    /// The plan it starts from, for a replan.
    pub(super) current: Option<Current>,
}

pub(super) fn expand(
    program: &Program,
    params: &Json,
    rows: &mut dyn Rows,
) -> Result<Expanded, Error> {
    let params = read_params(program, params)?;
    let mut tables = Vec::new();
    for set in &program.sets {
        let query = bind(&set.sql, &program.params, &params, rows);
        let found = rows
            .rows(&query)
            .map_err(|e| Error::new(set.at, format!("set {}: {e}", set.name)))?;
        tables.push(Table::read(set, found)?);
    }
    let mut e = Expander {
        params: params
            .iter()
            .map(|p| p.as_ref().map_or(Value::Null, Value::read))
            .collect(),
        program,
        model: Model::new(),
        vars: Vec::new(),
        ignored: BTreeMap::new(),
        tables,
    };
    for var in &program.vars {
        e.declare(var)?;
    }
    let mut families = Vec::new();
    for c in &program.constraints {
        let from = e.model.constraints().len();
        e.constrain(c)?;
        families.push((c.name.clone(), from..e.model.constraints().len()));
    }
    let mut goals: Vec<Goal> = Vec::new();
    let mut named_goals = Vec::new();
    for g in &program.goals {
        let expr = e.linear(&g.expr, &mut Vec::new())?.unwrap_or_default();
        let sign = match g.direction {
            Direction::Minimize => 1.0,
            Direction::Maximize => -1.0,
        };
        add_goal(&mut goals, g.priority, &expr, sign * g.weight);
        named_goals.push(NamedGoal {
            name: g.name.clone(),
            priority: g.priority,
            direction: g.direction,
            expr,
        });
    }
    Ok(Expanded {
        sets: e
            .tables
            .iter()
            .map(|t| (t.name.clone(), t.rows.len()))
            .collect(),
        model: e.model,
        goals,
        named_goals,
        vars: e.vars,
        families,
        ignored: e.ignored,
        current: None,
    })
}

/// Goals of one priority add up.
pub(super) fn add_goal(goals: &mut Vec<Goal>, priority: i64, expr: &LinExpr, factor: f64) {
    let at = goals.partition_point(|g| g.priority < priority);
    if goals.get(at).is_none_or(|g| g.priority != priority) {
        let minimize = LinExpr::default();
        goals.insert(at, Goal { priority, minimize });
    }
    goals[at].minimize.add_scaled(expr, factor);
}

/// One JSON value per declared parameter; `None` for null. A name the model does
/// not have is an error: it is a typing mistake more often than not.
pub(super) fn read_params(program: &Program, given: &Json) -> Result<Vec<Option<Json>>, Error> {
    let empty = Map::new();
    let given = match given {
        Json::Null => &empty,
        Json::Object(given) => given,
        _ => return Err(Error::plain("parameters must be a JSON object")),
    };
    let known = |name: &String| program.params.iter().any(|p| p.name == *name);
    if let Some(name) = given.keys().find(|name| !known(name)) {
        return Err(Error::plain(format!(
            "model {} has no parameter {name}",
            program.name
        )));
    }
    let mut params = program.params.iter();
    params
        .try_fold(Vec::new(), |mut out, p| {
            let value = given.get(&p.name)?;
            out.push((!value.is_null()).then(|| value.clone()));
            Some(out)
        })
        .ok_or_else(|| {
            let missing = program.params.iter().find(|p| !given.contains_key(&p.name));
            let name = missing.map_or("", |p| p.name.as_str());
            Error::plain(format!("parameter {name} is missing"))
        })
}

pub(super) fn bind(
    sql: &Sql,
    declared: &[Param],
    values: &[Option<Json>],
    rows: &dyn Rows,
) -> Query {
    let mut text = sql.text[0].clone();
    let mut args = Vec::new();
    for (&p, after) in sql.params.iter().zip(&sql.text[1..]) {
        args.push(values[p].as_ref().map(as_sql_text));
        text.push_str(&rows.placeholder(args.len(), &declared[p].sql_type));
        text.push_str(after);
    }
    Query { text, args }
}

/// A parameter as PostgreSQL reads it from text; a list becomes an array.
fn as_sql_text(value: &Json) -> String {
    match value {
        Json::String(s) => s.clone(),
        Json::Array(items) => {
            let quote = |item: &Json| match item {
                Json::Null => "NULL".to_string(),
                Json::Array(_) => as_sql_text(item),
                other => {
                    let text = as_sql_text(other).replace('\\', "\\\\");
                    format!("\"{}\"", text.replace('"', "\\\""))
                }
            };
            format!(
                "{{{}}}",
                items.iter().map(quote).collect::<Vec<_>>().join(",")
            )
        }
        other => other.to_string(),
    }
}

/// A row in scope: its alias, its table and its position.
type Scope<'a> = Vec<(&'a str, usize, usize)>;

struct Expander<'a> {
    program: &'a Program,
    params: Vec<Value>,
    tables: Vec<Table>,
    model: Model,
    vars: Vec<Family>,
    ignored: BTreeMap<String, usize>,
}

/// What a variable reference found.
enum Found {
    Var(VarId),
    /// No such variable: a bool that does not exist is 0.
    Zero,
    /// No such number: whatever depends on it does not apply.
    Nothing,
}

impl<'a> Expander<'a> {
    fn table(&self, name: &str) -> usize {
        // The parser checked the name.
        let found = self.tables.iter().position(|t| t.name == name);
        found.unwrap_or_default()
    }

    /// The set a variable is indexed by needs an id column, unless it is empty.
    fn index_table(&self, bind: &Bind) -> Result<usize, Error> {
        let t = self.table(&bind.set);
        if self.tables[t].id.is_none() && !self.tables[t].rows.is_empty() {
            let message = format!("set {} needs a column id to index a variable", bind.set);
            return Err(Error::new(bind.at, message));
        }
        Ok(t)
    }

    fn declare(&mut self, var: &'a VarDecl) -> Result<(), Error> {
        let tables = var
            .index
            .iter()
            .map(|b| self.index_table(b))
            .collect::<Result<Vec<_>, _>>()?;
        self.vars.push(Family {
            name: var.name.clone(),
            columns: var.index.iter().map(|b| b.alias.clone()).collect(),
            keys: Vec::new(),
            by_key: HashMap::new(),
            shape: match var.domain {
                DomainDecl::Bool => Shape::Bool,
                DomainDecl::Interval { .. } => Shape::Interval(Vec::new()),
                _ => Shape::Number,
            },
        });
        // Positions of the rows that exist together, one per index.
        let mut combinations: Vec<Vec<usize>> = Vec::new();
        if let Some(within) = &var.within {
            let list = &self.tables[self.table(within)];
            let mut from = Vec::new();
            for b in &var.index {
                // Named after the alias, or after the set.
                let column = |n: &str| list.columns.iter().position(|c| c == n);
                match column(&b.alias).or_else(|| column(&b.set)) {
                    Some(c) => from.push(c),
                    None if list.rows.is_empty() => from.push(0),
                    None => {
                        let message = format!("set {within} has no column {}", b.alias);
                        return Err(Error::new(var.at, message));
                    }
                }
            }
            let position: Vec<HashMap<&Value, usize>> = tables
                .iter()
                .map(|&t| {
                    let t = &self.tables[t];
                    let id = t.id.unwrap_or_default();
                    t.rows
                        .iter()
                        .enumerate()
                        .map(|(n, r)| (&r[id], n))
                        .collect()
                })
                .collect();
            let mut seen = HashSet::new();
            let mut outside = 0;
            for row in &list.rows {
                let at = from.iter().zip(&position).map(|(&c, p)| p.get(&row[c]));
                match at.map(|p| p.copied()).collect::<Option<Vec<usize>>>() {
                    Some(at) if seen.insert(at.clone()) => combinations.push(at),
                    Some(_) => {}
                    None => outside += 1,
                }
            }
            if outside > 0 {
                *self.ignored.entry(within.clone()).or_default() += outside;
            }
        } else {
            let sizes = tables.iter().map(|&t| self.tables[t].rows.len());
            let total = sizes.fold(1usize, |n, size| n.saturating_mul(size));
            if total > MAX_SIZE {
                let message = format!(
                    "{} would have {total} variables, more than {MAX_SIZE}: list the \
                     combinations that exist with in",
                    var.name
                );
                return Err(Error::new(var.at, message));
            }
            combinations.push(Vec::new());
            for &t in &tables {
                let rows = 0..self.tables[t].rows.len();
                combinations = combinations
                    .iter()
                    .flat_map(|c| rows.clone().map(move |r| [c.as_slice(), &[r]].concat()))
                    .collect();
            }
        }
        for at in combinations {
            let scope_rows = var.index.iter().zip(&tables).zip(&at);
            let mut scope: Scope = scope_rows.map(|((b, &t), &r)| (&*b.alias, t, r)).collect();
            let domain = match &var.domain {
                DomainDecl::Bool => Domain::Bool,
                DomainDecl::Int(min, max) => Domain::Int {
                    min: self.constant(min, &mut scope)?.ceil() as i64,
                    max: self.constant(max, &mut scope)?.floor() as i64,
                },
                DomainDecl::Real(min, max) => Domain::Real {
                    min: self.constant(min, &mut scope)?,
                    max: self.constant(max, &mut scope)?,
                },
                DomainDecl::Interval {
                    duration,
                    from,
                    until,
                } => {
                    let takes = self.duration(duration, &mut scope)?;
                    if let Some(Shape::Interval(all)) = self.vars.last_mut().map(|f| &mut f.shape) {
                        all.push(takes);
                    }
                    Domain::Int {
                        min: self.constant(from, &mut scope)?.ceil() as i64,
                        max: self.constant(until, &mut scope)?.floor() as i64 - takes,
                    }
                }
            };
            let id = |(&t, &r): (&usize, &usize)| {
                let t = &self.tables[t];
                t.rows[r][t.id.unwrap_or_default()].clone()
            };
            let key: Vec<Value> = tables.iter().zip(&at).map(id).collect();
            let label: Vec<String> = key.iter().map(Value::to_string).collect();
            let name = if key.is_empty() {
                var.name.clone()
            } else {
                format!("{}[{}]", var.name, label.join(", "))
            };
            let v = self
                .model
                .add_var(name, domain)
                .map_err(|e| Error::new(var.at, e.to_string()))?;
            if let Some(family) = self.vars.last_mut() {
                family.by_key.insert(key.clone(), v);
                family.keys.push((key, v));
            }
        }
        Ok(())
    }

    /// A count of whole units, not below zero.
    fn duration(&mut self, expr: &'a Expr, scope: &mut Scope<'a>) -> Result<i64, Error> {
        let n = self.constant(expr, scope)?;
        if n < 0.0 || n.fract() != 0.0 || n > 1e9 {
            let rows: Vec<String> = scope
                .iter()
                .map(|&(_, t, r)| self.tables[t].label(&self.tables[t].rows[r]))
                .collect();
            let message = format!("{n} for {} is not a whole number from 0", rows.join(", "));
            return Err(Error::new(expr.at, message));
        }
        Ok(n as i64)
    }

    /// Call `each` for every combination of rows the binds allow.
    fn for_rows(
        &mut self,
        binds: &'a [Bind],
        scope: &mut Scope<'a>,
        each: &mut dyn FnMut(&mut Self, &mut Scope<'a>) -> Result<(), Error>,
    ) -> Result<(), Error> {
        let Some((bind, rest)) = binds.split_first() else {
            return each(self, scope);
        };
        let t = self.table(&bind.set);
        for r in 0..self.tables[t].rows.len() {
            scope.push((&bind.alias, t, r));
            let mut keep = true;
            for (left, right) in &bind.filter {
                let same = self.value(left, scope)? == self.value(right, scope)?;
                keep = keep && same;
            }
            if keep {
                self.for_rows(rest, scope, each)?;
            }
            scope.pop();
        }
        Ok(())
    }

    fn constrain(&mut self, c: &'a ConstraintDecl) -> Result<(), Error> {
        self.for_rows(&c.binds, &mut Vec::new(), &mut |e, scope| {
            if e.model.constraints().len() >= MAX_SIZE {
                let message = format!("the model has more than {MAX_SIZE} constraints");
                return Err(Error::new(c.at, message));
            }
            let Some(rule) = e.rule(&c.body, scope)? else {
                return Ok(());
            };
            let rows: Vec<String> = scope
                .iter()
                .map(|&(_, t, r)| e.tables[t].label(&e.tables[t].rows[r]))
                .collect();
            let name = if rows.is_empty() {
                c.name.clone()
            } else {
                format!("{} for {}", c.name, rows.join(", "))
            };
            e.model.add_constraint(name, rule);
            Ok(())
        })
    }

    /// `None` when the rule holds whatever is chosen.
    fn rule(&mut self, body: &'a Body, scope: &mut Scope<'a>) -> Result<Option<Rule>, Error> {
        let (members, exactly) = match body {
            Body::Compare(left, cmp, right) => {
                let (Some(mut expr), Some(right)) =
                    (self.linear(left, scope)?, self.linear(right, scope)?)
                else {
                    return Ok(None);
                };
                expr.add_scaled(&right, -1.0);
                let rhs = -std::mem::take(&mut expr.constant);
                if expr.terms().next().is_none() {
                    let holds = match cmp {
                        Cmp::Le => rhs >= -1e-9,
                        Cmp::Ge => rhs <= 1e-9,
                        Cmp::Eq => rhs.abs() <= 1e-9,
                    };
                    if holds {
                        return Ok(None);
                    }
                }
                return Ok(Some(Rule::Linear {
                    expr,
                    cmp: *cmp,
                    rhs,
                }));
            }
            Body::Running(members, most) => {
                let mut tasks = Vec::new();
                for (m, demand) in members {
                    self.for_rows(&m.binds, scope, &mut |e, scope| {
                        let demand = match demand {
                            Some(demand) => e.duration(demand, scope)?,
                            None => 1,
                        };
                        if let Found::Var(start) = e.reference(&m.var, scope)? {
                            tasks.push(Task {
                                start,
                                duration: e.takes(&m.var, start),
                                demand,
                            });
                        }
                        Ok(())
                    })?;
                }
                let capacity = self.constant(most, scope)?.floor() as i64;
                let full = tasks.iter().map(|t| t.demand).sum::<i64>() <= capacity;
                return Ok((!full).then_some(Rule::Cumulative { tasks, capacity }));
            }
            Body::ExactlyOne(members) => (members, true),
            Body::AtMostOne(members) => (members, false),
        };
        let mut of = Vec::new();
        for m in members {
            self.for_rows(&m.binds, scope, &mut |e, scope| {
                if let Found::Var(v) = e.reference(&m.var, scope)? {
                    of.push(v);
                }
                Ok(())
            })?;
        }
        Ok(match (exactly, of.len()) {
            (false, 0 | 1) => None,
            (false, _) => Some(Rule::AtMostOne(of)),
            (true, _) => Some(Rule::ExactlyOne(of)),
        })
    }

    /// How long the task of `start` takes.
    fn takes(&self, var: &Expr, start: VarId) -> i64 {
        let (Kind::Var(name, _) | Kind::Name(name)) = &var.kind else {
            return 0;
        };
        let family = self.vars.iter().find(|f| f.name == *name);
        family.map_or(0, |f| f.takes(start))
    }

    fn reference(&mut self, expr: &'a Expr, scope: &mut Scope<'a>) -> Result<Found, Error> {
        let (name, index): (&str, &'a [Expr]) = match &expr.kind {
            Kind::Var(name, index) => (name, index),
            Kind::Name(name) => (name, &[]),
            _ => return Err(Error::new(expr.at, "expected a variable here")),
        };
        let mut key = Vec::with_capacity(index.len());
        for i in index {
            key.push(self.value(i, scope)?);
        }
        let Some(n) = self.vars.iter().position(|f| f.name == name) else {
            return Err(Error::new(expr.at, format!("{name} is not a variable")));
        };
        if let Some(&v) = self.vars[n].by_key.get(&key) {
            return Ok(Found::Var(v));
        }
        // A combination that cannot occur is normal; a row outside the sets is
        // worth a mention in `explain`.
        let binds = &self.program.vars[n].index;
        let known = |(b, k): (&Bind, &Value)| self.tables[self.table(&b.set)].ids.contains(k);
        if !binds.iter().zip(&key).all(known) {
            *self.ignored.entry(name.to_string()).or_default() += 1;
        }
        Ok(if matches!(self.vars[n].shape, Shape::Bool) {
            Found::Zero
        } else {
            Found::Nothing
        })
    }

    /// A value that does not depend on a decision.
    fn value(&mut self, expr: &'a Expr, scope: &mut Scope<'a>) -> Result<Value, Error> {
        Ok(match &expr.kind {
            Kind::Text(text) => Value::Text(text.as_str().into()),
            Kind::Param(p) => self.params[*p].clone(),
            Kind::Name(name) => match scope.iter().rev().find(|(alias, ..)| alias == name) {
                Some(&(_, t, r)) => {
                    let table = &self.tables[t];
                    match table.id {
                        Some(id) => table.rows[r][id].clone(),
                        None => {
                            let message =
                                format!("set {} has no column id, so name a column", table.name);
                            return Err(Error::new(expr.at, message));
                        }
                    }
                }
                None => Value::number(self.constant(expr, scope)?),
            },
            Kind::Column(alias, column) => {
                let found = scope.iter().rev().find(|(a, ..)| a == alias);
                let Some(&(_, t, r)) = found else {
                    return Err(Error::new(expr.at, format!("{alias} is not in scope")));
                };
                let table = &self.tables[t];
                let Some(c) = table.columns.iter().position(|c| c == column) else {
                    let has = table.columns.join(", ");
                    let message = format!("set {} has no column {column}, only {has}", table.name);
                    return Err(Error::new(expr.at, message));
                };
                table.rows[r][c].clone()
            }
            _ => Value::number(self.constant(expr, scope)?),
        })
    }

    fn constant(&mut self, expr: &'a Expr, scope: &mut Scope<'a>) -> Result<f64, Error> {
        let value = self.linear(expr, scope)?.unwrap_or_default();
        if value.terms().next().is_some() {
            let message = "this must not depend on a variable";
            return Err(Error::new(expr.at, message));
        }
        Ok(value.constant)
    }

    /// `None` when it refers to a number that does not exist.
    fn linear(&mut self, expr: &'a Expr, scope: &mut Scope<'a>) -> Result<Option<LinExpr>, Error> {
        let at = expr.at;
        Ok(Some(match &expr.kind {
            Kind::Number(n) => LinExpr::constant(*n),
            Kind::Name(name) if !scope.iter().any(|(alias, ..)| alias == name) => {
                return self.variable(expr, scope)
            }
            Kind::Text(_) | Kind::Param(_) | Kind::Name(_) | Kind::Column(..) => {
                let value = self.value(expr, scope)?;
                let Some(n) = value.as_number() else {
                    return Err(Error::new(at, self.not_a_number(expr, &value, scope)));
                };
                LinExpr::constant(n)
            }
            Kind::Var(..) => return self.variable(expr, scope),
            Kind::Start(task) => return self.variable(task, scope),
            Kind::End(task) => match self.reference(task, scope)? {
                Found::Var(start) => {
                    let mut end = LinExpr::term(start, 1.0);
                    end.constant = self.takes(task, start) as f64;
                    end
                }
                _ => return Ok(None),
            },
            Kind::Sum(binds, body) => {
                let mut sum = LinExpr::default();
                self.for_rows(binds, scope, &mut |e, scope| {
                    if let Some(term) = e.linear(body, scope)? {
                        sum.add_scaled(&term, 1.0);
                    }
                    Ok(())
                })?;
                sum
            }
            Kind::Negate(inner) => match self.linear(inner, scope)? {
                Some(inner) => scaled(&inner, -1.0),
                None => return Ok(None),
            },
            Kind::Binary(op, left, right) => {
                let (left, right) = (self.linear(left, scope)?, self.linear(right, scope)?);
                let (Some(mut left), Some(right)) = (left, right) else {
                    return Ok(None);
                };
                let fixed = |e: &LinExpr| e.terms().next().is_none().then_some(e.constant);
                match op {
                    '+' => left.add_scaled(&right, 1.0),
                    '-' => left.add_scaled(&right, -1.0),
                    '*' => match (fixed(&left), fixed(&right)) {
                        (_, Some(n)) => left = scaled(&left, n),
                        (Some(n), _) => left = scaled(&right, n),
                        _ => {
                            let message = "two variables cannot be multiplied: goals and \
                                           constraints must be linear";
                            return Err(Error::new(at, message));
                        }
                    },
                    _ => match fixed(&right) {
                        Some(n) if n != 0.0 => left = scaled(&left, 1.0 / n),
                        Some(_) => return Err(Error::new(at, "division by zero")),
                        None => return Err(Error::new(at, "cannot divide by a variable")),
                    },
                }
                left
            }
        }))
    }

    fn variable(
        &mut self,
        expr: &'a Expr,
        scope: &mut Scope<'a>,
    ) -> Result<Option<LinExpr>, Error> {
        Ok(match self.reference(expr, scope)? {
            Found::Var(v) => Some(LinExpr::term(v, 1.0)),
            Found::Zero => Some(LinExpr::default()),
            Found::Nothing => None,
        })
    }

    fn not_a_number(&self, expr: &Expr, value: &Value, scope: &Scope) -> String {
        let what = match &expr.kind {
            Kind::Column(alias, column) => {
                let row = scope.iter().rev().find(|(a, ..)| a == alias);
                let of = row.map_or(String::new(), |&(_, t, r)| {
                    format!(" of {}", self.tables[t].label(&self.tables[t].rows[r]))
                });
                format!("{column}{of}")
            }
            Kind::Param(p) => format!("${}", self.program.params[*p].name),
            _ => "this".into(),
        };
        match value {
            Value::Null => format!("{what} is null, not a number"),
            other => format!("{what} is {other}, not a number"),
        }
    }
}

fn scaled(expr: &LinExpr, factor: f64) -> LinExpr {
    let mut out = LinExpr::default();
    out.add_scaled(expr, factor);
    out
}

impl Family {
    pub(super) fn new(
        name: String,
        columns: Vec<String>,
        keys: Vec<(Vec<Value>, VarId)>,
        shape: Shape,
    ) -> Self {
        Family {
            by_key: keys.iter().cloned().collect(),
            name,
            columns,
            keys,
            shape,
        }
    }

    /// How long the task that starts at `start` takes; 0 for other variables.
    /// The variables of a family are numbered one after another.
    pub(super) fn takes(&self, start: VarId) -> i64 {
        match (&self.shape, self.keys.first()) {
            (Shape::Interval(all), Some((_, first))) => {
                let n = start.index().checked_sub(first.index());
                n.and_then(|n| all.get(n)).copied().unwrap_or(0)
            }
            _ => 0,
        }
    }
}

impl Expanded {
    /// The plan as rows per variable. A yes/no variable lists the rows chosen,
    /// any other every row with its `value`, or `start` and `end`.
    pub fn plan(&self, values: &[f64]) -> Json {
        let mut plan = Map::new();
        for family in &self.vars {
            let mut rows = Vec::new();
            for (key, v) in &family.keys {
                let value = values[v.index()];
                let is_bool = matches!(family.shape, Shape::Bool);
                if is_bool && value < 0.5 {
                    continue;
                }
                let named = family.columns.iter().cloned();
                let mut row: Map<String, Json> =
                    named.zip(key.iter().map(Value::to_json)).collect();
                if let Shape::Interval(_) = family.shape {
                    let end = value as i64 + family.takes(*v);
                    row.insert("start".into(), (value as i64).into());
                    row.insert("end".into(), end.into());
                } else if !is_bool || key.is_empty() {
                    row.insert("value".into(), Value::number(value).to_json());
                }
                rows.push(Json::Object(row));
            }
            plan.insert(family.name.clone(), rows.into());
        }
        plan.into()
    }

    /// The same model without the constraints of some declarations.
    pub(super) fn without(&self, dropped: &[usize]) -> Model {
        let mut model = self.model.clone();
        model.retain_constraints(|i| !dropped.iter().any(|&f| self.families[f].1.contains(&i)));
        model.objective = None;
        model
    }
}
