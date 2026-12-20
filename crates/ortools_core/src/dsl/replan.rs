//! Changing a plan that is already in use: what it is now, what may no longer
//! move, and what changing the rest costs.
//!
//! All of it becomes ordinary parts of the [`Model`](crate::model::Model): hints,
//! fixed values, a goal and a constraint. No solver knows about replanning.

use super::ast::{At, DomainDecl, Program, Sql};
use super::expand::{add_goal, bind, read_params, Expanded, Family, NamedGoal, Shape, Value};
use super::parser::Parser;
use super::{Error, Rows};
use crate::model::{Cmp, Direction, Domain, LinExpr, Rule, VarId};
use serde_json::{Map, Value as Json};
use std::collections::{BTreeMap, HashMap};

/// A `replan` block as written.
#[derive(Debug, Clone, PartialEq)]
pub struct Replan {
    pub name: String,
    pub model: String,
    current: Vec<(String, Sql, At)>,
    freeze: Vec<(String, Sql, At)>,
    costs: Vec<Cost>,
    limit: Option<f64>,
}

#[derive(Debug, Clone, PartialEq)]
struct Cost {
    var: String,
    cost: f64,
    priority: i64,
}

/// The name of a `replan` block and of the model it is for, which the rest of
/// the text needs to be checked against.
pub(super) fn header(source: &str) -> Result<(String, String), Error> {
    let mut p = Parser::new(source)?;
    p.expect_word("replan")?;
    let name = p.name("a name for the replan")?;
    p.expect_word("for")?;
    Ok((name, p.name("the name of a model")?))
}

pub(super) fn parse(source: &str, program: &Program) -> Result<Replan, Error> {
    let (name, model) = header(source)?;
    let mut p = Parser::new(source)?;
    p.use_names_of(program);
    for _ in 0..3 {
        p.name("a name")?;
    }
    let at = p.at();
    p.name("the name of a model")?;
    if model != program.name {
        let message = format!("this replans {model}, not {}", program.name);
        return Err(Error::new(at, message));
    }
    let mut r = Replan {
        name,
        model,
        current: Vec::new(),
        freeze: Vec::new(),
        costs: Vec::new(),
        limit: None,
    };
    let known = |r: &Replan, var: &str, at: At| {
        if r.current.iter().any(|(v, ..)| v == var) {
            return Ok(());
        }
        let message = format!("what {var} is now has to be said first, with current {var} = sql");
        Err(Error::new(at, message))
    };
    p.expect("{")?;
    while !p.accept("}") {
        let at = p.at();
        if p.accept_word("current") {
            let var = variable(&mut p, program)?;
            p.expect("=")?;
            if r.current.iter().any(|(v, ..)| *v == var) {
                return Err(Error::new(at, format!("current {var} is given twice")));
            }
            r.current.push((var, p.sql()?, at));
        } else if p.accept_word("freeze") {
            let var = variable(&mut p, program)?;
            known(&r, &var, at)?;
            p.expect_word("in")?;
            r.freeze.push((var, p.sql()?, at));
        } else if p.accept_word("change") {
            p.expect_word("cost")?;
            let cost = p.number("what a change costs")?;
            p.expect_word("per")?;
            let timed = p.accept_of()?;
            let var = variable(&mut p, program)?;
            known(&r, &var, at)?;
            if timed != is_interval(program, &var) {
                let how = if timed { "per" } else { "per minute of" };
                return Err(Error::new(
                    at,
                    format!("a change of {var} costs {how} {var}"),
                ));
            }
            let priority = if p.accept_word("priority") {
                p.priority()?
            } else {
                1
            };
            r.costs.push(Cost {
                var,
                cost,
                priority,
            });
        } else if p.accept_word("limit") {
            p.expect_word("changes")?;
            p.expect("<=")?;
            if r.limit.replace(p.number("a number of changes")?).is_some() {
                return Err(Error::new(at, "limit changes is given twice"));
            }
        } else {
            return p.expected("current, freeze, change cost or limit changes");
        }
    }
    p.end()?;
    if r.current.is_empty() {
        return Err(Error::new(at, "a replan needs at least one current"));
    }
    if r.limit.is_some() && r.current.iter().all(|(v, ..)| is_interval(program, v)) {
        let message = "limit changes counts bool variables, and there is no current for one";
        return Err(Error::new(at, message));
    }
    Ok(r)
}

fn variable(p: &mut Parser, program: &Program) -> Result<String, Error> {
    let at = p.at();
    let name = p.name("a variable of the model")?;
    match program.vars.iter().find(|v| v.name == name) {
        Some(v) => match v.domain {
            DomainDecl::Bool | DomainDecl::Interval { .. } => Ok(name),
            _ => Err(Error::new(
                at,
                format!("{name} is not a bool or an interval"),
            )),
        },
        None => {
            let message = format!("model {} has no variable {name}", program.name);
            Err(Error::new(at, message))
        }
    }
}

fn is_interval(program: &Program, var: &str) -> bool {
    let decl = program.vars.iter().find(|v| v.name == var);
    decl.is_some_and(|v| matches!(v.domain, DomainDecl::Interval { .. }))
}

type Key = Vec<Value>;
type KeyedRow = (Key, Map<String, Json>);
/// What a variable is now: 1 for a chosen row, or the start of a task.
type Held = HashMap<Key, i64>;

/// The plan in use when a replan started.
pub struct Current {
    /// Per variable, the rows that are in the plan.
    held: BTreeMap<String, Held>,
    /// Per variable, the sets that say which rows exist.
    sets: BTreeMap<String, String>,
}

impl Current {
    /// The same plan gives the same value, whatever order the rows came in.
    pub fn to_json(&self) -> Json {
        let held = self.held.iter().map(|(var, keys)| {
            let row = |(k, now): (&Key, &i64)| -> Json {
                let key = k.iter().map(Value::to_json);
                key.chain([(*now).into()]).collect()
            };
            let mut keys: Vec<Json> = keys.iter().map(row).collect();
            keys.sort_by_cached_key(Json::to_string);
            (var.clone(), keys.into())
        });
        held.collect::<Map<_, _>>().into()
    }
}

/// Read the plan in use.
pub(super) fn current(
    replan: &Replan,
    program: &Program,
    params: &Json,
    rows: &mut dyn Rows,
) -> Result<Current, Error> {
    let params = read_params(program, params)?;
    let mut held = BTreeMap::new();
    for (var, sql, at) in &replan.current {
        let timed = is_interval(program, var);
        let now = |row: &Map<String, Json>| match row.get("start").map(Value::read) {
            _ if !timed => Ok(1),
            Some(Value::Int(start)) => Ok(start),
            _ => {
                let message = format!("the rows for {var} need a whole number in column start");
                Err(Error::new(*at, message))
            }
        };
        let mut now_held = Held::new();
        for (key, row) in read_keys(program, var, sql, *at, &params, rows)? {
            now_held.insert(key, now(&row)?);
        }
        held.insert(var.clone(), now_held);
    }
    let sets = program.vars.iter().map(|v| {
        let index = v.index.iter().map(|b| b.set.as_str());
        let sets = match &v.within {
            Some(within) => within.clone(),
            None => index.collect::<Vec<_>>().join(" or "),
        };
        (v.name.clone(), sets)
    });
    Ok(Current {
        held,
        sets: sets.collect(),
    })
}

/// The index values a query lists for a variable, in columns named after the
/// index or its set, each with its row.
fn read_keys(
    program: &Program,
    var: &str,
    sql: &Sql,
    at: At,
    params: &[Option<Json>],
    rows: &mut dyn Rows,
) -> Result<Vec<KeyedRow>, Error> {
    let query = bind(sql, &program.params, params, rows);
    let found = rows
        .rows(&query)
        .map_err(|e| Error::new(at, format!("{var}: {e}")))?;
    let decl = program.vars.iter().find(|v| v.name == var);
    let index = decl.map_or(&[][..], |v| &v.index);
    let key = |row: &Map<String, Json>| {
        let cell = |b: &super::ast::Bind| {
            let cell = row.get(&b.alias).or_else(|| row.get(&b.set));
            cell.map(Value::read).ok_or_else(|| {
                let message = format!("the rows for {var} have no column {}", b.alias);
                Error::new(at, message)
            })
        };
        index.iter().map(cell).collect::<Result<Key, Error>>()
    };
    let with_key = |row: Map<String, Json>| Ok((key(&row)?, row));
    found.into_iter().map(with_key).collect()
}

/// Make `e` start from the current plan, and say what changing it costs.
pub(super) fn apply(
    e: &mut Expanded,
    replan: &Replan,
    program: &Program,
    current: &Current,
    params: &Json,
    rows: &mut dyn Rows,
) -> Result<(), Error> {
    let params = read_params(program, params)?;
    let none = Held::new();
    let held = |var: &str| current.held.get(var).unwrap_or(&none);

    for family in &e.vars {
        let Some(held) = current.held.get(&family.name) else {
            continue;
        };
        for (key, v) in &family.keys {
            match held.get(key) {
                Some(&now) => e.model.hint(*v, now as f64),
                None if matches!(family.shape, Shape::Bool) => e.model.hint(*v, 0.0),
                None => {}
            }
        }
    }
    for (var, sql, at) in &replan.freeze {
        for (key, _) in read_keys(program, var, sql, *at, &params, rows)? {
            // A row that is no longer possible is released, and reported.
            let Some(family) = family(e, var) else {
                continue;
            };
            let Some(&v) = family.by_key.get(&key) else {
                continue;
            };
            let now = match (held(var).get(&key), &family.shape) {
                (Some(&now), _) => now,
                (None, Shape::Bool) => 0,
                // Not planned yet, so there is nothing to keep.
                (None, _) => continue,
            };
            let labels: Vec<String> = key.iter().map(Value::to_string).collect();
            let why = format!("freeze {var}[{}]", labels.join(", "));
            e.model.fix(v, now as f64, why);
        }
    }
    for c in &replan.costs {
        let changes = if is_interval(program, &c.var) {
            distances(e, &c.var, held(&c.var))?
        } else {
            changes(family(e, &c.var), held(&c.var))
        };
        add_goal(&mut e.goals, c.priority, &changes, c.cost);
        let mut expr = LinExpr::default();
        expr.add_scaled(&changes, c.cost);
        e.named_goals.push(NamedGoal {
            name: format!("changes to {}", c.var),
            priority: c.priority,
            direction: Direction::Minimize,
            expr,
        });
    }
    if let Some(limit) = replan.limit {
        let mut all = LinExpr::default();
        for var in current.held.keys().filter(|v| !is_interval(program, v)) {
            all.add_scaled(&changes(family(e, var), held(var)), 1.0);
        }
        let rhs = limit - std::mem::take(&mut all.constant);
        let at = e.model.constraints().len();
        let rule = Rule::Linear {
            expr: all,
            cmp: Cmp::Le,
            rhs,
        };
        e.model.add_constraint("limit changes", rule);
        e.families.push(("limit changes".into(), at..at + 1));
    }
    Ok(())
}

/// How far each task moves from where it starts now, added up. A task that is not
/// in the current plan has not moved.
fn distances(e: &mut Expanded, var: &str, held: &Held) -> Result<LinExpr, Error> {
    let mut total = LinExpr::default();
    let moves: Vec<(String, VarId, i64)> = family(e, var).map_or(Vec::new(), |f| {
        let now = |(key, v): &(Key, VarId)| {
            let name = e.model.vars()[v.index()].name.clone();
            Some((name, *v, *held.get(key)?))
        };
        f.keys.iter().filter_map(now).collect()
    });
    for (name, start, now) in moves {
        let (min, max) = e.model.vars()[start.index()].bounds();
        let far = (now as f64 - min).abs().max((max - now as f64).abs());
        let domain = Domain::Int {
            min: 0,
            max: far as i64,
        };
        let name = format!("move of {name}");
        let distance = e.model.add_var(name.as_str(), domain);
        let distance = distance.map_err(|e| Error::plain(e.to_string()))?;
        for sign in [1.0, -1.0] {
            // distance >= ±(start - now)
            let mut expr = LinExpr::term(distance, 1.0);
            expr.add_scaled(&LinExpr::term(start, 1.0), -sign);
            let rule = Rule::Linear {
                expr,
                cmp: Cmp::Ge,
                rhs: -sign * now as f64,
            };
            e.model.add_constraint(name.as_str(), rule);
        }
        total.add_scaled(&LinExpr::term(distance, 1.0), 1.0);
    }
    Ok(total)
}

fn family<'a>(e: &'a Expanded, var: &str) -> Option<&'a Family> {
    e.vars.iter().find(|f| f.name == var)
}

/// How many variables differ from the current plan. One that no longer exists
/// is not counted: it was not the solver's choice.
fn changes(family: Option<&Family>, held: &Held) -> LinExpr {
    let mut sum = LinExpr::default();
    for (key, v) in family.map_or(&[][..], |f| &f.keys) {
        if held.contains_key(key) {
            sum.constant += 1.0;
            sum.add_scaled(&LinExpr::term(*v, 1.0), -1.0);
        } else {
            sum.add_scaled(&LinExpr::term(*v, 1.0), 1.0);
        }
    }
    sum
}

/// What to do to get from the current plan to `values`, as rows.
pub(super) fn differences(e: &Expanded, current: &Current, values: &[f64]) -> Json {
    let mut out = Vec::new();
    for (var, held) in &current.held {
        let Some(family) = family(e, var) else {
            continue;
        };
        let timed = matches!(family.shape, Shape::Interval(_));
        let mut push = |action: &str, key: &Key, more: &[(&str, Json)]| {
            let mut row = Map::new();
            row.insert("action".into(), action.into());
            row.insert("var".into(), var.as_str().into());
            for (column, value) in family.columns.iter().zip(key) {
                row.insert(column.clone(), value.to_json());
            }
            row.insert("reason".into(), Json::Null);
            row.extend(more.iter().map(|(k, v)| (k.to_string(), v.clone())));
            out.push(Json::Object(row));
        };
        let sets = current.sets.get(var).map_or("", |s| s);
        let mut gone: Vec<&Key> = held
            .keys()
            .filter(|k| !family.by_key.contains_key(*k))
            .collect();
        gone.sort_by_cached_key(|k| k.iter().map(Value::to_string).collect::<Vec<_>>());
        for key in gone {
            let reason = format!("no longer in {sets}");
            push("remove", key, &[("reason", reason.into())]);
        }
        if timed {
            for (key, v) in &family.keys {
                let to = values[v.index()] as i64;
                match held.get(key) {
                    Some(&from) if from == to => {}
                    Some(&from) => push("move", key, &[("from", from.into()), ("to", to.into())]),
                    None => push("add", key, &[("to", to.into())]),
                }
            }
            continue;
        }
        let moved = |chosen: bool| {
            family.keys.iter().filter_map(move |(key, v)| {
                let now = values[v.index()] > 0.5;
                (now == chosen && held.contains_key(key) != chosen).then_some(key)
            })
        };
        for key in moved(false) {
            push("remove", key, &[]);
        }
        for key in moved(true) {
            push("add", key, &[]);
        }
    }
    out.into()
}
