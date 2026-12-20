//! A problem, independent of any solver.
//!
//! Every way of writing a problem builds a [`Model`], and every solver reads one
//! (see [`crate::solve`]), so a solver never needs its own problem format. Design:
//! `design/pg_ortools/model.md`.

use crate::error::OrtoolsCoreError;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};

/// A variable of one [`Model`], numbered in the order it was added.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct VarId(usize);

impl VarId {
    /// Position in [`Model::vars`] and in a solution's values.
    pub fn index(self) -> usize {
        self.0
    }
}

/// The values a variable may take, bounds included.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub enum Domain {
    Bool,
    Int { min: i64, max: i64 },
    Real { min: f64, max: f64 },
}

impl Domain {
    pub fn bounds(self) -> (f64, f64) {
        match self {
            Domain::Bool => (0.0, 1.0),
            Domain::Int { min, max } => (min as f64, max as f64),
            Domain::Real { min, max } => (min, max),
        }
    }

    pub fn is_integer(self) -> bool {
        !matches!(self, Domain::Real { .. })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Var {
    pub name: String,
    pub domain: Domain,
    /// The only value allowed, such as a pinned assignment.
    pub fixed: Option<f64>,
    /// Where to start looking, such as the current plan. Advice only: it may be
    /// partial or break rules, and never changes which plans are allowed.
    pub hint: Option<f64>,
}

impl Var {
    /// The values still allowed, bounds included.
    pub fn bounds(&self) -> (f64, f64) {
        self.fixed
            .map_or_else(|| self.domain.bounds(), |value| (value, value))
    }
}

/// `constant + Σ coefficient · variable`.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct LinExpr {
    terms: BTreeMap<VarId, f64>,
    pub constant: f64,
}

impl LinExpr {
    pub fn constant(constant: f64) -> Self {
        LinExpr {
            constant,
            ..Default::default()
        }
    }

    pub fn term(var: VarId, coefficient: f64) -> Self {
        LinExpr {
            terms: BTreeMap::from([(var, coefficient)]),
            constant: 0.0,
        }
    }

    /// Add `factor · other`; terms over the same variable merge.
    pub fn add_scaled(&mut self, other: &LinExpr, factor: f64) {
        for (&var, &c) in &other.terms {
            *self.terms.entry(var).or_insert(0.0) += factor * c;
        }
        self.constant += factor * other.constant;
    }

    pub fn terms(&self) -> impl Iterator<Item = (VarId, f64)> + '_ {
        self.terms.iter().map(|(&v, &c)| (v, c))
    }

    pub fn eval(&self, values: &[f64]) -> f64 {
        self.constant + self.terms().map(|(v, c)| c * values[v.0]).sum::<f64>()
    }

    fn is_finite(&self) -> bool {
        self.constant.is_finite() && self.terms.values().all(|c| c.is_finite())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Cmp {
    Le,
    Ge,
    Eq,
}

/// Something every solution must satisfy.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Rule {
    Linear {
        expr: LinExpr,
        cmp: Cmp,
        rhs: f64,
    },
    /// Exactly one of these booleans is 1. Kept apart from `Linear` because
    /// solvers can use the structure.
    ExactlyOne(Vec<VarId>),
    /// At most one of these booleans is 1.
    AtMostOne(Vec<VarId>),
    /// At no moment do the running tasks need more than `capacity` together.
    /// Solvers that schedule use the structure; as linear rows it would take one
    /// variable per task and minute.
    Cumulative {
        tasks: Vec<Task>,
        capacity: i64,
    },
}

/// Something that runs from `start` up to but not including `start + duration`,
/// and needs `demand` units of a shared capacity meanwhile.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Task {
    pub start: VarId,
    pub duration: i64,
    pub demand: i64,
}

/// A named rule; the name is what an error reports.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Constraint {
    pub name: String,
    pub rule: Rule,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Direction {
    Minimize,
    Maximize,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Objective {
    pub direction: Direction,
    pub expr: LinExpr,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(into = "Parts", try_from = "Parts")]
pub struct Model {
    vars: Vec<Var>,
    by_name: HashMap<String, VarId>,
    constraints: Vec<Constraint>,
    pub objective: Option<Objective>,
}

/// What a [`Model`] is written out as.
#[derive(Serialize, Deserialize)]
struct Parts {
    vars: Vec<Var>,
    constraints: Vec<Constraint>,
    objective: Option<Objective>,
}

impl From<Model> for Parts {
    fn from(m: Model) -> Self {
        Parts {
            vars: m.vars,
            constraints: m.constraints,
            objective: m.objective,
        }
    }
}

impl TryFrom<Parts> for Model {
    type Error = OrtoolsCoreError;

    fn try_from(parts: Parts) -> Result<Self, Self::Error> {
        let mut model = Model::new();
        for v in parts.vars {
            let id = model.add_var(v.name, v.domain)?;
            model.vars[id.0].fixed = v.fixed;
            model.vars[id.0].hint = v.hint;
        }
        model.constraints = parts.constraints;
        model.objective = parts.objective;
        Ok(model)
    }
}

/// How far a solver may be off an integer, as solvers themselves allow.
const INTEGRALITY: f64 = 1e-5;
/// Slack on a row, relative to the size of its numbers.
const FEASIBILITY: f64 = 1e-6;

impl Model {
    pub fn new() -> Self {
        Self::default()
    }

    /// Add a variable. Names are unique: results are reported by name.
    pub fn add_var(
        &mut self,
        name: impl Into<String>,
        domain: Domain,
    ) -> Result<VarId, OrtoolsCoreError> {
        let name = name.into();
        let id = VarId(self.vars.len());
        if self.by_name.insert(name.clone(), id).is_some() {
            return Err(OrtoolsCoreError::InvalidParameter(format!(
                "variable {name} is defined twice"
            )));
        }
        self.vars.push(Var {
            name,
            domain,
            fixed: None,
            hint: None,
        });
        Ok(id)
    }

    /// Allow only `value` for `var`. `why` names the reason: when the variable
    /// cannot take the value, or is already fixed to another, that becomes a
    /// broken rule with this name rather than one of the two winning.
    pub fn fix(&mut self, var: VarId, value: f64, why: impl Into<String>) {
        let v = &mut self.vars[var.0];
        let (min, max) = v.bounds();
        if value >= min && value <= max {
            v.fixed = Some(value);
        } else {
            let rule = Rule::Linear {
                expr: LinExpr::term(var, 1.0),
                cmp: Cmp::Eq,
                rhs: value,
            };
            self.add_constraint(why, rule);
        }
    }

    pub fn hint(&mut self, var: VarId, value: f64) {
        self.vars[var.0].hint = Some(value);
    }

    pub fn add_constraint(&mut self, name: impl Into<String>, rule: Rule) {
        self.constraints.push(Constraint {
            name: name.into(),
            rule,
        });
    }

    pub fn var(&self, name: &str) -> Option<VarId> {
        self.by_name.get(name).copied()
    }

    /// Whether `var` is a variable of this model.
    pub(crate) fn has(&self, var: VarId) -> bool {
        var.0 < self.vars.len()
    }

    /// Whether every variable in it is its own. Only one read from outside can
    /// have others.
    pub(crate) fn is_consistent(&self) -> bool {
        let known = |e: &LinExpr| e.terms.keys().all(|&v| self.has(v));
        let rules = self.constraints.iter().all(|c| match &c.rule {
            Rule::Linear { expr, .. } => known(expr),
            Rule::ExactlyOne(of) | Rule::AtMostOne(of) => of.iter().all(|&v| self.has(v)),
            Rule::Cumulative { tasks, .. } => tasks.iter().all(|t| self.has(t.start)),
        });
        rules && self.objective.as_ref().is_none_or(|o| known(&o.expr))
    }

    /// Every variable, in the order of [`Self::vars`].
    pub fn ids(&self) -> impl Iterator<Item = VarId> {
        (0..self.vars.len()).map(VarId)
    }

    /// Keep the constraints `keep` says, by position.
    pub fn retain_constraints(&mut self, mut keep: impl FnMut(usize) -> bool) {
        let mut at = 0..;
        self.constraints
            .retain(|_| at.next().is_some_and(&mut keep));
    }

    pub fn vars(&self) -> &[Var] {
        &self.vars
    }

    pub fn constraints(&self) -> &[Constraint] {
        &self.constraints
    }

    /// Refuse numbers no solver can work with.
    pub fn validate(&self) -> Result<(), OrtoolsCoreError> {
        for v in &self.vars {
            let (min, max) = v.domain.bounds();
            if !(min.is_finite() && max.is_finite()) {
                return Err(OrtoolsCoreError::InvalidParameter(format!(
                    "variable {} needs finite bounds",
                    v.name
                )));
            }
        }
        for c in &self.constraints {
            if let Rule::Cumulative { tasks, .. } = &c.rule {
                if tasks.iter().any(|t| t.duration < 0 || t.demand < 0) {
                    return Err(OrtoolsCoreError::InvalidConstraint(format!(
                        "{}: a duration or demand is negative",
                        c.name
                    )));
                }
            }
            if let Rule::Linear { expr, rhs, .. } = &c.rule {
                if !(expr.is_finite() && rhs.is_finite()) {
                    return Err(OrtoolsCoreError::InvalidConstraint(format!(
                        "{}: coefficients must be finite",
                        c.name
                    )));
                }
            }
        }
        if self.objective.as_ref().is_some_and(|o| !o.expr.is_finite()) {
            return Err(OrtoolsCoreError::InvalidExpression(
                "objective: coefficients must be finite".to_string(),
            ));
        }
        Ok(())
    }

    /// A rule or variable that cannot be satisfied whatever the rest does, by
    /// name. Finds the obvious cases only, such as a shift nobody is able to
    /// work; `None` does not mean a plan exists.
    pub fn contradiction(&self) -> Option<&str> {
        let empty = self.vars.iter().find(|v| {
            let (min, max) = v.bounds();
            min > max
        });
        if let Some(v) = empty {
            return Some(&v.name);
        }
        self.constraints
            .iter()
            .find(|c| !self.possible(&c.rule))
            .map(|c| c.name.as_str())
    }

    fn possible(&self, rule: &Rule) -> bool {
        let at = |v: &VarId| self.vars[v.0].bounds();
        let forced = |of: &[VarId]| of.iter().filter(|v| at(v).0 > 0.5).count();
        match rule {
            Rule::AtMostOne(of) => forced(of) <= 1,
            Rule::ExactlyOne(of) => forced(of) <= 1 && of.iter().any(|v| at(v).1 > 0.5),
            Rule::Cumulative { tasks, capacity } => {
                let busy = tasks.iter().filter(|t| t.duration > 0);
                *capacity >= 0 && busy.map(|t| t.demand).max().is_none_or(|d| d <= *capacity)
            }
            Rule::Linear { expr, cmp, rhs } => {
                let (mut low, mut high, mut size) = (expr.constant, expr.constant, 0.0);
                for (v, c) in expr.terms() {
                    let (a, b) = (c * at(&v).0, c * at(&v).1);
                    low += a.min(b);
                    high += a.max(b);
                    size += a.abs().max(b.abs());
                }
                let slack = FEASIBILITY * (1.0 + rhs.abs() + size);
                (*cmp == Cmp::Ge || low <= rhs + slack) && (*cmp == Cmp::Le || high >= rhs - slack)
            }
        }
    }

    /// For a solver that has no notion of time: `Err` names the first rule that
    /// shares a capacity over time.
    pub(crate) fn without_stations(&self) -> Result<(), String> {
        let station = |c: &&Constraint| matches!(c.rule, Rule::Cumulative { .. });
        match self.constraints.iter().find(station) {
            Some(c) => Err(format!("constraint {} is about tasks in time", c.name)),
            None => Ok(()),
        }
    }

    /// Round the integer variables of a solver's answer (0.9999999 is 1), then
    /// check it against every domain and rule. The error names the first one
    /// broken.
    pub fn accept(&self, mut values: Vec<f64>) -> Result<Vec<f64>, String> {
        if values.len() != self.vars.len() {
            return Err(format!(
                "{} values for {} variables",
                values.len(),
                self.vars.len()
            ));
        }
        let mut moved = vec![0.0; values.len()];
        for ((var, value), moved) in self.vars.iter().zip(&mut values).zip(&mut moved) {
            if var.domain.is_integer() {
                let whole = value.round();
                if (*value - whole).abs() > INTEGRALITY {
                    return Err(format!("{} = {value} is not a whole number", var.name));
                }
                *moved = (*value - whole).abs();
                *value = whole;
            }
            let (min, max) = var.bounds();
            let slack = FEASIBILITY * (1.0 + value.abs());
            // Written so that NaN fails.
            if !(*value >= min - slack && *value <= max + slack) {
                return Err(format!("{} = {value} is outside {min}..{max}", var.name));
            }
        }
        match self
            .constraints
            .iter()
            .find(|c| !holds(&c.rule, &values, &moved))
        {
            Some(broken) => Err(format!("constraint {} does not hold", broken.name)),
            None => Ok(values),
        }
    }
}

/// Whether `rule` holds. `moved[i]` is how far rounding moved `values[i]`: a row
/// may be off by that much times its coefficient, plus numerical noise.
fn holds(rule: &Rule, values: &[f64], moved: &[f64]) -> bool {
    let chosen = |vars: &[VarId]| vars.iter().filter(|v| values[v.0] > 0.5).count();
    match rule {
        Rule::ExactlyOne(vars) => chosen(vars) == 1,
        Rule::AtMostOne(vars) => chosen(vars) <= 1,
        Rule::Cumulative { tasks, capacity } => {
            // The need only rises when a task starts.
            let running = |now: f64| -> i64 {
                let at = |t: &&Task| {
                    let start = values[t.start.0];
                    start <= now && now < start + t.duration as f64
                };
                tasks.iter().filter(at).map(|t| t.demand).sum()
            };
            let starts = tasks.iter().filter(|t| t.duration > 0);
            starts
                .map(|t| running(values[t.start.0]))
                .max()
                .unwrap_or(0)
                <= *capacity
        }
        Rule::Linear { expr, cmp, rhs } => {
            let size: f64 = expr.terms().map(|(v, c)| (c * values[v.0]).abs()).sum();
            let rounding: f64 = expr.terms().map(|(v, c)| c.abs() * moved[v.0]).sum();
            let slack = FEASIBILITY * (1.0 + rhs.abs() + size) + rounding;
            let gap = expr.eval(values) - rhs;
            match cmp {
                Cmp::Le => gap <= slack,
                Cmp::Ge => gap >= -slack,
                Cmp::Eq => gap.abs() <= slack,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const INT: Domain = Domain::Int { min: 0, max: 10 };

    fn linear(terms: &[(VarId, f64)], cmp: Cmp, rhs: f64) -> Rule {
        let mut expr = LinExpr::default();
        for &(v, c) in terms {
            expr.add_scaled(&LinExpr::term(v, c), 1.0);
        }
        Rule::Linear { expr, cmp, rhs }
    }

    #[test]
    fn a_name_is_used_once() {
        let mut m = Model::new();
        m.add_var("x", INT).unwrap();
        let e = m.add_var("x", Domain::Bool).unwrap_err().to_string();
        assert!(e.contains("x is defined twice"), "{e}");
    }

    #[test]
    fn terms_over_one_variable_merge() {
        let mut m = Model::new();
        let x = m.add_var("x", INT).unwrap();
        let mut e = LinExpr::term(x, 2.0);
        e.add_scaled(&LinExpr::term(x, 3.0), -1.0);
        e.add_scaled(&LinExpr::constant(4.0), 2.0);
        assert_eq!(e.terms().collect::<Vec<_>>(), [(x, -1.0)]);
        assert_eq!(e.eval(&[5.0]), 3.0);
    }

    #[test]
    fn solver_noise_is_rounded_away() {
        let mut m = Model::new();
        let x = m.add_var("x", INT).unwrap();
        m.add_constraint("cap", linear(&[(x, 1.0)], Cmp::Eq, 3.0));
        assert_eq!(m.accept(vec![2.9999999]).unwrap(), [3.0]);
    }

    /// The tolerance must not grow with the number of terms: one unit over is
    /// over, however many variables share the row.
    #[test]
    fn a_long_row_is_checked_as_strictly_as_a_short_one() {
        let mut m = Model::new();
        let vars: Vec<VarId> = (0..10_000)
            .map(|i| m.add_var(format!("x{i}"), Domain::Bool).unwrap())
            .collect();
        let terms: Vec<(VarId, f64)> = vars.iter().map(|&v| (v, 1000.0)).collect();
        m.add_constraint("cap", linear(&terms, Cmp::Le, 1999.0));
        let mut values = vec![0.0; 10_000];
        values[0] = 1.0;
        assert!(m.accept(values.clone()).is_ok());
        values[1] = 1.0;
        assert!(m.accept(values).unwrap_err().contains("cap"));
    }

    /// `y <= 100000 * open`: with `open` at 0.000001 a solver may allow y = 0.1.
    /// That is its own tolerance, not a broken plan.
    #[test]
    fn rounding_a_value_loosens_only_the_rows_it_moves() {
        let mut m = Model::new();
        let open = m.add_var("open", Domain::Bool).unwrap();
        let y = m.add_var("y", Domain::Real { min: 0.0, max: 9.0 }).unwrap();
        m.add_constraint("setup", linear(&[(y, 1.0), (open, -1e5)], Cmp::Le, 0.0));
        assert!(m.accept(vec![1e-6, 0.1]).is_ok());
        assert!(m.accept(vec![0.0, 0.1]).unwrap_err().contains("setup"));
    }

    #[test]
    fn a_fixed_variable_takes_one_value_and_a_second_one_is_a_broken_rule() {
        let mut m = Model::new();
        let x = m.add_var("x", INT).unwrap();
        m.fix(x, 3.0, "pin");
        assert!(m.accept(vec![3.0]).is_ok());
        assert!(m.accept(vec![4.0]).unwrap_err().contains("x = 4"));
        assert_eq!(m.contradiction(), None);
        m.fix(x, 4.0, "skill");
        assert_eq!(m.contradiction(), Some("skill"));
    }

    #[test]
    fn names_a_rule_that_cannot_hold() {
        let mut m = Model::new();
        let a = m.add_var("a", Domain::Bool).unwrap();
        let b = m.add_var("b", Domain::Bool).unwrap();
        let n = m.add_var("n", INT).unwrap();
        m.add_constraint("fine", Rule::ExactlyOne(vec![a, b]));
        m.add_constraint("sum", linear(&[(n, -1.0), (a, 1.0)], Cmp::Ge, 1.0));
        assert_eq!(m.contradiction(), None);
        let with = |rule: Rule| {
            let mut m = m.clone();
            m.add_constraint("bad", rule);
            m.contradiction().map(str::to_string)
        };
        assert_eq!(with(Rule::ExactlyOne(vec![])), Some("bad".into()));
        assert_eq!(with(linear(&[(n, 1.0)], Cmp::Ge, 11.0)), Some("bad".into()));
        assert_eq!(with(linear(&[(n, 1.0)], Cmp::Eq, -1.0)), Some("bad".into()));
        assert_eq!(
            with(linear(&[(n, -1.0)], Cmp::Le, -11.0)),
            Some("bad".into())
        );
        m.fix(a, 1.0, "pin");
        m.fix(b, 1.0, "pin");
        assert_eq!(m.contradiction(), Some("fine"));
    }

    #[test]
    fn every_kind_of_rule_is_checked_and_named() {
        let mut m = Model::new();
        let a = m.add_var("a", Domain::Bool).unwrap();
        let b = m.add_var("b", Domain::Bool).unwrap();
        let x = m.add_var("x", INT).unwrap();
        m.add_constraint("staffed", Rule::ExactlyOne(vec![a, b]));
        m.add_constraint("cap", linear(&[(x, 2.0), (a, 1.0)], Cmp::Le, 7.0));
        m.add_constraint("floor", linear(&[(x, 1.0)], Cmp::Ge, 1.0));
        assert!(m.accept(vec![1.0, 0.0, 3.0]).is_ok());
        for (values, broken) in [
            (vec![0.0, 0.0, 3.0], "staffed"),
            (vec![1.0, 1.0, 3.0], "staffed"),
            (vec![1.0, 0.0, 4.0], "cap"),
            (vec![1.0, 0.0, 0.0], "floor"),
            (vec![1.0, 0.0, 11.0], "x = 11"),
            (vec![1.0, 0.0, 2.5], "x = 2.5"),
            (vec![1.0, 0.0, f64::NAN], "x = NaN"),
            (vec![1.0, 0.0], "2 values"),
        ] {
            let e = m.accept(values).unwrap_err();
            assert!(e.contains(broken), "{e}");
        }
        let mut m = Model::new();
        let a = m.add_var("a", Domain::Bool).unwrap();
        let b = m.add_var("b", Domain::Bool).unwrap();
        m.add_constraint("clash", Rule::AtMostOne(vec![a, b]));
        assert!(m.accept(vec![0.0, 0.0]).is_ok());
        assert!(m.accept(vec![1.0, 1.0]).unwrap_err().contains("clash"));
    }

    #[test]
    fn numbers_no_solver_can_use_are_refused() {
        let real = |max| Domain::Real { min: 0.0, max };
        let mut m = Model::new();
        m.add_var("x", real(f64::INFINITY)).unwrap();
        assert!(m
            .validate()
            .unwrap_err()
            .to_string()
            .contains("x needs finite"));

        let mut m = Model::new();
        let x = m.add_var("x", real(1.0)).unwrap();
        m.add_constraint("bad", linear(&[(x, f64::NAN)], Cmp::Le, 1.0));
        assert!(m.validate().unwrap_err().to_string().contains("bad"));
    }
}
