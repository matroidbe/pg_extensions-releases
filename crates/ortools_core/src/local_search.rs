//! Local search: start from a plan, keep changing one or two decisions, and
//! remember the best plan seen.
//!
//! It works on yes/no variables. The search reads its decisions from the model:
//! each `ExactlyOne` is one decision with its variables as options, each
//! `AtMostOne` one that may also choose none, and any other variable is a
//! decision of its own. Rules that are not a decision are scored: breaking one
//! costs more than any goal, so the search can pass through a broken plan but
//! never prefers it. It proves nothing, so its plans are never `OPTIMAL`.

use crate::error::OrtoolsCoreError;
use crate::model::{Cmp, Direction, LinExpr, Model, Rule, VarId};
use crate::solve::{Limits, Outcome, Solver};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::cmp::Ordering;
use std::collections::VecDeque;
use std::time::{Duration, Instant};

/// When to accept a change that does not improve the plan.
#[derive(Debug, Clone, PartialEq)]
pub enum Algorithm {
    /// Never, except to get unstuck.
    HillClimbing,
    /// Take the best of a few changes, never going straight back.
    TabuSearch { tabu_tenure: usize },
    /// With a probability that falls over time.
    SimulatedAnnealing {
        initial_temp: f64,
        cooling_rate: f64,
    },
    /// When it is no worse than the plan `late_size` steps ago.
    LateAcceptance { late_size: usize },
}

impl Default for Algorithm {
    fn default() -> Self {
        Algorithm::LateAcceptance { late_size: 400 }
    }
}

impl Algorithm {
    pub fn parse(name: &str) -> Result<Self, OrtoolsCoreError> {
        Ok(match name {
            "hill_climbing" => Algorithm::HillClimbing,
            "tabu_search" => Algorithm::TabuSearch { tabu_tenure: 7 },
            "simulated_annealing" => Algorithm::SimulatedAnnealing {
                initial_temp: 1000.0,
                cooling_rate: 0.9999,
            },
            "late_acceptance" => Algorithm::default(),
            other => {
                return Err(OrtoolsCoreError::InvalidParameter(format!(
                    "Unknown algorithm: '{other}'. Valid: hill_climbing, tabu_search, \
                     simulated_annealing, late_acceptance"
                )))
            }
        })
    }

    pub fn name(&self) -> &'static str {
        match self {
            Algorithm::HillClimbing => "hill_climbing",
            Algorithm::TabuSearch { .. } => "tabu_search",
            Algorithm::SimulatedAnnealing { .. } => "simulated_annealing",
            Algorithm::LateAcceptance { .. } => "late_acceptance",
        }
    }
}

/// Without a time limit it would search for ever.
const DEFAULT_TIME: Duration = Duration::from_secs(30);
/// After this many steps at the same score, and at least ten per decision, the
/// search is taken to be stuck.
const STUCK: u64 = 10_000;
/// How many candidates tabu search compares per step.
const TABU_SAMPLE: usize = 8;

#[derive(Debug, Clone, Default)]
pub struct LocalSearch {
    pub algorithm: Algorithm,
    pub seed: u64,
}

impl Solver for LocalSearch {
    fn name(&self) -> &'static str {
        self.algorithm.name()
    }

    fn supports(&self, model: &Model) -> Result<(), String> {
        let other = model
            .vars()
            .iter()
            .find(|v| v.fixed.is_none() && !(v.domain.is_integer() && v.bounds() == (0.0, 1.0)));
        match other {
            Some(v) => Err(format!("variable {} is not a yes/no variable", v.name)),
            None => model.without_stations(),
        }
    }

    fn solve(
        &self,
        model: &Model,
        limits: &Limits,
        cancelled: &mut dyn FnMut() -> bool,
    ) -> Result<Outcome, OrtoolsCoreError> {
        let deadline = Instant::now() + limits.time.unwrap_or(DEFAULT_TIME);
        let mut search = Search::new(model, StdRng::seed_from_u64(self.seed));
        search.construct(model);
        let best = search.run(&self.algorithm, limits.first_feasible, &mut || {
            Instant::now() >= deadline || cancelled()
        });
        Ok(match best {
            Some(choice) => Outcome::Solved {
                values: search.values(model, &choice),
                proven: false,
            },
            None => Outcome::Unknown,
        })
    }
}

/// "None of them", as an option of a decision.
const NONE: u32 = u32::MAX;

/// One decision: which of its variables is 1.
struct Decision {
    options: Vec<u32>,
}

/// A scored rule: `low <= Σ c·x <= high`.
struct Row {
    terms: Vec<(u32, f64)>,
    low: f64,
    high: f64,
    /// Puts rows of different units on one scale.
    scale: f64,
}

impl Row {
    fn excess(&self, sum: f64) -> f64 {
        (self.low - sum).max(sum - self.high).max(0.0) / self.scale
    }
}

#[derive(Debug, Clone, Copy)]
struct Score {
    /// How far the plan is from satisfying every rule; 0 when it does.
    broken: f64,
    cost: f64,
}

struct Search {
    rng: StdRng,
    decisions: Vec<Decision>,
    /// The decisions with more than one option.
    free: Vec<u32>,
    /// The decision each variable belongs to; `NONE` when it is fixed.
    decision_of: Vec<u32>,
    rows: Vec<Row>,
    /// Per variable, the rows it is in and its coefficient, by row.
    columns: Vec<Vec<(u32, f64)>>,
    costs: Vec<f64>,
    /// Costs closer than this are equal.
    noise: f64,
    /// No plan costs less than this.
    floor: f64,

    /// The option each decision has now.
    choice: Vec<u32>,
    sums: Vec<f64>,
    cost: f64,
    excess: f64,
    /// The rows broken now, and where each row is in that list.
    broken: Vec<u32>,
    broken_at: Vec<u32>,
    /// What to put back when the last change is rejected.
    trail: Vec<(u32, u32)>,
}

impl Search {
    fn new(model: &Model, rng: StdRng) -> Self {
        let n = model.vars().len();
        let fixed: Vec<Option<f64>> = model.vars().iter().map(|v| v.fixed).collect();
        let mut s = Search {
            rng,
            decisions: Vec::new(),
            free: Vec::new(),
            decision_of: vec![NONE; n],
            rows: Vec::new(),
            columns: vec![Vec::new(); n],
            costs: vec![0.0; n],
            noise: 0.0,
            floor: 0.0,
            choice: Vec::new(),
            sums: Vec::new(),
            cost: 0.0,
            excess: 0.0,
            broken: Vec::new(),
            broken_at: Vec::new(),
            trail: Vec::new(),
        };
        if let Some(o) = &model.objective {
            let sign = match o.direction {
                Direction::Minimize => 1.0,
                Direction::Maximize => -1.0,
            };
            for (v, c) in o.expr.terms() {
                s.costs[v.index()] = sign * c;
            }
        }
        s.noise = 1e-9 * (1.0 + s.costs.iter().fold(0.0, |m: f64, c| m.max(c.abs())));

        // Exactly-one rules first: they leave no "none" to spend time on.
        let mut scored: Vec<&Rule> = Vec::new();
        let mut loose: Vec<(&Rule, Vec<VarId>)> = Vec::new();
        for c in model.constraints() {
            match one_of(&c.rule) {
                Some((of, true)) if s.claim(&of, true, &fixed) => {}
                Some((of, false)) => loose.push((&c.rule, of)),
                _ => scored.push(&c.rule),
            }
        }
        // Bigger groups first, so that a pair does not split a longer one.
        loose.sort_by_key(|(_, of)| std::cmp::Reverse(of.len()));
        for (rule, of) in loose {
            if of.len() < 2 || !s.claim(&of, false, &fixed) {
                scored.push(rule);
            }
        }
        for (v, value) in fixed.iter().enumerate() {
            if value.is_none() && s.decision_of[v] == NONE {
                s.add_decision(vec![NONE, v as u32]);
            }
        }
        for rule in scored {
            s.add_row(rule, &fixed);
        }

        s.free = (0..s.decisions.len() as u32)
            .filter(|&d| s.decisions[d as usize].options.len() > 1)
            .collect();
        s.floor = s
            .decisions
            .iter()
            .map(|d| {
                let costs = d.options.iter().map(|&o| s.cost_of(o));
                costs.fold(f64::INFINITY, f64::min)
            })
            .sum();
        s
    }

    /// Make one decision of a group, unless one of its variables is already in
    /// another: then the rule has to be scored.
    fn claim(&mut self, of: &[VarId], exactly: bool, fixed: &[Option<f64>]) -> bool {
        let mut members: Vec<u32> = of.iter().map(|v| v.index() as u32).collect();
        members.sort_unstable();
        let unique = members.windows(2).all(|w| w[0] != w[1]);
        // A member fixed at 1 settles the group; leave that to the score.
        let open = |&&v: &&u32| fixed[v as usize].is_none();
        let settled = members.iter().any(|&v| fixed[v as usize] == Some(1.0));
        let mut options: Vec<u32> = members.iter().filter(open).copied().collect();
        let taken = options
            .iter()
            .any(|&v| self.decision_of[v as usize] != NONE);
        if !unique || settled || taken || options.is_empty() {
            return false;
        }
        if !exactly {
            options.push(NONE);
        }
        self.add_decision(options);
        true
    }

    fn add_decision(&mut self, options: Vec<u32>) {
        for &o in options.iter().filter(|&&o| o != NONE) {
            self.decision_of[o as usize] = self.decisions.len() as u32;
        }
        self.choice.push(NONE);
        self.decisions.push(Decision { options });
    }

    fn add_row(&mut self, rule: &Rule, fixed: &[Option<f64>]) {
        let count = |of: &[VarId]| {
            let mut sum = LinExpr::default();
            for &v in of {
                sum.add_scaled(&LinExpr::term(v, 1.0), 1.0);
            }
            sum
        };
        let (expr, cmp, rhs) = match rule {
            Rule::Linear { expr, cmp, rhs } => (expr.clone(), *cmp, *rhs),
            Rule::ExactlyOne(of) => (count(of), Cmp::Eq, 1.0),
            Rule::AtMostOne(of) => (count(of), Cmp::Le, 1.0),
            // Refused in `supports`.
            Rule::Cumulative { .. } => return,
        };
        let mut base = expr.constant;
        let mut terms = Vec::new();
        for (v, c) in expr.terms() {
            match fixed[v.index()] {
                Some(value) => base += c * value,
                None => terms.push((v.index() as u32, c)),
            }
        }
        let scale = terms.iter().fold(0.0, |m: f64, t| m.max(t.1.abs()));
        let slack = 1e-7 * (1.0 + rhs.abs());
        let row = Row {
            low: if cmp == Cmp::Le {
                f64::NEG_INFINITY
            } else {
                rhs - base - slack
            },
            high: if cmp == Cmp::Ge {
                f64::INFINITY
            } else {
                rhs - base + slack
            },
            scale: if scale > 0.0 { scale } else { 1.0 },
            terms,
        };
        let r = self.rows.len() as u32;
        for &(v, c) in &row.terms {
            self.columns[v as usize].push((r, c));
        }
        self.rows.push(row);
        self.sums.push(0.0);
        self.broken_at.push(NONE);
        self.rescore(r, 0.0);
    }

    fn cost_of(&self, option: u32) -> f64 {
        if option == NONE {
            0.0
        } else {
            self.costs[option as usize]
        }
    }

    /// Move row `r` by `by`, keeping the list of broken rows.
    fn rescore(&mut self, r: u32, by: f64) {
        let i = r as usize;
        let was_listed = self.broken_at[i] != NONE;
        if was_listed {
            self.excess -= self.rows[i].excess(self.sums[i]);
        }
        self.sums[i] += by;
        let now = self.rows[i].excess(self.sums[i]);
        if now > 0.0 {
            self.excess += now;
            if !was_listed {
                self.broken_at[i] = self.broken.len() as u32;
                self.broken.push(r);
            }
        } else if was_listed {
            let at = self.broken_at[i] as usize;
            self.broken.swap_remove(at);
            if let Some(&moved) = self.broken.get(at) {
                self.broken_at[moved as usize] = at as u32;
            }
            self.broken_at[i] = NONE;
            if self.broken.is_empty() {
                // Drops what rounding left behind.
                self.excess = 0.0;
            }
        }
    }

    fn set(&mut self, decision: u32, option: u32) {
        let old = std::mem::replace(&mut self.choice[decision as usize], option);
        for (o, sign) in [(old, -1.0), (option, 1.0)] {
            if o != NONE && old != option {
                self.cost += sign * self.costs[o as usize];
                for k in 0..self.columns[o as usize].len() {
                    let (r, c) = self.columns[o as usize][k];
                    self.rescore(r, sign * c);
                }
            }
        }
    }

    /// `set`, remembered for [`Self::undo`].
    fn try_set(&mut self, decision: u32, option: u32) {
        self.trail.push((decision, self.choice[decision as usize]));
        self.set(decision, option);
    }

    fn undo(&mut self) {
        while let Some((decision, option)) = self.trail.pop() {
            self.set(decision, option);
        }
    }

    fn score(&self) -> Score {
        Score {
            broken: self.excess,
            cost: self.cost,
        }
    }

    /// `Less` means better.
    fn compare(&self, a: Score, b: Score) -> Ordering {
        let order = |a: f64, b: f64, noise: f64| {
            if (a - b).abs() <= noise {
                Ordering::Equal
            } else {
                a.total_cmp(&b)
            }
        };
        order(a.broken, b.broken, 1e-9).then(order(a.cost, b.cost, self.noise))
    }

    /// The first plan: what the hints say, and for the rest the option that
    /// breaks least, then costs least, starting with the fewest options.
    fn construct(&mut self, model: &Model) {
        let hint = |o: u32| model.vars()[o as usize].hint;
        let mut rest = Vec::new();
        for d in 0..self.decisions.len() as u32 {
            let options = &self.decisions[d as usize].options;
            let mut of = options.iter().filter(|&&o| o != NONE);
            let none = options.contains(&NONE);
            if let Some(&o) = of.clone().find(|&&o| hint(o).is_some_and(|h| h > 0.5)) {
                self.set(d, o);
            } else if !(none && of.any(|&o| hint(o).is_some())) {
                rest.push(d);
            }
        }
        rest.sort_by_key(|&d| self.decisions[d as usize].options.len());
        for d in rest {
            let mut best: Option<(u32, Score)> = None;
            for k in 0..self.decisions[d as usize].options.len() {
                let option = self.decisions[d as usize].options[k];
                self.set(d, option);
                let score = self.score();
                if best.is_none_or(|(_, b)| self.compare(score, b) == Ordering::Less) {
                    best = Some((option, score));
                }
            }
            if let Some((option, _)) = best {
                self.set(d, option);
            }
        }
    }

    fn pick<T: Copy>(&mut self, from: &[T]) -> Option<T> {
        (!from.is_empty()).then(|| from[self.rng.gen_range(0..from.len())])
    }

    /// Give a decision another option, at random.
    fn change(&mut self, d: u32) {
        let options = &self.decisions[d as usize].options;
        let now = self.choice[d as usize];
        // One of the others, all equally likely.
        let k = self.rng.gen_range(0..options.len() - 1);
        let option = if options[k] == now {
            options[options.len() - 1]
        } else {
            options[k]
        };
        self.try_set(d, option);
    }

    /// Change one decision that helps broken row `r`. `freed` is the option the
    /// change before this one gave up: taking its place is a swap, which is how
    /// two people trade shifts when both are fully booked.
    fn repair(&mut self, r: u32, freed: u32) {
        let row = &self.rows[r as usize];
        let reduce = self.sums[r as usize] > row.high;
        if row.terms.is_empty() {
            return;
        }
        // A random start, then along the row to the first term that helps.
        let start = self.rng.gen_range(0..row.terms.len());
        let found = row.terms[start..]
            .iter()
            .chain(&row.terms[..start])
            .find(|&&(v, c)| {
                let on = self.choice[self.decision_of[v as usize] as usize] == v;
                let moves = if on { -c } else { c };
                let just_set = self
                    .trail
                    .iter()
                    .any(|&(d, _)| d == self.decision_of[v as usize]);
                (moves < 0.0) == reduce && !just_set
            });
        let Some(&(v, _)) = found else { return };
        let d = self.decision_of[v as usize];
        if self.choice[d as usize] != v {
            return self.try_set(d, v);
        }
        if self.decisions[d as usize].options.len() < 2 {
            return;
        }
        if freed != NONE && self.rng.gen_bool(0.5) {
            let columns = &self.columns;
            let shares = |o: u32| {
                o != NONE
                    && o != v
                    && columns[freed as usize].iter().any(|&(r, _)| {
                        columns[o as usize]
                            .binary_search_by_key(&r, |c| c.0)
                            .is_ok()
                    })
            };
            let places = &self.decisions[d as usize].options;
            let from = self.rng.gen_range(0..places.len());
            let place = places[from..].iter().chain(&places[..from]);
            if let Some(&o) = place
                .copied()
                .collect::<Vec<_>>()
                .iter()
                .find(|&&o| shares(o))
            {
                return self.try_set(d, o);
            }
        }
        self.change(d);
    }

    /// Change one decision, and often a second one that the first got in the way
    /// of.
    fn step(&mut self) {
        self.trail.clear();
        if !self.broken.is_empty() && self.rng.gen_bool(0.5) {
            let r = self.broken[self.rng.gen_range(0..self.broken.len())];
            self.repair(r, NONE);
        }
        if self.trail.is_empty() {
            let d = self.free[self.rng.gen_range(0..self.free.len())];
            self.change(d);
        }
        for _ in 0..2 {
            if self.broken.is_empty() || self.rng.gen_bool(0.5) {
                break;
            }
            let Some(&(d, freed)) = self.trail.last() else {
                break;
            };
            let now = self.choice[d as usize];
            let mut hurt = Vec::new();
            for o in [now, freed] {
                if o != NONE {
                    let rows = self.columns[o as usize].iter().map(|c| c.0);
                    hurt.extend(rows.filter(|&r| self.broken_at[r as usize] != NONE));
                }
            }
            let Some(r) = self.pick(&hurt) else { break };
            self.repair(r, freed);
        }
    }

    /// Search until `stop`, or until nothing can be better. Returns the best
    /// plan that breaks no rule.
    fn run(
        &mut self,
        algorithm: &Algorithm,
        first_feasible: bool,
        stop: &mut dyn FnMut() -> bool,
    ) -> Option<Vec<u32>> {
        let mut now = self.score();
        let mut best = now;
        let mut best_choice = self.choice.clone();
        let mut history = match algorithm {
            Algorithm::LateAcceptance { late_size } => VecDeque::from(vec![now; *late_size]),
            _ => VecDeque::new(),
        };
        let mut temperature = match algorithm {
            Algorithm::SimulatedAnnealing { initial_temp, .. } => *initial_temp,
            _ => 0.0,
        };
        let mut tabu: VecDeque<(u32, u32)> = VecDeque::new();
        let patience = STUCK.max(10 * self.free.len() as u64);
        let mut idle = 0;

        for iteration in 0u64.. {
            let good_enough = first_feasible || best.cost <= self.floor + self.noise;
            if best.broken == 0.0 && good_enough || self.free.is_empty() {
                break;
            }
            if iteration % 64 == 0 && stop() {
                break;
            }
            let before = now;
            if let Algorithm::TabuSearch { tabu_tenure } = algorithm {
                match self.best_neighbour(&tabu, best) {
                    Some(left) => tabu.extend(left),
                    None => continue,
                }
                while tabu.len() > *tabu_tenure {
                    tabu.pop_front();
                }
                now = self.score();
            } else {
                self.step();
                let new = self.score();
                let no_worse = |than: Score| self.compare(new, than) != Ordering::Greater;
                let accept = match algorithm {
                    Algorithm::HillClimbing | Algorithm::TabuSearch { .. } => no_worse(now),
                    Algorithm::SimulatedAnnealing { .. } => {
                        let worse = (new.broken - now.broken) * 1000.0 + (new.cost - now.cost);
                        no_worse(now)
                            || temperature > 1e-10
                                && self.rng.gen::<f64>() < (-worse / temperature).exp()
                    }
                    Algorithm::LateAcceptance { .. } => {
                        no_worse(now) || history.front().is_some_and(|&late| no_worse(late))
                    }
                };
                if accept {
                    now = new;
                } else {
                    self.undo();
                }
                if let Algorithm::SimulatedAnnealing { cooling_rate, .. } = algorithm {
                    temperature *= cooling_rate;
                }
                if history.pop_front().is_some() {
                    history.push_back(now);
                }
            }
            if self.compare(now, best) == Ordering::Less {
                best = now;
                best_choice.clone_from(&self.choice);
            }
            idle = if self.compare(now, before) == Ordering::Equal {
                idle + 1
            } else {
                0
            };
            // When every change is worse, these two would stay where they are for
            // ever: take a few steps whatever they cost, and go on from there.
            let may_stick = matches!(
                algorithm,
                Algorithm::HillClimbing | Algorithm::LateAcceptance { .. }
            );
            if may_stick && idle >= patience {
                idle = 0;
                for _ in 0..self.rng.gen_range(2..6) {
                    self.step();
                }
                now = self.score();
                history.iter_mut().for_each(|late| *late = now);
            }
        }
        (best.broken == 0.0).then_some(best_choice)
    }

    /// Make the best of a few random changes, skipping those that go back to an
    /// option just left unless that beats the best plan. Returns what was left.
    fn best_neighbour(
        &mut self,
        tabu: &VecDeque<(u32, u32)>,
        best: Score,
    ) -> Option<Vec<(u32, u32)>> {
        let mut chosen: Option<(Vec<(u32, u32)>, Score)> = None;
        for _ in 0..TABU_SAMPLE {
            self.step();
            let score = self.score();
            let moves: Vec<(u32, u32)> = self
                .trail
                .iter()
                .map(|&(d, _)| (d, self.choice[d as usize]))
                .collect();
            let back = moves.iter().any(|m| tabu.contains(m));
            let allowed = !back || self.compare(score, best) == Ordering::Less;
            let better = chosen
                .as_ref()
                .is_none_or(|(_, b)| self.compare(score, *b) == Ordering::Less);
            if allowed && better {
                chosen = Some((moves, score));
            }
            self.undo();
        }
        let (moves, _) = chosen?;
        let left = moves.iter().map(|&(d, _)| (d, self.choice[d as usize]));
        let left = left.collect();
        for (d, option) in moves {
            self.set(d, option);
        }
        Some(left)
    }

    fn values(&self, model: &Model, choice: &[u32]) -> Vec<f64> {
        let fixed = model.vars().iter().map(|v| v.fixed.unwrap_or(0.0));
        let mut values: Vec<f64> = fixed.collect();
        for &option in choice.iter().filter(|&&o| o != NONE) {
            values[option as usize] = 1.0;
        }
        values
    }
}

/// The variables of a rule that says "one of these", and whether it must be
/// exactly one. Sees through `a + b + c == 1`.
fn one_of(rule: &Rule) -> Option<(Vec<VarId>, bool)> {
    match rule {
        Rule::ExactlyOne(of) => Some((of.clone(), true)),
        Rule::AtMostOne(of) => Some((of.clone(), false)),
        Rule::Cumulative { .. } => None,
        Rule::Linear { expr, cmp, rhs } => {
            let ones = expr.terms().all(|(_, c)| c == 1.0);
            let one = ones && expr.constant == 0.0 && *rhs == 1.0;
            let of = || expr.terms().map(|(v, _)| v).collect();
            match cmp {
                Cmp::Eq if one => Some((of(), true)),
                Cmp::Le if one => Some((of(), false)),
                _ => None,
            }
        }
    }
}
