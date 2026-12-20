//! One suite for every solver: where a solver accepts a problem it must reach the
//! known optimum, or say that it did not prove it. Adding a solver to
//! `solvers::all` puts it under these tests.
#![cfg(all(feature = "highs", feature = "microlp", feature = "cpsat"))]

use ortools_core::mip::{ConstraintData, ProblemData, VariableData};
use ortools_core::model::{Direction, Domain, Model};
use ortools_core::solve::{solve, Limits, Outcome, Solver};
use ortools_core::solvers;
use std::time::Duration;

/// A problem as strings: yes/no variables `x_i_j`, a goal and constraints.
fn grid(n: usize, m: usize, goal: (&str, String), constraints: Vec<String>) -> Model {
    let name = |k: usize| format!("x_{}_{}", k / m, k % m);
    let variable = |k| VariableData {
        name: name(k),
        var_type: "bool".into(),
        domain_min: 0,
        domain_max: 1,
    };
    let rows = constraints.into_iter();
    ProblemData {
        id: 1,
        variables: (0..n * m).map(variable).collect(),
        constraints: rows
            .map(|expression| ConstraintData { expression })
            .collect(),
        objective_type: Some(goal.0.into()),
        objective_expr: Some(goal.1),
    }
    .to_model()
    .unwrap()
}

fn sum(terms: impl Iterator<Item = String>) -> String {
    terms.collect::<Vec<_>>().join(" + ")
}

/// Five workers, four tasks, a cost per pair: 265 (OR-Tools' own example).
fn assignment() -> Model {
    const COST: [[i64; 4]; 5] = [
        [90, 80, 75, 70],
        [35, 85, 55, 65],
        [125, 95, 90, 95],
        [45, 110, 95, 115],
        [50, 100, 90, 100],
    ];
    let pairs = (0..5).flat_map(|i| (0..4).map(move |j| (i, j)));
    let goal = sum(pairs.map(|(i, j)| format!("{}*x_{i}_{j}", COST[i][j])));
    let tasks = (0..4).map(|j| sum((0..5).map(|i| format!("x_{i}_{j}"))) + " == 1");
    let workers = (0..5).map(|i| sum((0..4).map(|j| format!("x_{i}_{j}"))) + " <= 1");
    grid(5, 4, ("minimize", goal), tasks.chain(workers).collect())
}

/// Four of six items within a weight of 10: 16. Taking the two best and stopping
/// there gives 13, with no single change that improves it.
fn knapsack() -> Model {
    const ITEMS: [(i64, i64); 6] = [(8, 7), (5, 3), (4, 3), (6, 4), (3, 2), (2, 1)];
    let term = |pick: fn(&(i64, i64)) -> i64| {
        sum(ITEMS
            .iter()
            .enumerate()
            .map(|(i, item)| format!("{}*x_{i}_0", pick(item))))
    };
    let weight = format!("{} <= 10", term(|i| i.1));
    grid(6, 1, ("maximize", term(|i| i.0)), vec![weight])
}

/// What a solver made of a problem: its cost and whether it proved it.
fn cost(solver: &dyn Solver, model: &Model) -> Option<(f64, bool)> {
    let limits = Limits {
        time: Some(Duration::from_secs(5)),
        first_feasible: false,
    };
    match solve(model, solver, &limits, &mut || false).unwrap() {
        Outcome::Solved { values, proven } => {
            let goal = model.objective.as_ref().unwrap();
            Some((goal.expr.eval(&values), proven))
        }
        _ => None,
    }
}

#[test]
fn every_solver_is_under_test() {
    let names: Vec<&str> = solvers::all().iter().map(|(name, _)| *name).collect();
    assert_eq!(names, ["highs", "microlp", "local_search", "pumpkin"]);
}

#[test]
fn every_solver_reaches_the_known_optimum() {
    for (name, solver) in solvers::all() {
        for (problem, optimum) in [(assignment(), 265.0), (knapsack(), 16.0)] {
            solver.supports(&problem).unwrap();
            let (reached, proven) = cost(&*solver, &problem).unwrap();
            let exact = (reached - optimum).abs() < 1e-6;
            assert!(exact, "{name}: {reached} instead of {optimum}");
            assert_eq!(proven, name != "local_search", "{name}");
        }
    }
}

#[test]
fn no_solver_claims_a_plan_for_an_impossible_problem() {
    // Three people, two seats; no single rule shows it.
    let people = (0..3).map(|p| format!("x_{p}_0 + x_{p}_1 == 1"));
    let seats = (0..2).map(|s| format!("x_0_{s} + x_1_{s} + x_2_{s} <= 1"));
    let problem = grid(
        3,
        2,
        ("minimize", "x_0_0".into()),
        people.chain(seats).collect(),
    );
    let limits = Limits {
        time: Some(Duration::from_millis(300)),
        first_feasible: false,
    };
    for (name, solver) in solvers::all() {
        let out = solve(&problem, &*solver, &limits, &mut || false).unwrap();
        let want = match name {
            "local_search" => Outcome::Unknown,
            _ => Outcome::Infeasible,
        };
        assert_eq!(out, want, "{name}");
    }
}

#[test]
fn a_hint_and_a_first_plan_work_for_every_solver() {
    for (name, solver) in solvers::all() {
        let mut problem = assignment();
        // The dearest plan there is, as the place to start.
        for (i, v) in problem.ids().collect::<Vec<_>>().into_iter().enumerate() {
            problem.hint(v, f64::from(u8::from(i % 4 == i / 4)));
        }
        assert_eq!(cost(&*solver, &problem).unwrap().0, 265.0, "{name}");
        let limits = Limits {
            time: Some(Duration::from_secs(5)),
            first_feasible: true,
        };
        let out = solve(&problem, &*solver, &limits, &mut || false).unwrap();
        assert!(matches!(out, Outcome::Solved { .. }), "{name}: {out:?}");
    }
}

/// Continuous variables: only the linear solvers take them, and they agree.
#[test]
fn the_linear_solvers_agree_on_fractions() {
    let mut m = Model::new();
    let domain = Domain::Real {
        min: 0.0,
        max: 10.0,
    };
    let (x, y) = (
        m.add_var("x", domain).unwrap(),
        m.add_var("y", domain).unwrap(),
    );
    use ortools_core::model::{Cmp, LinExpr, Objective, Rule};
    let expr = |a: f64, b: f64| {
        let mut e = LinExpr::term(x, a);
        e.add_scaled(&LinExpr::term(y, b), 1.0);
        e
    };
    let at_most = |expr, rhs| Rule::Linear {
        expr,
        cmp: Cmp::Le,
        rhs,
    };
    m.add_constraint("a", at_most(expr(2.0, 1.0), 10.0));
    m.add_constraint("b", at_most(expr(1.0, 3.0), 15.0));
    m.objective = Some(Objective {
        direction: Direction::Maximize,
        expr: expr(3.0, 4.0),
    });
    let mut able = Vec::new();
    for (name, solver) in solvers::all() {
        if solver.supports(&m).is_ok() {
            able.push(name);
            assert!(
                (cost(&*solver, &m).unwrap().0 - 25.0).abs() < 1e-6,
                "{name}"
            );
        }
    }
    assert_eq!(able, ["highs", "microlp"]);
}
