//! Local search on the shared model, on problems with known answers.

use ortools_core::local_search::{Algorithm, LocalSearch};
use ortools_core::model::{Cmp, Direction, Domain, LinExpr, Model, Objective, Rule, VarId};
use ortools_core::solve::{solve, Limits, Outcome};
use std::time::{Duration, Instant};

const ALL: [&str; 4] = [
    "hill_climbing",
    "tabu_search",
    "simulated_annealing",
    "late_acceptance",
];

fn run_for(m: &Model, algorithm: &str, ms: u64) -> Outcome {
    let solver = LocalSearch {
        algorithm: Algorithm::parse(algorithm).unwrap(),
        seed: 42,
    };
    let limits = Limits {
        time: Some(Duration::from_millis(ms)),
        first_feasible: false,
    };
    solve(m, &solver, &limits, &mut || false).unwrap()
}

/// The cost reached; the plan itself was checked by `solve`.
fn cost(m: &Model, out: &Outcome) -> f64 {
    match out {
        Outcome::Solved { values, proven } => {
            assert!(!proven, "a heuristic proves nothing");
            m.objective.as_ref().unwrap().expr.eval(values)
        }
        other => panic!("{other:?}"),
    }
}

fn weigh(terms: impl Iterator<Item = (VarId, f64)>) -> LinExpr {
    let mut sum = LinExpr::default();
    for (v, c) in terms {
        sum.add_scaled(&LinExpr::term(v, c), 1.0);
    }
    sum
}

/// Workers x tasks, each task to one worker and each worker one task.
fn assignment(costs: &[&[f64]]) -> (Model, Vec<Vec<VarId>>) {
    let mut m = Model::new();
    let x: Vec<Vec<VarId>> = (0..costs.len())
        .map(|i| {
            (0..costs[0].len())
                .map(|j| m.add_var(format!("x_{i}_{j}"), Domain::Bool).unwrap())
                .collect()
        })
        .collect();
    for j in 0..costs[0].len() {
        let column = x.iter().map(|row| row[j]).collect();
        m.add_constraint(format!("task {j}"), Rule::ExactlyOne(column));
    }
    for (i, row) in x.iter().enumerate() {
        m.add_constraint(format!("worker {i}"), Rule::AtMostOne(row.clone()));
    }
    let all = x.iter().zip(costs).flat_map(|(row, c)| row.iter().zip(*c));
    m.objective = Some(Objective {
        direction: Direction::Minimize,
        expr: weigh(all.map(|(&v, &c)| (v, c))),
    });
    (m, x)
}

/// Both sides are full, so every improvement is a trade of two or more tasks.
#[test]
fn every_algorithm_solves_a_per_pair_assignment() {
    let (m, _) = assignment(&[
        &[90.0, 80.0, 75.0, 70.0],
        &[35.0, 85.0, 55.0, 65.0],
        &[125.0, 95.0, 90.0, 95.0],
        &[45.0, 110.0, 95.0, 115.0],
        &[50.0, 100.0, 90.0, 100.0],
    ]);
    for algorithm in ["tabu_search", "simulated_annealing", "late_acceptance"] {
        assert_eq!(cost(&m, &run_for(&m, algorithm, 500)), 265.0, "{algorithm}");
    }
    assert!(cost(&m, &run_for(&m, "hill_climbing", 300)) <= 290.0);
}

#[test]
fn a_fixed_variable_keeps_its_place() {
    let (mut m, x) = assignment(&[&[1.0, 5.0], &[5.0, 1.0]]);
    m.fix(x[0][1], 1.0, "pin");
    for algorithm in ALL {
        assert_eq!(cost(&m, &run_for(&m, algorithm, 100)), 10.0, "{algorithm}");
    }
}

/// Weighted capacity and "maximise", neither of which the old engine could say.
#[test]
fn honours_a_weighted_capacity() {
    let mut m = Model::new();
    let items = [(60.0, 10.0), (100.0, 20.0), (120.0, 30.0)];
    let x: Vec<VarId> = (0..3)
        .map(|i| m.add_var(format!("take {i}"), Domain::Bool).unwrap())
        .collect();
    let of = |pick: fn(&(f64, f64)) -> f64| weigh(x.iter().copied().zip(items.iter().map(pick)));
    m.add_constraint(
        "weight",
        Rule::Linear {
            expr: of(|i| i.1),
            cmp: Cmp::Le,
            rhs: 50.0,
        },
    );
    m.objective = Some(Objective {
        direction: Direction::Maximize,
        expr: of(|i| i.0),
    });
    for algorithm in ALL {
        assert_eq!(cost(&m, &run_for(&m, algorithm, 200)), 220.0, "{algorithm}");
    }
}

#[test]
fn starts_from_the_hint() {
    // The first plan is already as good as it gets, so it is not changed.
    let (mut m, x) = assignment(&[&[1.0; 6][..]; 6]);
    for (i, row) in x.iter().enumerate() {
        for (j, &v) in row.iter().enumerate() {
            m.hint(v, f64::from(u8::from(j == (i + 2) % 6)));
        }
    }
    let Outcome::Solved { values, .. } = run_for(&m, "late_acceptance", 100) else {
        panic!("no plan");
    };
    for (i, row) in x.iter().enumerate() {
        assert_eq!(values[row[(i + 2) % 6].index()], 1.0);
    }
}

#[test]
fn finding_nothing_is_unknown_not_infeasible() {
    // Three people share two seats: impossible, but not visibly so.
    let mut m = Model::new();
    let x: Vec<VarId> = (0..6)
        .map(|k| m.add_var(format!("x{k}"), Domain::Bool).unwrap())
        .collect();
    for p in 0..3 {
        let seats = vec![x[2 * p], x[2 * p + 1]];
        m.add_constraint(format!("person {p}"), Rule::ExactlyOne(seats));
    }
    for s in 0..2 {
        let people = vec![x[s], x[2 + s], x[4 + s]];
        m.add_constraint(format!("seat {s}"), Rule::AtMostOne(people));
    }
    assert_eq!(run_for(&m, "tabu_search", 50), Outcome::Unknown);
}

#[test]
fn refuses_a_number_to_choose_and_stops_when_told() {
    let mut m = Model::new();
    let n = m.add_var("n", Domain::Int { min: 0, max: 5 }).unwrap();
    let solver = LocalSearch::default();
    let e = solve(&m, &solver, &Limits::default(), &mut || false).unwrap_err();
    assert!(e.to_string().contains("variable n"), "{e}");
    // A fixed one is only a constant.
    m.fix(n, 2.0, "pin");
    assert!(solve(&m, &solver, &Limits::default(), &mut || false).is_ok());

    let (m, _) = assignment(&[&[3.0, 2.0], &[2.0, 2.0]]);
    let mut polls = 0;
    let start = Instant::now();
    let out = solve(&m, &solver, &Limits::default(), &mut || {
        polls += 1;
        polls > 3
    })
    .unwrap();
    assert!(start.elapsed() < Duration::from_secs(5));
    assert!(matches!(out, Outcome::Solved { .. }), "{out:?}");
}
