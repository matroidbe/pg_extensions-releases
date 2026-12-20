//! Schedules through the shared model, and Pumpkin on problems the other solvers
//! have too.
#![cfg(feature = "cpsat")]

use ortools_core::mip::Highs;
use ortools_core::model::{Cmp, Direction, Domain, LinExpr, Model, Objective, Rule, Task, VarId};
use ortools_core::pumpkin::Pumpkin;
use ortools_core::solve::{solve, Limits, Outcome, Solver};
use ortools_core::solvers;
use std::time::{Duration, Instant};

/// Tasks with a fixed duration. `t.0` is the start, `t.1` the duration.
#[derive(Default)]
struct Plan(Model);

type T = (VarId, i64);

impl Plan {
    fn task(&mut self, name: &str, duration: i64, horizon: i64) -> T {
        let max = horizon - duration;
        let start = self.0.add_var(name, Domain::Int { min: 0, max }).unwrap();
        (start, duration)
    }
    fn share(&mut self, name: &str, tasks: &[T], capacity: i64) {
        let task = |&(start, duration): &T| Task {
            start,
            duration,
            demand: 1,
        };
        let tasks = tasks.iter().map(task).collect();
        self.0
            .add_constraint(name, Rule::Cumulative { tasks, capacity });
    }
    /// `after` starts at least `gap` after `before` ends.
    fn order(&mut self, before: T, after: T, gap: i64) {
        self.0.add_constraint(
            "order",
            Rule::Linear {
                expr: wait(before, after),
                cmp: Cmp::Ge,
                rhs: gap as f64,
            },
        );
    }
    fn minimize(&mut self, expr: LinExpr) {
        self.0.objective = Some(Objective {
            direction: Direction::Minimize,
            expr,
        });
    }
    fn run_for(&self, time: Duration) -> Outcome {
        let limits = Limits {
            time: Some(time),
            first_feasible: false,
        };
        solve(&self.0, &Pumpkin, &limits, &mut || false).unwrap()
    }
    /// Starts and cost of a proven plan.
    fn best(&self) -> (Vec<f64>, f64) {
        match self.run_for(Duration::from_secs(20)) {
            Outcome::Solved {
                values,
                proven: true,
            } => {
                let cost = self.0.objective.as_ref().map(|o| o.expr.eval(&values));
                (values, cost.unwrap_or_default())
            }
            other => panic!("{other:?}"),
        }
    }
}

/// `start[after] - end[before]`.
fn wait(before: T, after: T) -> LinExpr {
    let mut expr = LinExpr::term(after.0, 1.0);
    expr.add_scaled(&LinExpr::term(before.0, 1.0), -1.0);
    expr.constant = -before.1 as f64;
    expr
}

/// Two tickets, one grill, one pass, horizon to spare: nobody has to wait.
#[test]
fn spreads_tasks_until_nothing_waits() {
    let mut p = Plan::default();
    let grill = [p.task("g1", 2, 30), p.task("g2", 2, 30)];
    let plate = [p.task("p1", 3, 30), p.task("p2", 3, 30)];
    p.share("grill", &grill, 1);
    p.share("pass", &plate, 1);
    let mut total = LinExpr::default();
    for (g, d) in grill.into_iter().zip(plate) {
        p.order(g, d, 0);
        total.add_scaled(&wait(g, d), 1.0);
    }
    p.minimize(total);
    let (starts, cost) = p.best();
    assert_eq!(cost, 0.0);
    assert!(
        (starts[0] - starts[1]).abs() >= 2.0,
        "one grill: {starts:?}"
    );
}

#[test]
fn a_gap_is_the_least_wait() {
    let mut p = Plan::default();
    let (g, d) = (p.task("g", 2, 30), p.task("p", 2, 30));
    p.order(g, d, 5);
    p.minimize(wait(g, d));
    assert_eq!(p.best().1, 5.0);
}

/// Three 4-minute tasks: side by side two at a time they need 8 minutes, one at
/// a time 12.
#[test]
fn capacity_decides_how_long_it_takes() {
    for (capacity, horizon, possible) in
        [(2, 8, true), (2, 7, false), (1, 12, true), (1, 11, false)]
    {
        let mut p = Plan::default();
        let tasks = ["a", "b", "c"].map(|n| p.task(n, 4, horizon));
        p.share("station", &tasks, capacity);
        // With a goal too: it must not be read from an impossible model.
        for goal in [false, true] {
            if goal {
                p.minimize(LinExpr::term(tasks[0].0, 1.0));
            }
            let out = p.run_for(Duration::from_secs(20));
            let found = matches!(out, Outcome::Solved { proven: true, .. });
            assert_eq!(found, possible, "{capacity} in {horizon}: {out:?}");
            assert!(found || out == Outcome::Infeasible, "{out:?}");
        }
    }
}

#[test]
fn a_task_that_does_not_fit_is_named() {
    let mut p = Plan::default();
    p.task("too_tight", 10, 5);
    let ok = p.task("ok", 2, 20);
    assert_eq!(p.0.contradiction(), Some("too_tight"));
    assert_eq!(p.run_for(Duration::from_secs(5)), Outcome::Infeasible);
    let mut p = Plan::default();
    p.task("exact", 5, 5);
    let _ = ok;
    assert_eq!(p.best().0, [0.0]);
}

/// Job shop ft06: six jobs on six machines, optimum 55.
#[test]
fn proves_the_optimum_of_ft06() {
    const JOBS: [[(usize, i64); 6]; 6] = [
        [(2, 1), (0, 3), (1, 6), (3, 7), (5, 3), (4, 6)],
        [(1, 8), (2, 5), (4, 10), (5, 10), (0, 10), (3, 4)],
        [(2, 5), (3, 4), (5, 8), (0, 9), (1, 1), (4, 7)],
        [(1, 5), (0, 5), (2, 5), (3, 3), (4, 8), (5, 9)],
        [(2, 9), (1, 3), (4, 5), (5, 4), (0, 3), (3, 1)],
        [(1, 3), (3, 3), (5, 9), (0, 10), (4, 4), (2, 1)],
    ];
    let mut p = Plan::default();
    let end = p.task("end", 0, 200);
    let mut machines = vec![Vec::new(); 6];
    for (j, job) in JOBS.iter().enumerate() {
        let mut last = None;
        for &(machine, duration) in job {
            let t = p.task(&format!("{j}/{machine}"), duration, 200);
            machines[machine].push(t);
            if let Some(last) = last.replace(t) {
                p.order(last, t, 0);
            }
        }
        p.order(last.unwrap(), end, 0);
    }
    for (m, tasks) in machines.iter().enumerate() {
        p.share(&format!("machine {m}"), tasks, 1);
    }
    p.minimize(LinExpr::term(end.0, 1.0));
    assert_eq!(p.best().1, 55.0);
}

/// Enough equal tasks that proving the optimum takes far longer than a test.
fn hard() -> Plan {
    let mut p = Plan::default();
    let (mut grill, mut pass) = (Vec::new(), Vec::new());
    let mut total = LinExpr::default();
    for i in 0..12 {
        let g = p.task(&format!("g{i}"), 3 + i % 5, 144);
        let d = p.task(&format!("p{i}"), 2, 144);
        p.order(g, d, 0);
        total.add_scaled(&wait(g, d), (1 + i % 3) as f64);
        total.add_scaled(&LinExpr::term(d.0, 1.0), 1.0);
        grill.push(g);
        pass.push(d);
    }
    p.share("grill", &grill, 1);
    p.share("pass", &pass, 1);
    p.minimize(total);
    p
}

#[test]
fn stops_at_the_time_limit_and_when_cancelled() {
    let start = Instant::now();
    // Finding some plan is the easy part, a tenth of a second: it must not be lost
    // to a search that guesses the goal first.
    let out = hard().run_for(Duration::from_secs(2));
    let unproven = matches!(out, Outcome::Solved { proven: false, .. });
    assert!(unproven, "{out:?}");
    let mut polls = 0;
    let mut cancelled = || {
        polls += 1;
        polls > 50
    };
    let out = solve(&hard().0, &Pumpkin, &Limits::default(), &mut cancelled).unwrap();
    assert_ne!(out, Outcome::Infeasible);
    assert!(polls > 50);
    assert!(start.elapsed() < Duration::from_secs(10));
}

/// A plan is checked by shared code, for this rule too.
#[test]
fn an_overfull_station_is_not_accepted() {
    let mut p = Plan::default();
    let tasks = ["a", "b", "c"].map(|n| p.task(n, 4, 20));
    p.share("station", &tasks, 2);
    assert!(p.0.accept(vec![0.0, 4.0, 2.0]).is_ok());
    assert!(p.0.accept(vec![0.0, 0.0, 4.0]).is_ok(), "ends are free");
    let e = p.0.accept(vec![0.0, 1.0, 3.0]).unwrap_err();
    assert!(e.contains("station"), "{e}");
}

/// The solvers that cannot honour a station say so, and auto finds the one
/// that can.
#[test]
fn others_refuse_a_station() {
    let mut p = Plan::default();
    let tasks = [p.task("a", 4, 20)];
    assert_eq!(solvers::by_name("auto", &p.0, 9).unwrap().name(), "highs");
    p.share("station", &tasks, 1);
    assert!(Highs.supports(&p.0).unwrap_err().contains("station"));
    assert_eq!(solvers::by_name("auto", &p.0, 9).unwrap().name(), "pumpkin");
}

/// A knapsack with decimals, every kind of rule, and a constant in the goal.
#[test]
fn agrees_with_highs_on_a_mixed_model() {
    let mut m = Model::new();
    let mut var = |n: &str, d| m.add_var(n, d).unwrap();
    let x = ["a", "b", "c", "d"].map(|n| var(n, Domain::Bool));
    let n = var("n", Domain::Int { min: -3, max: 8 });
    let sum = |terms: &[(VarId, f64)], constant: f64| {
        let mut e = LinExpr::constant(constant);
        for &(v, c) in terms {
            e.add_scaled(&LinExpr::term(v, c), 1.0);
        }
        e
    };
    m.add_constraint("one", Rule::ExactlyOne(vec![x[0], x[1]]));
    m.add_constraint("pair", Rule::AtMostOne(vec![x[1], x[2]]));
    let weights = sum(&[(x[0], 2.5), (x[1], 1.25), (x[3], 3.0), (n, 0.5)], 1.0);
    let rule = |expr, cmp, rhs| Rule::Linear { expr, cmp, rhs };
    m.add_constraint("weight", rule(weights, Cmp::Le, 7.75));
    m.add_constraint(
        "least",
        rule(sum(&[(n, 1.0), (x[2], 2.0)], 0.0), Cmp::Ge, 1.5),
    );
    let gain = [(x[0], 3.1), (x[1], 2.0), (x[2], 1.4), (x[3], 4.0), (n, 0.7)];
    for direction in [Direction::Maximize, Direction::Minimize] {
        m.objective = Some(Objective {
            direction,
            expr: sum(&gain, 10.0),
        });
        let cost = |solver: &dyn Solver| match solve(&m, solver, &Limits::default(), &mut || false)
            .unwrap()
        {
            Outcome::Solved {
                values,
                proven: true,
            } => m.objective.as_ref().unwrap().expr.eval(&values),
            other => panic!("{other:?}"),
        };
        assert!((cost(&Highs) - cost(&Pumpkin)).abs() < 1e-6);
    }
    m.fix(x[0], 1.0, "pin");
    m.add_var("r", Domain::Real { min: 0.0, max: 1.0 }).unwrap();
    assert!(Pumpkin.supports(&m).unwrap_err().contains("variable r"));
}
