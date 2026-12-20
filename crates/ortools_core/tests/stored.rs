//! Stored problems whose rules are typed, linear or both: every solver reads
//! all of them.

use ortools_core::local_search::LocalSearch;
use ortools_core::mip::{ConstraintData, Highs, ProblemData, VariableData};
use ortools_core::solve::{Limits, Solver};
use ortools_core::stored::{solve_to_json, StoredProblem};
use serde_json::{json, Value};
use std::time::Duration;

struct P(StoredProblem);

impl P {
    fn grid(items: usize, slots: usize) -> Self {
        let variables = (0..items * slots)
            .map(|k| VariableData {
                name: format!("x_{}_{}", k / slots, k % slots),
                var_type: "bool".into(),
                domain_min: 0,
                domain_max: 1,
            })
            .collect();
        P(StoredProblem {
            linear: ProblemData {
                id: 1,
                variables,
                constraints: Vec::new(),
                objective_type: None,
                objective_expr: None,
            },
            typed: Vec::new(),
            pinned: Vec::new(),
        })
    }
    fn typed(mut self, name: &str, config: Value) -> Self {
        self.0.typed.push((name.into(), config));
        self
    }
    fn st(mut self, expression: &str) -> Self {
        self.0.linear.constraints.push(ConstraintData {
            expression: expression.into(),
        });
        self
    }
    fn minimize(mut self, expression: &str) -> Self {
        self.0.linear.objective_type = Some("minimize".into());
        self.0.linear.objective_expr = Some(expression.into());
        self
    }
    fn pin(mut self, name: &str) -> Self {
        self.0.pinned.push(name.into());
        self
    }
    fn error(&self) -> String {
        self.0.to_model().unwrap_err().to_string()
    }
    /// The plan of both solvers, which must cost the same. `[item, slot]` pairs
    /// of HiGHS's plan, and its objective.
    fn solve(&self) -> (Vec<(usize, usize)>, f64) {
        let model = self.0.to_model().unwrap();
        let limits = Limits {
            time: Some(Duration::from_millis(300)),
            first_feasible: false,
        };
        let run = |solver: &dyn Solver| {
            let out = solve_to_json(&model, solver, "test", &limits, &mut || false).unwrap();
            assert!(out["reason"].is_null(), "{out}");
            out
        };
        let (mip, local) = (run(&Highs), run(&LocalSearch::default()));
        let cost = mip["objective"].as_f64().unwrap();
        assert!((cost - local["objective"].as_f64().unwrap()).abs() < 1e-6);
        let on = mip["values"].as_object().unwrap().iter();
        let mut pairs: Vec<(usize, usize)> = on
            .filter(|(_, v)| **v == 1)
            .map(|(name, _)| {
                let (i, j) = name[2..].split_once('_').unwrap();
                (i.parse().unwrap(), j.parse().unwrap())
            })
            .collect();
        pairs.sort_unstable();
        (pairs, cost)
    }
}

/// Employees e0 {cook, bar} at 20 and e1 {bar} at 30; shifts s0 cook, s1 bar
/// (overlapping) and s2 bar. Only e0 can cook, so s1 goes to e1.
fn roster() -> P {
    P::grid(2, 3)
        .typed("assignment", json!({"each": "slot"}))
        .typed("capacity", json!({"limit": 2}))
        .typed(
            "skill_match",
            json!({"feasible": [[true, true, true], [false, true, true]]}),
        )
        .typed("no_overlap", json!({"overlap_pairs": [[[0, 1]], [[0, 1]]]}))
        .typed("minimize_field", json!({"costs": [20, 30], "weight": 1}))
}

#[test]
fn typed_rules_give_the_same_roster_on_every_solver() {
    assert_eq!(roster().solve(), (vec![(0, 0), (0, 2), (1, 1)], 70.0));
}

#[test]
fn a_linear_rule_beside_typed_ones_is_honoured() {
    // Nobody reads only its own form any more.
    let (plan, cost) = roster().st("x_0_2 == 0").solve();
    assert_eq!((plan, cost), (vec![(0, 0), (1, 1), (1, 2)], 80.0));
}

#[test]
fn a_pin_keeps_its_place() {
    let p = P::grid(3, 3).typed("capacity", json!({"limit": 1}));
    let (plan, _) = p.pin("x_0_2").solve();
    assert!(plan.contains(&(0, 2)), "{plan:?}");
}

#[test]
fn a_pin_that_breaks_a_rule_is_infeasible_and_named() {
    let model = roster().pin("x_1_0").0.to_model().unwrap();
    assert_eq!(
        model.contradiction(),
        Some("skill_match for item 1, slot 0")
    );
    let out = solve_to_json(&model, &Highs, "test", &Limits::default(), &mut || false).unwrap();
    assert_eq!(out["status"], "INFEASIBLE");
    assert!(
        out["reason"].as_str().unwrap().contains("skill_match"),
        "{out}"
    );
}

#[test]
fn each_item_takes_one_slot_unless_told_otherwise() {
    let cost = json!({"item_costs": [1, 2], "slot_costs": [10, 20, 5], "weight": 2});
    let p = P::grid(2, 3)
        .typed("capacity", json!({"limit": 1}))
        .typed("minimize_cost", cost);
    assert_eq!(p.solve(), (vec![(0, 0), (1, 2)], 40.0));
}

#[test]
fn keeping_the_current_plan_costs_per_change() {
    // Moving s2 to the cheaper e0 saves 10 and costs one change.
    let now = |weight: u32| {
        roster()
            .typed(
                "pin_current",
                json!({"current": [0, 1, 1], "weight": weight}),
            )
            .solve()
    };
    assert_eq!(now(5), (vec![(0, 0), (0, 2), (1, 1)], 75.0));
    assert_eq!(now(50), (vec![(0, 0), (1, 1), (1, 2)], 80.0));
}

#[test]
fn group_balance_needs_to_know_the_groups() {
    let p = |config| P::grid(4, 2).typed("group_balance", config);
    let groups = json!({"groups": ["dev", "dev", "qa", "qa"], "count_per_target": 1});
    let (plan, _) = p(groups).solve();
    let of = |items: [usize; 2], j| {
        plan.iter()
            .filter(move |p| items.contains(&p.0) && p.1 == j)
    };
    for j in 0..2 {
        assert_eq!((of([0, 1], j).count(), of([2, 3], j).count()), (1, 1));
    }
    // It was accepted with only the name of a column, and then ignored.
    let e = p(json!({"group_field": "team", "count_per_target": 1})).error();
    assert!(
        e.contains("group_balance") && e.contains("does not parse"),
        "{e}"
    );
}

#[test]
fn an_objective_in_both_forms_must_be_the_same_goal() {
    let twice =
        roster().minimize("20*x_0_0 + 20*x_0_1 + 20*x_0_2 + 30*x_1_0 + 30*x_1_1 + 30*x_1_2");
    assert_eq!(twice.solve().1, 70.0);
    let e = roster().minimize("x_0_0").error();
    assert!(e.contains("different things") && e.contains("x_0_"), "{e}");
}

#[test]
fn a_config_of_the_wrong_shape_is_an_error() {
    let bad = [
        ("no_overlap", json!({"time_field": "starts_at"})),
        ("no_overlap", json!({"overlap_pairs": [[[0, 9]], []]})),
        ("skill_match", json!({"feasible": [[true, true, true]]})),
        ("minimize_field", json!({"costs": [1], "weight": 1})),
        ("pin_current", json!({"current": [0, 7, null], "weight": 1})),
        ("assignment", json!({"each": "shift"})),
        ("capacity", json!(3)),
    ];
    for (name, config) in bad {
        let e = roster().typed(name, config.clone()).error();
        assert!(e.contains(name), "{config}: {e}");
    }
}
