//! MIP through the public API, on problems with known answers.
//!
//! These go in as a caller writes them (names and strings) and come back as the
//! JSON a caller gets, so they hold whatever the engine underneath looks like.

use ortools_core::mip::{
    solve_mip, solve_mip_with_limit, ConstraintData, ProblemData, VariableData,
};
use serde_json::Value;
use std::time::{Duration, Instant};

struct P(ProblemData);

impl P {
    fn new() -> Self {
        P(ProblemData {
            id: 1,
            variables: Vec::new(),
            constraints: Vec::new(),
            objective_type: None,
            objective_expr: None,
        })
    }
    fn var(mut self, name: &str, var_type: &str, domain_min: i64, domain_max: i64) -> Self {
        self.0.variables.push(VariableData {
            name: name.into(),
            var_type: var_type.into(),
            domain_min,
            domain_max,
        });
        self
    }
    fn int(self, name: &str, min: i64, max: i64) -> Self {
        self.var(name, "int", min, max)
    }
    /// Booleans `x_i_j` for every pair.
    fn grid(mut self, n: usize, m: usize) -> Self {
        for (i, j) in pairs(n, m) {
            self = self.var(&x(i, j), "bool", 0, 1);
        }
        self
    }
    fn st(mut self, expression: impl Into<String>) -> Self {
        self.0.constraints.push(ConstraintData {
            expression: expression.into(),
        });
        self
    }
    fn goal(mut self, direction: &str, expression: impl Into<String>) -> Self {
        self.0.objective_type = Some(direction.into());
        self.0.objective_expr = Some(expression.into());
        self
    }
    fn solve(&self) -> Value {
        solve_mip(&self.0, "test", false).unwrap()
    }
    fn error(&self) -> String {
        solve_mip(&self.0, "test", false).unwrap_err().to_string()
    }
}

fn x(i: usize, j: usize) -> String {
    format!("x_{i}_{j}")
}
fn pairs(n: usize, m: usize) -> impl Iterator<Item = (usize, usize)> {
    (0..n).flat_map(move |i| (0..m).map(move |j| (i, j)))
}
fn sum(terms: impl Iterator<Item = String>) -> String {
    terms.collect::<Vec<_>>().join(" + ")
}
fn objective(out: &Value) -> f64 {
    out["objective"].as_f64().unwrap()
}

#[test]
fn maximises_within_bounds_and_constraints() {
    let out = P::new()
        .int("x", 0, 100)
        .int("y", 0, 100)
        .st("x + y <= 150")
        .goal("maximize", "2*x + 3*y")
        .solve();
    assert_eq!(out["status"], "OPTIMAL");
    assert_eq!(out["method"], "optimal");
    assert_eq!(out["values"], serde_json::json!({"x": 50, "y": 100}));
    assert!((objective(&out) - 400.0).abs() < 1e-6);
    assert!(out["time_ms"].is_i64());
}

#[test]
fn reads_the_whole_expression_grammar() {
    // Variables on both sides, a leading minus, var*coef, constants, a repeat.
    let out = P::new()
        .int("x", 0, 10)
        .int("y", 0, 10)
        .st("-x + y*2 >= 3 - x")
        .st("x + x + 1 = 9")
        .goal("minimize", "y - 2*x + 5")
        .solve();
    assert_eq!(out["values"], serde_json::json!({"x": 4, "y": 2}));
    assert!((objective(&out) - -1.0).abs() < 1e-6);
}

#[test]
fn strict_comparisons_step_by_one() {
    let p = |c: &str, dir: &str| P::new().int("x", 0, 10).st(c).goal(dir, "x").solve();
    assert_eq!(p("x < 5", "maximize")["values"]["x"], 4);
    assert_eq!(p("x > 5", "minimize")["values"]["x"], 6);
}

#[test]
fn a_problem_without_an_objective_returns_a_feasible_plan() {
    let out = P::new().int("x", 0, 10).st("x >= 7").solve();
    assert!(out["values"]["x"].as_i64().unwrap() >= 7);
}

#[test]
fn continuous_variables_are_fractional_inside_the_solve() {
    let out = P::new()
        .var("y", "continuous", 0, 10)
        .st("2*y <= 5")
        .goal("maximize", "y")
        .solve();
    assert!((objective(&out) - 2.5).abs() < 1e-6, "{out}");
}

#[test]
fn unsolvable_problems_say_why() {
    let infeasible = P::new().int("x", 0, 10).st("x >= 11").error();
    assert!(
        infeasible.starts_with("Solver error: INFEASIBLE"),
        "{infeasible}"
    );
    let crossed = P::new().int("x", 5, 3).goal("minimize", "x").error();
    assert!(crossed.starts_with("Solver error: "), "{crossed}");
}

#[test]
fn mistakes_in_the_problem_are_errors() {
    let e = |c: &str| P::new().int("x", 0, 10).st(c).error();
    assert!(e("x != 3").contains("not supported by MIP"));
    assert!(e("x + nope <= 3").contains("nope"));
    assert!(e("x + 3").contains("no comparison operator"));
    assert!(e("x*x <= 3").contains("multiplication"));
}

#[test]
fn greedy_returns_a_valid_plan() {
    let p = P::new()
        .grid(2, 2)
        .st("x_0_0 + x_0_1 == 1")
        .st("x_1_0 + x_1_1 == 1")
        .st("x_0_0 + x_1_0 == 1")
        .goal("minimize", "10*x_0_0 + 15*x_0_1 + 12*x_1_0 + 8*x_1_1");
    let out = solve_mip(&p.0, "test", true).unwrap();
    assert_eq!(out["method"], "greedy");
    let v = |i, j| out["values"][x(i, j)].as_i64().unwrap();
    assert_eq!(
        (v(0, 0) + v(0, 1), v(1, 0) + v(1, 1), v(0, 0) + v(1, 0)),
        (1, 1, 1)
    );
    assert!((p.solve()["objective"].as_f64().unwrap() - 18.0).abs() < 1e-6);
}

/// Google OR-Tools' assignment example: 5 workers, 4 tasks, optimum 265.
#[test]
fn assignment_5x4() {
    const COST: [[i64; 4]; 5] = [
        [90, 80, 75, 70],
        [35, 85, 55, 65],
        [125, 95, 90, 95],
        [45, 110, 95, 115],
        [50, 100, 90, 100],
    ];
    let mut p = P::new().grid(5, 4);
    for i in 0..5 {
        p = p.st(sum((0..4).map(|j| x(i, j))) + " <= 1");
    }
    for j in 0..4 {
        p = p.st(sum((0..5).map(|i| x(i, j))) + " == 1");
    }
    let cost = sum(pairs(5, 4).map(|(i, j)| format!("{}*{}", COST[i][j], x(i, j))));
    assert_eq!(objective(&p.goal("minimize", cost).solve()).round(), 265.0);
}

/// Four queens on a 4x4 board, none attacking another.
#[test]
fn four_queens() {
    let mut p = P::new().grid(4, 4);
    for k in 0..4 {
        p = p.st(sum((0..4).map(|j| x(k, j))) + " == 1");
        p = p.st(sum((0..4).map(|i| x(i, k))) + " == 1");
    }
    for d in 0..7 {
        p = p.st(sum(pairs(4, 4)
            .filter(|(i, j)| i + j == d)
            .map(|(i, j)| x(i, j)))
            + " <= 1");
        p = p.st(sum(pairs(4, 4)
            .filter(|(i, j)| i + 3 - j == d)
            .map(|(i, j)| x(i, j)))
            + " <= 1");
    }
    let out = p.solve();
    let row = |i: usize| (0..4).find(|&j| out["values"][x(i, j)] == 1).unwrap();
    let queens: Vec<usize> = (0..4).map(row).collect();
    assert!(
        queens == [1, 3, 0, 2] || queens == [2, 0, 3, 1],
        "{queens:?}"
    );
}

/// Generalised assignment (OR-Library): each job to one agent, within capacity.
fn gap<const A: usize, const J: usize>(
    profit: &[[i64; J]; A],
    resource: &[[i64; J]; A],
    capacity: &[i64; A],
) -> f64 {
    let mut p = P::new().grid(A, J);
    for j in 0..J {
        p = p.st(sum((0..A).map(|i| x(i, j))) + " == 1");
    }
    for i in 0..A {
        let used = sum((0..J).map(|j| format!("{}*{}", resource[i][j], x(i, j))));
        p = p.st(format!("{used} <= {}", capacity[i]));
    }
    let total = sum(pairs(A, J).map(|(i, j)| format!("{}*{}", profit[i][j], x(i, j))));
    objective(&p.goal("maximize", total).solve()).round()
}

#[test]
fn gap_c824() {
    assert_eq!(
        gap(&GAP824_PROFIT, &GAP824_RESOURCE, &GAP824_CAPACITY),
        563.0
    );
}

#[test]
fn gap_c1030() {
    assert_eq!(
        gap(&GAP1030_PROFIT, &GAP1030_RESOURCE, &GAP1030_CAPACITY),
        709.0
    );
}

/// A "market split": tiny, but far beyond what branch-and-bound proves in
/// seconds. Slack makes it always feasible.
#[test]
#[cfg_attr(
    not(feature = "highs"),
    ignore = "microlp has no plan yet by then, and says so"
)]
fn the_time_limit_stops_the_solve_and_the_result_is_not_called_optimal() {
    let (mut p, mut seed) = (P::new(), 7u64);
    for j in 0..40 {
        p = p.var(&format!("x{j}"), "bool", 0, 1);
    }
    for r in 0..5 {
        let c: Vec<u64> = (0..40)
            .map(|_| {
                seed = seed
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                (seed >> 33) % 100
            })
            .collect();
        let terms = sum(c.iter().enumerate().map(|(j, c)| format!("{c}*x{j}")));
        p = p
            .int(&format!("p{r}"), 0, 10_000)
            .int(&format!("m{r}"), 0, 10_000)
            .st(format!(
                "{terms} + p{r} - m{r} == {}",
                c.iter().sum::<u64>() / 2
            ));
    }
    let p = p.goal("minimize", sum((0..5).map(|r| format!("p{r} + m{r}"))));
    let start = Instant::now();
    let out = solve_mip_with_limit(&p.0, false, Some(Duration::from_secs(1))).unwrap();
    assert!(start.elapsed().as_secs() < 10, "ran {:?}", start.elapsed());
    assert_eq!(out["status"], "FEASIBLE", "{out}");
}

#[rustfmt::skip]
const GAP824_PROFIT: [[i64; 24]; 8] = [
    [25,23,20,16,19,22,20,16,15,22,15,21,20,23,20,22,19,25,25,24,21,17,23,17],
    [16,19,22,22,19,23,17,24,15,24,18,19,20,24,25,25,19,24,18,21,16,25,15,20],
    [20,18,23,23,23,17,19,16,24,24,17,23,19,22,23,25,23,18,19,24,20,17,23,23],
    [16,16,15,23,15,15,25,22,17,20,19,16,17,17,20,17,17,18,16,18,15,25,22,17],
    [17,23,21,20,24,22,25,17,22,20,16,22,21,23,24,15,22,25,18,19,19,17,22,23],
    [24,21,23,17,21,19,19,17,18,24,15,15,17,18,15,24,19,21,23,24,17,20,16,21],
    [18,21,22,23,22,15,18,15,21,22,15,23,21,25,25,23,20,16,25,17,15,15,18,16],
    [19,24,18,17,21,18,24,25,18,23,21,15,24,23,18,18,23,23,16,20,20,19,25,21],
];

#[rustfmt::skip]
const GAP824_RESOURCE: [[i64; 24]; 8] = [
    [ 8,18,22, 5,11,11,22,11,17,22,11,20,13,13, 7,22,15,22,24, 8, 8,24,18, 8],
    [24,14,11,15,24, 8,10,15,19,25, 6,13,10,25,19,24,13,12, 5,18,10,24, 8, 5],
    [22,22,21,22,13,16,21, 5,25,13,12, 9,24, 6,22,24,11,21,11,14,12,10,20, 6],
    [13, 8,19,12,19,18,10,21, 5, 9,11, 9,22, 8,12,13, 9,25,19,24,22, 6,19,14],
    [25,16,13, 5,11, 8, 7, 8,25,20,24,20,11, 6,10,10, 6,22,10,10,13,21, 5,19],
    [19,19, 5,11,22,24,18,11, 6,13,24,24,22, 6,22, 5,14, 6,16,11, 6, 8,18,10],
    [24,10, 9,10, 6,15, 7,13,20, 8, 7, 9,24, 9,21, 9,11,19,10, 5,23,20, 5,21],
    [ 6, 9, 9, 5,12,10,16,15,19,18,20,18,16,21,11,12,22,16,21,25, 7,14,16,10],
];

#[rustfmt::skip]
const GAP824_CAPACITY: [i64; 8] = [36, 35, 38, 34, 32, 34, 31, 34];

#[rustfmt::skip]
const GAP1030_PROFIT: [[i64; 30]; 10] = [
    [25,16,17,24,15,24,24,17,23,16,21,18,18,18,18,20,16,15,25,15,16,23,22,18,23,18,19,20,21,19],
    [16,17,19,18,17,23,15,25,25,16,16,23,21,23,25,19,16,18,16,21,24,15,21,19,20,16,18,25,20,22],
    [19,19,15,25,24,25,16,23,15,20,16,19,18,20,15,17,16,17,21,20,18,19,22,20,19,21,18,20,25,17],
    [17,21,21,21,19,20,24,15,21,15,18,23,18,16,16,18,24,16,22,16,22,19,17,17,22,19,21,16,24,17],
    [18,23,23,17,25,21,22,17,20,24,18,25,16,15,16,18,23,17,25,17,17,23,24,23,19,16,16,22,22,19],
    [24,18,20,18,19,16,22,18,19,23,18,23,21,24,22,25,21,18,21,16,21,22,18,22,15,19,16,22,16,17],
    [20,21,15,24,20,19,16,24,23,24,22,20,24,18,24,20,17,23,17,22,18,21,25,17,21,18,24,21,15,25],
    [15,23,19,21,17,16,22,23,16,15,19,21,15,18,18,21,25,15,15,15,20,21,18,19,18,21,25,23,25,21],
    [17,25,16,24,16,22,16,15,15,17,25,17,20,21,16,16,17,17,25,21,18,17,20,19,23,18,17,20,17,17],
    [17,21,23,22,23,25,25,22,24,18,24,22,15,24,15,16,19,22,25,19,24,17,16,17,17,25,19,16,23,22],
];

#[rustfmt::skip]
const GAP1030_RESOURCE: [[i64; 30]; 10] = [
    [ 5,25,21,11,25,10,15,17,10, 9,10,23,13,13,23,14,24,17,16,21,22,23, 7,25,17,17,24,24, 7, 8],
    [25,14,19,21,22,11,19,14,12,22, 9,10, 7,12, 6, 9, 5,23,24,16, 8,15,17,22,20, 6,18,15, 7, 7],
    [12,14,15,25,18,25, 6, 7,10,17,12,10,12,19,10,12,12,10, 7,21, 5, 5,19,21,12, 6,14, 6,19,24],
    [24,11,18,14, 9,13,18,14,11,12, 9,14,12,18, 8,19,24,13, 7,17,22,20,24,15,12,12,20,21, 6,22],
    [15, 9,19, 9,13,19,25,16,14,17, 6, 9,15,12,20,21, 9,17,19,14,23,19,25,22,13,14,14,23,15,23],
    [25,22,12, 6,11,25,15,13,13, 9, 9,13,19,10,18,23,14, 8, 9,19,15,21,10, 5,23,17,22,11,17, 5],
    [20,10,18, 7,12,14,12,18, 8,25,25,14,16,25,23, 5,22,22, 7,24,12,13, 5, 8,12,25,24,19,15,14],
    [15,18,21,17, 7, 5,10,10,25,13,23,10, 7, 7,20,18,21,12,24,10, 7,25,20,13,19,18,16, 7, 9, 6],
    [20,21, 9,22,18, 7, 5,21,15,13, 8,23,21,21,17,11,24,11,12,15,19, 8, 7, 8,18,22,18,12,18,17],
    [14, 6,10,23,12,23,12, 9,20,25,24,23,20,12,25,17,18,20,18,25,17,20,19,12, 5, 6,10, 5, 7,15],
];

#[rustfmt::skip]
const GAP1030_CAPACITY: [i64; 10] =
    [40, 30, 32, 37, 39, 35, 38, 34, 36, 37];
