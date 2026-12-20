//! Textbook problems with a published best answer, written in the model language.
//! The models are read from design/pg_ortools/known-problems.md.
//!
//! The solver that `auto` picks must prove the published answer. Every other solver
//! that takes the model may find something worse, but never claim something better.
#![cfg(feature = "cpsat")]

use ortools_core::dsl::{expand, run, Expanded, Query, Rows};
use ortools_core::model::Direction;
use ortools_core::solve::{Limits, Solver};
use ortools_core::solvers;
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::time::Duration;

/// Tables by the name after FROM.
#[derive(Default)]
struct Tables(HashMap<&'static str, Vec<Value>>);

impl Tables {
    fn with(mut self, name: &'static str, rows: impl IntoIterator<Item = Value>) -> Self {
        self.0.insert(name, rows.into_iter().collect());
        self
    }

    fn ids(self, name: &'static str, ids: std::ops::Range<usize>) -> Self {
        self.with(name, ids.map(|id| json!({ "id": id })))
    }
}

impl Rows for Tables {
    fn rows(&mut self, query: &Query) -> Result<Vec<Map<String, Value>>, String> {
        let table = query.text.split(" FROM ").nth(1).unwrap().trim();
        let rows = self.0.get(table).ok_or(format!("no table {table}"))?;
        Ok(rows
            .iter()
            .map(|r| r.as_object().unwrap().clone())
            .collect())
    }
}

fn fill(name: &str, params: Value, mut tables: Tables) -> Expanded {
    let page = include_str!("../../../design/pg_ortools/known-problems.md");
    let from = page.find(&format!("\nmodel {name}(")).unwrap();
    let source = page[from..].split("```").next().unwrap();
    expand(source, &params, &mut tables).unwrap_or_else(|e| panic!("{name}: {e}"))
}

fn attempt(e: &Expanded, solver: &dyn Solver, seconds: u64) -> Value {
    let limits = Limits {
        time: Some(Duration::from_secs(seconds)),
        first_feasible: false,
    };
    run(e, solver, &limits, &mut || false).unwrap()
}

/// Solves with `auto`, holds every solver to the published answer, returns the plan.
fn check(name: &str, e: &Expanded, best: f64) -> Value {
    let near = 1e-6 * best.abs().max(1.0);
    let auto = solvers::by_name("auto", &e.model, usize::MAX).unwrap();
    let out = attempt(e, &*auto, 60);
    println!(
        "{name}: {} {} {}",
        out["solver"], out["status"], out["time_ms"]
    );
    assert_eq!(out["status"], "OPTIMAL", "{name}: {out}");
    let reached = out["goals"][0]["value"].as_f64().unwrap();
    assert!(
        (reached - best).abs() <= near,
        "{name}: {reached}, not {best}"
    );

    let maximise = e.named_goals[0].direction == Direction::Maximize;
    for (other, solver) in solvers::all() {
        if json!(other) == out["solver"] || solver.supports(&e.model).is_err() {
            continue;
        }
        let out = attempt(e, &*solver, 2);
        let found = out["goals"][0]["value"].as_f64();
        println!("{name}: {other} {} {found:?}", out["status"]);
        assert_ne!(out["status"], "INFEASIBLE", "{name}, {other}");
        let Some(found) = found else { continue };
        let better = if maximise { found - best } else { best - found };
        assert!(better <= near, "{name}, {other}: {found} beats {best}");
        if out["status"] == "OPTIMAL" {
            assert!((found - best).abs() <= near, "{name}, {other}: {found}");
        }
    }
    out["plan"].clone()
}

/// The numbers in a data file, in order.
fn numbers(text: &str) -> impl Iterator<Item = f64> + '_ {
    text.split_whitespace().map(|n| n.parse().unwrap())
}

#[test]
fn knapsack() {
    let mut n = numbers(include_str!("data/mknap1.txt"));
    let mut next = || n.next().unwrap();
    for _ in 0..next() as usize {
        let (items, resources, best) = (next() as usize, next() as usize, next());
        let item: Vec<Value> = (0..items)
            .map(|i| json!({"id": i, "value": next()}))
            .collect();
        let mut needs = Vec::new();
        for r in 0..resources {
            for i in 0..items {
                needs.push(json!({"item": i, "resource": r, "amount": next()}));
            }
        }
        let resource: Vec<Value> = (0..resources)
            .map(|r| json!({"id": r, "available": next()}))
            .collect();
        let tables = Tables::default()
            .with("item", item)
            .with("resource", resource)
            .with("needs", needs);
        check("knapsack", &fill("knapsack", Value::Null, tables), best);
    }
}

#[test]
fn transport() {
    let miles = [
        (
            "seattle",
            [("new-york", 2.5), ("chicago", 1.7), ("topeka", 1.8)],
        ),
        (
            "san-diego",
            [("new-york", 2.5), ("chicago", 1.8), ("topeka", 1.4)],
        ),
    ];
    let route = miles.iter().flat_map(|(plant, to)| {
        // 90 dollars per case per thousand miles, in thousands.
        to.iter()
            .map(move |(m, d)| json!({"plant": plant, "market": m, "cost": 0.09 * d}))
    });
    let tables = Tables::default()
        .with(
            "plant",
            [
                json!({"id": "seattle", "capacity": 350}),
                json!({"id": "san-diego", "capacity": 600}),
            ],
        )
        .with(
            "market",
            [
                json!({"id": "new-york", "demand": 325}),
                json!({"id": "chicago", "demand": 300}),
                json!({"id": "topeka", "demand": 275}),
            ],
        )
        .with("route", route);
    check(
        "transport",
        &fill("transport", Value::Null, tables),
        153.675,
    );
}

#[test]
fn capacity_assignment() {
    let mut n = numbers(include_str!("data/gap.txt")).peekable();
    while n.peek().is_some() {
        let mut next = || n.next().unwrap();
        let (agents, jobs, best) = (next() as usize, next() as usize, next());
        let mut table = || -> Vec<f64> { (0..agents * jobs).map(|_| next()).collect() };
        let (profit, takes) = (table(), table());
        let choice = (0..agents * jobs).map(
            |k| json!({"agent": k / jobs, "job": k % jobs, "takes": takes[k], "profit": profit[k]}),
        );
        let agent: Vec<Value> = (0..agents)
            .map(|a| json!({"id": a, "capacity": next()}))
            .collect();
        let tables = Tables::default()
            .with("agent", agent)
            .ids("job", 0..jobs)
            .with("choice", choice);
        let name = "capacity_assignment";
        check(name, &fill(name, Value::Null, tables), best);
    }
}

#[test]
fn warehouses() {
    let mut n = numbers(include_str!("data/cap71.txt"));
    let mut next = || n.next().unwrap();
    let (warehouses, customers) = (next() as usize, next() as usize);
    let warehouse: Vec<Value> = (0..warehouses)
        .map(|w| json!({"id": w, "capacity": next(), "fixed_cost": next()}))
        .collect();
    let (mut customer, mut route) = (Vec::new(), Vec::new());
    for c in 0..customers {
        customer.push(json!({"id": c, "demand": next()}));
        for w in 0..warehouses {
            route.push(json!({"warehouse": w, "customer": c, "cost": next()}));
        }
    }
    let tables = Tables::default()
        .with("warehouse", warehouse)
        .with("customer", customer)
        .with("route", route);
    check(
        "warehouses",
        &fill("warehouses", Value::Null, tables),
        932_615.75,
    );
}

#[test]
fn colouring() {
    let ends: Vec<f64> = numbers(include_str!("data/myciel3.txt")).collect();
    let edge = ends.chunks(2).map(|e| json!({"a": e[0], "b": e[1]}));
    let tables = Tables::default()
        .ids("node", 1..12)
        .ids("colour", 0..6)
        .with("edge", edge);
    check("colouring", &fill("colouring", Value::Null, tables), 4.0);
}

#[test]
fn queens() {
    const N: usize = 8;
    let on_line = (0..N * N).flat_map(|s| {
        let (row, column) = (s / N, s % N);
        let lines = [row, N + column, 2 * N + row + column, 5 * N + row - column];
        lines.map(|l| json!({"line": l, "square": s}))
    });
    let tables = Tables::default()
        .ids("square", 0..N * N)
        .ids("line", 0..6 * N)
        .with("on_line", on_line);
    check("queens", &fill("queens", Value::Null, tables), N as f64);
}

#[test]
fn sudoku() {
    const PUZZLE: &str = "530070000600195000098000060800060003400803001\
                          700020006060000280000419005000080079";
    const SOLUTION: &str = "534678912672195348198342567859761423426853791\
                            713924856961537284287419635345286179";
    let in_unit = (0..81).flat_map(|c| {
        let (row, column) = (c / 9, c % 9);
        let units = [row, 9 + column, 18 + row / 3 * 3 + column / 3];
        units.map(|u| json!({"unit": u, "cell": c}))
    });
    let given = PUZZLE.bytes().enumerate().filter(|(_, d)| *d != b'0');
    let given = given.map(|(c, d)| json!({"cell": c, "digit": d - b'0'}));
    let tables = Tables::default()
        .ids("cell", 0..81)
        .ids("digit", 1..10)
        .ids("unit", 0..27)
        .with("in_unit", in_unit)
        .with("given", given);
    let e = fill("sudoku", Value::Null, tables);
    for (name, solver) in solvers::all() {
        let out = attempt(&e, &*solver, 20);
        println!("sudoku: {name} {} {}", out["status"], out["time_ms"]);
        if name == "local_search" {
            assert_ne!(out["status"], "INFEASIBLE");
            continue;
        }
        let mut cells = [0; 81];
        for row in out["plan"]["put"].as_array().unwrap() {
            cells[row["cell"].as_u64().unwrap() as usize] = row["digit"].as_u64().unwrap();
        }
        let found: String = cells.iter().map(u64::to_string).collect();
        assert_eq!(found, SOLUTION, "{name}");
    }
}

#[test]
fn round_trip() {
    let mut n = numbers(include_str!("data/gr17.txt"));
    let (mut road, mut later) = (Vec::new(), Vec::new());
    for a in 0..17 {
        for b in 0..=a {
            let distance = n.next().unwrap();
            for (a, b) in [(a, b), (b, a)] {
                if a != b {
                    road.push(json!({"a": a, "b": b, "distance": distance}));
                }
                if a != b && a != 0 && b != 0 {
                    later.push(json!({"a": a, "b": b}));
                }
            }
        }
    }
    let tables = Tables::default()
        .ids("city", 0..17)
        .with("road", road)
        .with("later", later);
    let e = fill("round_trip", json!({"cities": 17}), tables);
    let plan = check("round_trip", &e, 2085.0);

    // One trip through all the cities, not several small ones.
    let drive = plan["drive"].as_array().unwrap();
    let next = |city: &Value| drive.iter().find(|r| r["a"] == *city).unwrap()["b"].clone();
    let (mut at, mut visited) = (next(&json!(0)), 1);
    while at != 0 {
        at = next(&at);
        visited += 1;
    }
    assert_eq!(visited, 17);
}

#[test]
fn job_shop() {
    // Per job: machine and minutes of each step, in order.
    const JOBS: [[usize; 12]; 6] = [
        [2, 1, 0, 3, 1, 6, 3, 7, 5, 3, 4, 6],
        [1, 8, 2, 5, 4, 10, 5, 10, 0, 10, 3, 4],
        [2, 5, 3, 4, 5, 8, 0, 9, 1, 1, 4, 7],
        [1, 5, 0, 5, 2, 5, 3, 3, 4, 8, 5, 9],
        [2, 9, 1, 3, 4, 5, 5, 4, 0, 3, 3, 1],
        [1, 3, 3, 3, 5, 9, 0, 10, 4, 4, 2, 1],
    ];
    let (mut step, mut follows) = (Vec::new(), Vec::new());
    for (j, job) in JOBS.iter().enumerate() {
        for (k, s) in job.chunks(2).enumerate() {
            let id = 6 * j + k;
            step.push(json!({"id": id, "machine": s[0], "minutes": s[1]}));
            if k > 0 {
                follows.push(json!({"first": id - 1, "next": id}));
            }
        }
    }
    let tables = Tables::default()
        .ids("machine", 0..6)
        .with("step", step)
        .with("follows", follows);
    let e = fill("job_shop", json!({"horizon": 200}), tables);
    check("job_shop", &e, 55.0);
}

#[test]
fn project() {
    let text = include_str!("data/j301_1.sm");
    // The rows of numbers under a heading of the PSPLIB file.
    let section = |heading: &str| -> Vec<Vec<u64>> {
        let after = text.split(heading).nth(1).unwrap();
        let lines = after.split("\n****").next().unwrap().lines();
        let row = |l: &str| l.split_whitespace().map(|n| n.parse().ok()).collect();
        lines
            .filter_map(row)
            .filter(|r: &Vec<u64>| !r.is_empty())
            .collect()
    };
    let follows = section("PRECEDENCE RELATIONS:").into_iter().flat_map(|r| {
        let next = r[3..].to_vec();
        next.into_iter()
            .map(move |n| json!({"first": r[0], "next": n}))
    });
    let (mut task, mut needs) = (Vec::new(), Vec::new());
    for r in section("REQUESTS/DURATIONS:") {
        task.push(json!({"id": r[0], "days": r[2]}));
        for (crew, people) in r[3..].iter().enumerate().filter(|(_, n)| **n > 0) {
            needs.push(json!({"task": r[0], "crew": crew, "people": people}));
        }
    }
    assert_eq!((task.len(), needs.len()), (32, 30));
    let crew = section("RESOURCEAVAILABILITIES:").remove(0);
    let crew = crew.iter().enumerate();
    let tables = Tables::default()
        .with("task", task)
        .with("needs", needs)
        .with("follows", follows)
        .with("crew", crew.map(|(id, n)| json!({"id": id, "people": n})));
    let e = fill("project", json!({"horizon": 158}), tables);
    check("project", &e, 43.0);
}
