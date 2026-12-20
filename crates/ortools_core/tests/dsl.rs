//! The model language, from text and rows to a plan.

use ortools_core::dsl::{
    check_replan, current_plan, expand, expand_replan, explain, parse, replan_names, run, Expanded,
    Query, Rows,
};
use ortools_core::solve::{Limits, Solver};
use ortools_core::{mip::Highs, LocalSearch};
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::time::Duration;

/// Tables by the word a query names them with: `sql { shift }` reads `shift`.
#[derive(Default)]
struct Tables {
    rows: HashMap<&'static str, Vec<Map<String, Value>>>,
    asked: Vec<Query>,
}

impl Tables {
    fn with(mut self, name: &'static str, rows: Value) -> Self {
        let rows = rows.as_array().unwrap().iter();
        let rows = rows.map(|r| r.as_object().unwrap().clone()).collect();
        self.rows.insert(name, rows);
        self
    }
}

impl Rows for Tables {
    fn rows(&mut self, query: &Query) -> Result<Vec<Map<String, Value>>, String> {
        self.asked.push(query.clone());
        let word = query.text.split_whitespace().next().unwrap_or_default();
        let found = self.rows.get(word).cloned();
        found.ok_or_else(|| format!("no table {word}"))
    }
}

fn solve_with(source: &str, params: Value, tables: &mut Tables, solver: &dyn Solver) -> Value {
    let expanded = expand(source, &params, tables).unwrap_or_else(|e| panic!("{e}"));
    let limits = Limits {
        time: Some(Duration::from_secs(1)),
        first_feasible: false,
    };
    run(&expanded, solver, &limits, &mut || false).unwrap()
}

fn solve(source: &str, tables: &mut Tables) -> Value {
    solve_with(source, Value::Null, tables, &Highs)
}

const ROSTER: &str = "
model roster(max int) {
  set employee = sql { employee }
  set shift    = sql { shift }
  set can_work = sql { can_work }
  set clash    = sql { clash }

  var works[employee, shift] in can_work: bool
  var unfilled[shift]: bool

  constraint staffed:    for s in shift: exactly_one(e in employee: works[e, s], unfilled[s])
  constraint max_shifts: for e in employee: sum(s in shift: works[e, s]) <= $max
  constraint no_clash:   for e in employee, c in clash: at_most_one(works[e, c.a], works[e, c.b])

  minimize priority 1 gaps:  sum(s in shift: unfilled[s])
  minimize priority 2 wages: sum(e in employee, s in shift: e.rate * s.hours * works[e, s])
}";

/// Ann (20) and Bob (30) can work every shift but 4, which nobody can; shifts 1
/// and 2 clash.
fn hospital() -> Tables {
    let can: Vec<Value> = ["ann", "bob"]
        .iter()
        .flat_map(|e| (1..=3).map(move |s| json!({"employee": e, "shift": s})))
        // Rows outside the sets: helper queries do not repeat every filter.
        .chain([json!({"employee": "carl", "shift": 1})])
        .collect();
    Tables::default()
        .with(
            "employee",
            json!([{"id": "ann", "rate": 20}, {"id": "bob", "rate": 30.5}]),
        )
        .with(
            "shift",
            json!([{"id": 1, "hours": 8}, {"id": 2, "hours": 8}, {"id": 3, "hours": 4},
                   {"id": 4, "hours": 8}]),
        )
        .with("can_work", can.into())
        .with("clash", json!([{"a": 1, "b": 2}, {"a": 2, "b": 9}]))
}

#[test]
fn a_roster_fills_what_it_can_and_then_saves_wages() {
    let max = json!({"max": 2});
    for solver in [&Highs as &dyn Solver, &LocalSearch::default()] {
        let out = solve_with(ROSTER, max.clone(), &mut hospital(), solver);
        assert_eq!(out["plan"]["unfilled"], json!([{"shift": 4}]), "{out}");
        assert_eq!(out["plan"]["works"].as_array().unwrap().len(), 3, "{out}");
        assert_eq!(out["goals"][0]["name"], "gaps");
        assert_eq!(out["goals"][0]["value"], 1.0);
        // Ann takes 3 and one of the clashing pair; Bob the other.
        assert_eq!(out["goals"][1]["value"], 20.0 * 12.0 + 30.5 * 8.0, "{out}");
    }
    // Filling a shift comes first even when it costs more.
    let out = solve_with(ROSTER, json!({"max": 1}), &mut hospital(), &Highs);
    assert_eq!(out["goals"][0]["value"], 2.0, "{out}");
    assert_eq!(out["status"], "OPTIMAL");
}

#[test]
fn explain_says_what_became_of_the_text() {
    let e = expand(ROSTER, &json!({"max": 2}), &mut hospital()).unwrap();
    let out = explain(&e);
    assert_eq!(out["sets"]["can_work"], 7);
    assert_eq!(out["variables"], json!({"works": 6, "unfilled": 4}));
    assert_eq!(out["constraints"]["staffed"], 4);
    assert_eq!(out["constraints"]["no_clash"], 2, "{out}");
    // Carl is no employee, and clash row (2, 9) names a shift that is not there.
    assert_eq!(out["ignored"], json!({"can_work": 1, "works": 2}), "{out}");
    assert_eq!(out["solvers"]["highs"], true);
    assert_eq!(out["solvers"]["local_search"], true);
    assert_eq!(out["impossible"], Value::Null);
}

#[test]
fn numbers_scalars_and_filters() {
    let mut tables = Tables::default()
        .with(
            "job",
            json!([{"id": 1, "team": "a", "size": 3}, {"id": 2, "team": "b", "size": 4},
                   {"id": 3, "team": "a", "size": 5}]),
        )
        .with("team", json!([{"id": "a"}, {"id": "b"}]));
    let source = "
    model load() {
      set job = sql { job } set team = sql { team }
      var take[j in job]: int 0 .. j.size
      var most: real 0 .. 100
      constraint load: for t in team: sum(j in job where j.team = t: take[j]) <= most
      constraint total: sum(j in job: take[j]) = 10 - 2 * (3 - 2) -- 8
      minimize most: most
    }";
    let out = solve(source, &mut tables);
    // Team b has 4 at most, so the other 4 go to team a.
    assert_eq!(out["plan"]["most"], json!([{"value": 4}]), "{out}");
    let taken = out["plan"]["take"].as_array().unwrap();
    assert_eq!(taken.len(), 3, "a number lists every row: {out}");
    assert_eq!(taken[1], json!({"j": 2, "value": 4}), "{out}");
}

#[test]
fn goals_of_one_priority_add_up_by_weight() {
    let source = |weight: &str| {
        format!(
            "model m() {{
               var a: bool  var b: bool
               constraint one: exactly_one(a, b)
               minimize {weight} first: 2 * a
               maximize second: -3 * b
             }}"
        )
    };
    let chosen = |weight| solve(&source(weight), &mut Tables::default())["plan"]["a"].clone();
    assert_eq!(chosen(""), json!([{"value": 1}]));
    assert_eq!(chosen("weight 2"), json!([]));
    assert_eq!(chosen("priority 0 weight 2"), json!([]));
    assert_eq!(chosen("priority 2 weight 9"), json!([{"value": 1}]));
}

#[test]
fn no_plan_names_the_rules_that_clash() {
    let source = "
    model m() {
      set person = sql { person } set seat = sql { seat }
      var sits[person, seat]: bool
      constraint seated:  for p in person: exactly_one(s in seat: sits[p, s])
      constraint one_each: for s in seat: at_most_one(p in person: sits[p, s])
      constraint aisle: sum(p in person, s in seat: sits[p, s]) <= 99
    }";
    let people = json!([{"id": "ann"}, {"id": "bob"}, {"id": "carl"}]);
    let tables = || Tables::default().with("person", people.clone());
    let out = solve(
        source,
        &mut tables().with("seat", json!([{"id": 1}, {"id": 2}])),
    );
    assert_eq!(out["status"], "INFEASIBLE");
    assert_eq!(out["conflict"], json!(["seated", "one_each"]), "{out}");
    assert!(out["plan"].is_null());
    // One rule alone: named with its row.
    let out = solve(source, &mut tables().with("seat", json!([])));
    let reason = out["reason"].as_str().unwrap();
    assert!(
        reason.contains("seated for person ann can never hold"),
        "{out}"
    );
}

#[test]
fn parameters_reach_sql_as_typed_placeholders() {
    let source = "model m(day date, skip uuid[], n int) {
      set s = sql { s WHERE d = $day AND x <> ALL ($skip) AND y = '$day' -- $day
                    AND z = $$ $n $$ AND d < $day; }
      var v[s]: bool
    }";
    let mut tables = Tables::default().with("s", json!([]));
    let params = json!({"day": "2026-01-02", "skip": ["a\"b", null], "n": null});
    expand(source, &params, &mut tables).unwrap();
    let query = &tables.asked[0];
    let text = query.text.split_whitespace().collect::<Vec<_>>().join(" ");
    assert_eq!(
        text,
        "s WHERE d = ($1::text::date) AND x <> ALL (($2::text::uuid[])) AND y = '$day' -- $day \
         AND z = $$ $n $$ AND d < ($3::text::date)"
    );
    let day = Some("2026-01-02".to_string());
    assert_eq!(
        query.args,
        [day.clone(), Some("{\"a\\\"b\",NULL}".into()), day]
    );
    for (params, part) in [
        (
            json!({"day": "2026-01-02", "n": 1}),
            "parameter skip is missing",
        ),
        (json!({"dya": 1}), "no parameter dya"),
        (json!([1]), "must be a JSON object"),
    ] {
        let e = expand(source, &params, &mut tables).err().unwrap();
        assert!(e.to_string().contains(part), "{e}");
    }
}

#[test]
fn mistakes_in_the_text_have_a_place() {
    let body = |line: &str| {
        format!("model m(p int) {{\n  set s = sql {{ s }}\n  var x[s]: bool\n  var n: int 0 .. 9\n  {line}\n}}")
    };
    for (line, place, part) in [
        ("constraint a: sum(i in t: x[i]) <= 1", (5, 26), "no set t"),
        ("constraint a: y <= 1", (5, 17), "y is not a variable"),
        ("constraint a: n < 1", (5, 19), "cannot use <"),
        ("constraint a: x[1, 2] <= 1", (5, 17), "takes 1 index"),
        ("constraint a: exactly_one(n)", (5, 29), "bool variable"),
        ("constraint a: n <= $q", (5, 22), "$q is not a parameter"),
        (
            "constraint a: for i in s: sum(i in s: x[i]) <= 1",
            (5, 33),
            "already names",
        ),
        ("var s: bool", (5, 3), "defined twice"),
        ("maximise g: n", (5, 3), "found maximise"),
        ("minimize g: n ! 2", (5, 17), "unexpected character"),
        (
            "interval r[s]: 5 within 0 .. 9  constraint a: r[1] <= 3",
            (5, 49),
            "r is an interval",
        ),
        (
            "constraint a: start(n) <= 3",
            (5, 23),
            "expected an interval",
        ),
        (
            "constraint a: running(i in s: x[i]) <= 3",
            (5, 33),
            "expected an interval",
        ),
        ("set t = sql { SELECT '}", (5, 15), "no closing }"),
        (
            "constraint a: sum(i in s where i.k <= 1: x[i]) <= 1",
            (5, 38),
            "belong in the sql",
        ),
        ("minimize g: n }  {", (5, 20), "nothing after"),
    ] {
        let e = parse(&body(line)).unwrap_err();
        assert!(e.message.contains(part), "{line}: {e}");
        assert_eq!(e.place, Some(place), "{line}: {e}");
    }
    let deep = format!("minimize g: {}n{}", "(".repeat(5000), ")".repeat(5000));
    assert!(parse(&body(&deep)).unwrap_err().message.contains("deeply"));
    let e = parse("model m() { set s = sql { x } }").map(|p| p.name);
    assert_eq!(e.unwrap(), "m");
}

#[test]
fn mistakes_in_the_data_name_the_row() {
    let expand_one = |line: &str, rows: Value| {
        let source = format!("model m() {{ set s = sql {{ s }} var x[s]: bool {line} }}");
        let tables = Tables::default().with("s", rows);
        expand(&source, &Value::Null, &mut { tables })
            .err()
            .map(|e| e.to_string())
            .unwrap_or_default()
    };
    let goal = "minimize g: sum(i in s: i.cost * x[i])";
    for (line, rows, part) in [
        (
            goal,
            json!([{"id": 7, "cost": null}]),
            "cost of s 7 is null",
        ),
        (
            goal,
            json!([{"id": 7, "cost": "a"}]),
            "cost of s 7 is a, not a number",
        ),
        (goal, json!([{"id": 7}]), "no column cost, only id"),
        (
            goal,
            json!([{"id": 7, "cost": 1}, {"id": 7.0, "cost": 1}]),
            "id 7 appears twice",
        ),
        ("", json!([{"id": null}]), "a row has no id"),
        ("", json!([{"key": 1}]), "needs a column id"),
        (
            "minimize g: sum(i in s, j in s: x[i] * x[j])",
            json!([{"id": 1}]),
            "must be linear",
        ),
        (
            "constraint c: for i in s: 1 / x[i] <= 2",
            json!([{"id": 1}]),
            "divide by a variable",
        ),
    ] {
        let e = expand_one(line, rows);
        assert!(e.contains(part) && e.contains("line 1"), "{line}: {e}");
    }
    let e = expand(
        "model m() { set s = sql { nope } }",
        &Value::Null,
        &mut Tables::default(),
    );
    assert!(e
        .err()
        .unwrap()
        .to_string()
        .contains("set s: no table nope"));
}

/// A model can be solved later from what it was saved as, with the same result.
#[test]
fn a_saved_model_gives_the_same_plan() {
    let e = expand(ROSTER, &json!({"max": 2}), &mut hospital()).unwrap();
    let text = e.save().unwrap().to_string();
    let saved: Value = serde_json::from_str(&text).unwrap();
    let solve = |e: &Expanded| {
        let mut out = run(e, &Highs, &Limits::default(), &mut || false).unwrap();
        out["time_ms"].take();
        out
    };
    assert_eq!(solve(&Expanded::load(saved.clone()).unwrap()), solve(&e));

    // Anybody may have changed it in between.
    for path in [
        "/goals/0/minimize/terms",
        "/model/constraints/0/rule/ExactlyOne",
    ] {
        let mut broken = saved.clone();
        let at = broken
            .pointer_mut(path)
            .unwrap_or_else(|| panic!("{path}: {saved}"));
        match at {
            Value::Object(terms) => drop(terms.insert("999".into(), 1.into())),
            other => other.as_array_mut().unwrap().push(999.into()),
        }
        let e = Expanded::load(broken).err().unwrap().to_string();
        assert!(e.contains("a variable it does not have"), "{e}");
    }
    assert!(Expanded::load(json!({"model": 3})).is_err());
}

/// The models in the design documents are valid, so they can be copied.
#[test]
fn the_documented_models_parse() {
    let documents = [
        include_str!("../../../design/pg_ortools/model.md"),
        include_str!("../../../design/pg_ortools/dsl-examples.md"),
    ];
    let blocks = || documents.iter().flat_map(|d| d.split("```"));
    let mut models = Vec::new();
    for block in blocks().filter(|b| b.starts_with("\nmodel ") && b.contains("var ")) {
        let program = block.split("\n\nreplan ").next().unwrap();
        let name = parse(program)
            .unwrap_or_else(|e| panic!("{e}\n{program}"))
            .name;
        models.push((name, program));
    }
    let names: Vec<&str> = models.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(names, ["roster", "pass", "shift_roster", "staff_plan"]);

    let mut replans = Vec::new();
    for block in blocks().filter(|b| b.contains("\nreplan ") && b.contains("current ")) {
        let replan = &block[block.find("\nreplan ").unwrap()..];
        let (name, model) = replan_names(replan).unwrap();
        let model = models.iter().find(|(n, _)| *n == model).unwrap().1;
        check_replan(replan, model).unwrap_or_else(|e| panic!("{e}\n{replan}"));
        replans.push(name);
    }
    assert_eq!(replans, ["this_week", "live", "sick_leave"]);
}

/// Ann works 1 and 3, Bob 2 and 3's neighbour 5; carl, who left, had 4.
fn published() -> Tables {
    hospital()
        .with(
            "roster",
            json!([{"employee": "ann", "shift": 1}, {"employee": "bob", "shift": 2},
                   {"employee": "ann", "shift": 3}, {"employee": "carl", "shift": 1}]),
        )
        .with(
            "started",
            json!([{"e": "ann", "s": 1}, {"e": "carl", "s": 1}]),
        )
}

fn replan_with(policy: &str, params: Value, mut tables: Tables) -> Value {
    let source = format!("replan now for roster {{ current works = sql {{ roster }} {policy} }}");
    let e = expand_replan(&source, ROSTER, &params, &mut tables).unwrap_or_else(|e| panic!("{e}"));
    let limits = Limits {
        time: Some(Duration::from_secs(1)),
        first_feasible: false,
    };
    run(&e, &Highs, &limits, &mut || false).unwrap()
}

fn actions(out: &Value) -> Vec<String> {
    let changes = out["changes"].as_array().unwrap().iter();
    let text = |c: &Value| {
        let s = |k: &str| c[k].as_str().unwrap_or_default().to_string();
        format!(
            "{} {} {} {}",
            s("action"),
            s("employee"),
            c["shift"],
            s("reason")
        )
    };
    changes.map(|c| text(c).trim_end().to_string()).collect()
}

#[test]
fn a_replan_weighs_changes_against_the_goals() {
    // At most one shift each, so one of Ann's two has to go to nobody.
    let one = json!({"max": 1});
    let out = replan_with("change cost 1000 per works priority 2", one, published());
    let gone = "remove carl 1 no longer in can_work";
    assert_eq!(actions(&out).len(), 2, "{out}");
    assert_eq!(actions(&out)[0], gone);
    assert_eq!(out["goals"][2]["name"], "changes to works");
    assert_eq!(out["goals"][2]["value"], 1000.0);

    // Two each, and the cheaper Ann could take 2 instead of 1: not worth a change.
    let two = json!({"max": 2});
    let keep = replan_with(
        "change cost 1 per works priority 2",
        two.clone(),
        published(),
    );
    assert_eq!(actions(&keep), [gone], "{keep}");
}

#[test]
fn a_frozen_row_stays_and_a_gone_one_does_not_block() {
    // Cheapest by far would be Bob on nothing; the freeze keeps Ann on 1.
    let mut tables = published();
    tables = tables.with(
        "employee",
        json!([{"id": "ann", "rate": 90}, {"id": "bob", "rate": 30.5}]),
    );
    let columns = |t: Tables| {
        t.with(
            "started",
            json!([{"employee": "ann", "shift": 1},
                                                      {"employee": "carl", "shift": 1}]),
        )
    };
    let out = replan_with(
        "freeze works in sql { started }",
        json!({"max": 3}),
        columns(tables),
    );
    assert_eq!(
        actions(&out),
        [
            "remove carl 1 no longer in can_work",
            "remove ann 3",
            "add bob 3"
        ],
        "{out}"
    );
}

#[test]
fn a_limit_on_changes_holds_or_is_named() {
    let dear = |t: Tables| {
        t.with(
            "employee",
            json!([{"id": "ann", "rate": 90}, {"id": "bob", "rate": 1}]),
        )
    };
    let out = replan_with("limit changes <= 2", json!({"max": 3}), dear(published()));
    assert_eq!(actions(&out).len(), 3, "carl's does not count: {out}");
    let none = replan_with("limit changes <= 0", json!({"max": 1}), published());
    assert_eq!(none["status"], "INFEASIBLE");
    assert_eq!(
        none["conflict"],
        json!(["max_shifts", "limit changes"]),
        "{none}"
    );
    assert!(none["changes"].is_null());
}

#[test]
fn the_current_plan_is_equal_whatever_the_order() {
    let source = "replan now for roster { current works = sql { roster } }";
    let read = |t: &mut Tables| current_plan(source, ROSTER, &json!({"max": 1}), t).unwrap();
    let before = read(&mut published());
    let mut shuffled = published();
    shuffled.rows.get_mut("roster").unwrap().reverse();
    assert_eq!(read(&mut shuffled), before);
    shuffled.rows.get_mut("roster").unwrap().pop();
    assert_ne!(read(&mut shuffled), before);
}

#[test]
fn mistakes_in_a_replan_have_a_place() {
    assert_eq!(
        replan_names("replan now for roster {}").unwrap(),
        ("now".into(), "roster".into())
    );
    for (body, part) in [
        ("", "at least one current"),
        ("current work = sql { x }", "no variable work"),
        ("freeze works in sql { x }", "has to be said first"),
        (
            "current works = sql { SELECT $mx }",
            "$mx is not a parameter",
        ),
        (
            "current works = sql { x } change cost 5 works",
            "expected per",
        ),
        ("current works = sql { x } limit changes = 5", "expected <="),
        ("constraint", "expected current, freeze"),
    ] {
        let e = check_replan(&format!("replan now for roster {{ {body} }}"), ROSTER).unwrap_err();
        assert!(e.message.contains(part) && e.place.is_some(), "{body}: {e}");
    }
    let e = check_replan("replan now for other {}", ROSTER).unwrap_err();
    assert!(e.to_string().contains("this replans other, not roster"));
}

/// The kitchen of the design document: its model, word for word, on the rush it
/// describes. Three tables; two cooks at the grill and two at sauté, one fryer,
/// three at the pass; dishes may wait five minutes.
#[cfg(feature = "cpsat")]
mod kitchen {
    use super::*;
    use ortools_core::solvers;

    fn model() -> &'static str {
        let text = include_str!("../../../design/pg_ortools/dsl-examples.md");
        let from = text.find("\nmodel pass").unwrap();
        &text[from..from + text[from..].find("```").unwrap()]
    }

    /// The queries start with SELECT, so tables are found by the name after FROM.
    struct Kitchen(Tables);

    impl Rows for Kitchen {
        fn rows(&mut self, query: &Query) -> Result<Vec<Map<String, Value>>, String> {
            let table = query.text.split("kitchen.").nth(1).unwrap();
            let name = table.split_whitespace().next().unwrap();
            self.0.rows(&Query {
                text: name.to_string(),
                args: Vec::new(),
            })
        }
    }

    fn rush() -> Kitchen {
        // What is cooked where and how long, and the minutes to plate it.
        let dish = |name: &str| match name {
            "steak" => (vec![("grill", 9)], 2),
            "risotto" => (vec![("saute", 17)], 2),
            "burger" => (vec![("grill", BURGER), ("fryer", 5)], 3),
            _ => (vec![], 4),
        };
        let tables = [
            vec!["steak", "salad"],
            vec!["risotto", "burger", "salad"],
            vec!["burger", "steak"],
        ];
        let (mut steps, mut plating, mut follows) = (vec![], vec![], vec![]);
        for (party, dishes) in tables.iter().enumerate() {
            for (n, name) in dishes.iter().enumerate() {
                let (cooking, minutes) = dish(name);
                let id = format!("{party}/{n} {name}");
                let mut step = |id: &str, station: &str, minutes: i64| {
                    steps.push(
                        json!({"id": id, "station": station, "minutes": minutes, "earliest": 0}),
                    );
                };
                step(&id, "pass", minutes);
                plating.push(json!({"step": id, "party": party}));
                for (station, minutes) in cooking {
                    let cook = format!("{id} at {station}");
                    step(&cook, station, minutes);
                    follows.push(json!({"cook": cook, "plate": id}));
                }
            }
        }
        let stations = [("grill", 2), ("saute", 2), ("fryer", 1), ("pass", 3)];
        let stations = stations.map(|(id, cooks)| json!({"id": id, "cooks": cooks}));
        Kitchen(
            Tables::default()
                .with("fired_table", json!([{"id": 0}, {"id": 1}, {"id": 2}]))
                .with("station", stations.to_vec().into())
                .with("step", steps.into())
                .with("final_step", plating.into())
                .with("cook_before_plate", follows.into())
                .with(
                    "fire_order",
                    json!([{"first": 0, "next": 1}, {"first": 1, "next": 2}]),
                ),
        )
    }

    const BURGER: i64 = 7;

    fn cook(e: &ortools_core::dsl::Expanded) -> Value {
        let solver = solvers::by_name("auto", &e.model, usize::MAX).unwrap();
        let limits = Limits {
            time: Some(Duration::from_secs(20)),
            first_feasible: false,
        };
        let out = run(e, &*solver, &limits, &mut || false).unwrap();
        assert_eq!(
            (&out["solver"], &out["status"]),
            (&json!("pumpkin"), &json!("OPTIMAL"))
        );
        out
    }

    #[test]
    fn serves_as_soon_as_possible_and_then_as_fresh_as_possible() {
        let e = expand(model(), &json!({"hold": 5}), &mut rush()).unwrap();
        let out = cook(&e);
        let served = out["plan"]["served"].as_array().unwrap().iter();
        let served: Vec<i64> = served.map(|r| r["value"].as_i64().unwrap()).collect();
        assert_eq!(served, [11, 19, 19], "{out}");
        assert_eq!(out["goals"][1]["value"], 10.0, "minutes of waiting: {out}");
        let first = &out["plan"]["run"][0];
        let minutes = first["end"].as_i64().unwrap() - first["start"].as_i64().unwrap();
        assert_eq!(minutes, 2, "{first}");
    }

    #[test]
    fn explains_why_only_one_solver_will_do() {
        let e = expand(model(), &json!({"hold": 5}), &mut rush()).unwrap();
        let out = explain(&e);
        assert_eq!(out["constraints"]["cooks"], 3, "sauté is never full: {out}");
        let highs = out["solvers"]["highs"].as_str().unwrap();
        assert!(highs.contains("cooks for station"), "{out}");
        assert_eq!(out["solvers"]["pumpkin"], true);
    }

    /// Six minutes in, the first steak turns out to need three minutes more.
    #[test]
    fn a_late_step_moves_only_what_it_must() {
        let before = expand(model(), &json!({"hold": 5}), &mut rush()).unwrap();
        let before = cook(&before);
        let mut kitchen = rush();
        let steps = kitchen.0.rows.get_mut("step").unwrap();
        for s in steps.iter_mut() {
            if s["id"] == "0/0 steak at grill" {
                s["minutes"] = 12.into();
            }
        }
        let planned = before["plan"]["run"].as_array().unwrap().iter();
        let planned: Vec<Value> = planned
            .map(|r| json!({"step": r["s"], "start": r["start"]}))
            .collect();
        let started = planned.iter().filter(|r| r["start"].as_i64() < Some(6));
        let started: Vec<Value> = started.cloned().collect();
        let frozen = started.len();
        kitchen.0 = kitchen
            .0
            .with("plan", planned.into())
            .with("started", started.into());
        let policy = "replan live for pass {
            current run = sql { SELECT step, start FROM kitchen.plan }
            freeze run in sql { SELECT step FROM kitchen.started }
            change cost 1 per minute of run priority 3
        }";
        let params = json!({"hold": 5});
        let e = expand_replan(policy, model(), &params, &mut kitchen).unwrap();
        let out = cook(&e);
        let changes = out["changes"].as_array().unwrap();
        assert!(changes.iter().all(|c| c["action"] == "move"), "{out}");
        assert!(
            changes.iter().all(|c| c["from"].as_i64() >= Some(6)),
            "{out}"
        );
        assert!(!changes.is_empty() && changes.len() <= 12 - frozen, "{out}");
        let moved = |c: &Value| (c["to"].as_i64().unwrap() - c["from"].as_i64().unwrap()).abs();
        let total: i64 = changes.iter().map(moved).sum();
        assert_eq!(out["goals"][2]["value"], total as f64, "{out}");
    }
}
