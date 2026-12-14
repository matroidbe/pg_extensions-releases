//! What a tree is made of: its distinct uncertain inputs, how many places
//! hold each, and how many independent draws per run they get.
//!
//! Identity is explicit (`shared`, `correlate`). `inputs` shows where an input
//! is written more than once without it.

use crate::dist::{Dist, DistParams, DistType};
use serde_json::Value;
use std::collections::HashMap;

/// One distinct uncertain input of a tree
#[derive(Debug, Clone, PartialEq)]
pub struct Input {
    /// Constructor name: `normal`, `pert`, `lognormal`, …
    pub kind: String,
    /// The constructor's parameters, e.g. `{"mu": 100.0, "sigma": 10.0}`
    pub params: Value,
    /// Id of the nearest enclosing `shared`
    pub shared_id: Option<String>,
    /// `group[i]` (1-based) for an element of a `correlate` group
    pub correlated: Option<String>,
    /// Places of the tree that hold this input
    pub uses: usize,
    /// Independent draws per run: `uses`, or 1 when shared or correlated
    pub draws: usize,
}

/// The distinct uncertain inputs of `dist` (literals left out), most draws
/// per run first. Walks the tree without recursion, so wide totals are fine.
pub fn inputs(dist: &Dist) -> Vec<Input> {
    let mut rows: Vec<Input> = Vec::new();
    let mut index: HashMap<(String, String, Option<String>, Option<String>), usize> =
        HashMap::new();
    let mut stack: Vec<(&Dist, Option<&str>)> = vec![(dist, None)];

    while let Some((d, shared_id)) = stack.pop() {
        let (leaf, correlated) = match &d.params {
            DistParams::Shared { id, dist } => {
                stack.push((dist, Some(id.as_str())));
                continue;
            }
            DistParams::Correlated {
                group,
                index,
                marginal,
                ..
            } => (marginal.as_ref(), Some(format!("{group}[{}]", index + 1))),
            DistParams::BinaryOp { left, right } => {
                stack.push((left, shared_id));
                stack.push((right, shared_id));
                continue;
            }
            DistParams::ScalarOp { dist, .. } => {
                stack.push((dist, shared_id));
                continue;
            }
            DistParams::UnaryOp { operand } => {
                stack.push((operand, shared_id));
                continue;
            }
            DistParams::Conditional {
                test,
                then_dist,
                else_dist,
                ..
            } => {
                stack.push((test, shared_id));
                stack.push((then_dist, shared_id));
                stack.push((else_dist, shared_id));
                continue;
            }
            DistParams::ProbBranch {
                then_dist,
                else_dist,
                ..
            } => {
                stack.push((then_dist, shared_id));
                stack.push((else_dist, shared_id));
                continue;
            }
            DistParams::Terms { terms } => {
                stack.extend(terms.iter().map(|t| (t, shared_id)));
                continue;
            }
            _ => (d, None),
        };
        let Some(kind) = kind_name(&leaf.dist_type) else {
            continue; // a literal: certain, not an input
        };
        let params = match serde_json::to_value(&leaf.params) {
            // Externally tagged: {"Normal": {...}} → {...}
            Ok(Value::Object(m)) => m.into_iter().next().map(|(_, v)| v).unwrap_or(Value::Null),
            _ => Value::Null,
        };
        let one_draw = shared_id.is_some() || correlated.is_some();
        let key = (
            kind.to_string(),
            params.to_string(),
            shared_id.map(str::to_string),
            correlated.clone(),
        );
        match index.get(&key) {
            Some(&i) => {
                rows[i].uses += 1;
                if !one_draw {
                    rows[i].draws += 1;
                }
            }
            None => {
                index.insert(key, rows.len());
                rows.push(Input {
                    kind: kind.to_string(),
                    params,
                    shared_id: shared_id.map(str::to_string),
                    correlated,
                    uses: 1,
                    draws: 1,
                });
            }
        }
    }
    rows.sort_by(|a, b| b.draws.cmp(&a.draws).then(b.uses.cmp(&a.uses)));
    rows
}

/// SQL constructor name of a parametric distribution; None for a literal
/// and for operation nodes
fn kind_name(t: &DistType) -> Option<&'static str> {
    Some(match t {
        DistType::Normal => "normal",
        DistType::Uniform => "uniform",
        DistType::Triangular => "triangular",
        DistType::Beta => "beta",
        DistType::LogNormal => "lognormal",
        DistType::Pert => "pert",
        DistType::Poisson => "poisson",
        DistType::Exponential => "exponential",
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::constructors::*;
    use crate::copula::correlate;
    use crate::ops::{dist_mul, dist_sub, shared, sum_of};
    use serde_json::json;

    /// profit = units * price - units * cost
    fn profit(units: Dist) -> Dist {
        dist_sub(
            dist_mul(units.clone(), normal(20.0, 2.0).unwrap()),
            dist_mul(units, normal(12.0, 1.0).unwrap()),
        )
    }

    fn find<'a>(rows: &'a [Input], params: &Value) -> &'a Input {
        rows.iter()
            .find(|r| &r.params == params)
            .unwrap_or_else(|| panic!("no input {params} in {rows:?}"))
    }

    #[test]
    fn test_an_input_written_twice_is_two_draws() {
        let rows = inputs(&profit(poisson(1000.0).unwrap()));
        assert_eq!(rows.len(), 3);
        let units = &rows[0];
        assert_eq!(units.kind, "poisson");
        assert_eq!(units.params, json!({"lambda": 1000.0}));
        assert_eq!((units.uses, units.draws), (2, 2));
        assert_eq!(units.shared_id, None);
        let price = find(&rows, &json!({"mu": 20.0, "sigma": 2.0}));
        assert_eq!(
            (price.kind.as_str(), price.uses, price.draws),
            ("normal", 1, 1)
        );
    }

    #[test]
    fn test_a_shared_input_is_one_draw() {
        let rows = inputs(&profit(shared("units", poisson(1000.0).unwrap())));
        let units = find(&rows, &json!({"lambda": 1000.0}));
        assert_eq!((units.uses, units.draws), (2, 1));
        assert_eq!(units.shared_id.as_deref(), Some("units"));
        assert!(rows.iter().all(|r| r.draws == 1), "{rows:?}");
    }

    #[test]
    fn test_inputs_under_a_shared_expression_take_its_id() {
        let x = shared(
            "x",
            dist_sub(normal(0.0, 1.0).unwrap(), uniform(0.0, 1.0).unwrap()),
        );
        let rows = inputs(&dist_mul(x.clone(), x));
        assert_eq!(rows.len(), 2);
        for r in &rows {
            assert_eq!(r.shared_id.as_deref(), Some("x"));
            assert_eq!((r.uses, r.draws), (2, 1));
        }
    }

    #[test]
    fn test_same_parameters_under_different_ids_are_different_inputs() {
        let a = shared("a", normal(0.0, 1.0).unwrap());
        let b = shared("b", normal(0.0, 1.0).unwrap());
        let rows = inputs(&dist_sub(a, b));
        assert_eq!(rows.len(), 2);
        let mut ids: Vec<_> = rows.iter().map(|r| r.shared_id.clone().unwrap()).collect();
        ids.sort();
        assert_eq!(ids, ["a", "b"]);
    }

    #[test]
    fn test_literals_are_not_inputs() {
        assert!(inputs(&literal(5.0)).is_empty());
        let rows = inputs(&dist_mul(literal(5.0), exponential(2.0).unwrap()));
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].kind, "exponential");
    }

    #[test]
    fn test_correlated_elements_are_one_draw_each() {
        let c = correlate(
            "demand",
            vec![
                lognormal(0.0, 0.5).unwrap(),
                pert(0.0, 2.0, 10.0, 4.0).unwrap(),
            ],
            &[1.0, 0.5, 0.5, 1.0],
        )
        .unwrap();
        let tree = dist_sub(dist_mul(c[0].clone(), c[1].clone()), c[0].clone());
        let rows = inputs(&tree);
        assert_eq!(rows.len(), 2);
        let first = find(&rows, &json!({"mu": 0.0, "sigma": 0.5}));
        assert_eq!(first.kind, "lognormal");
        assert_eq!(first.correlated.as_deref(), Some("demand[1]"));
        assert_eq!((first.uses, first.draws), (2, 1));
        let second = find(
            &rows,
            &json!({"min": 0.0, "mode": 2.0, "max": 10.0, "lambda": 4.0}),
        );
        assert_eq!(second.correlated.as_deref(), Some("demand[2]"));
    }

    #[test]
    fn test_rows_most_draws_first() {
        let tree = sum_of(vec![
            uniform(0.0, 1.0).unwrap(),
            normal(5.0, 1.0).unwrap(),
            normal(5.0, 1.0).unwrap(),
            normal(5.0, 1.0).unwrap(),
            triangular(0.0, 1.0, 2.0).unwrap(),
            triangular(0.0, 1.0, 2.0).unwrap(),
        ]);
        let draws: Vec<_> = inputs(&tree).iter().map(|r| r.draws).collect();
        assert_eq!(draws, [3, 2, 1]);
    }

    #[test]
    fn test_a_wide_total_is_one_row() {
        let tree = sum_of(
            (0..100_000)
                .map(|_| beta(2.0, 3.0, 0.0, 1.0).unwrap())
                .collect(),
        );
        let rows = inputs(&tree);
        assert_eq!(rows.len(), 1);
        assert_eq!((rows[0].uses, rows[0].draws), (100_000, 100_000));
    }
}
