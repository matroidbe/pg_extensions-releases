//! The typed constraints of a stored problem, as ordinary rules of a [`Model`].
//!
//! A typed constraint speaks about the variables named `x_<item>_<slot>`: 1 when
//! that item takes that slot. `assignment` says which side gets exactly one
//! partner (each item by default), and is implied by any other typed constraint.

use crate::error::OrtoolsCoreError;
use crate::model::{Cmp, LinExpr, Model, Rule, VarId};
use serde::Deserialize;
use serde_json::Value;
use std::collections::{BTreeMap, HashSet};

/// Every type `add_typed_constraint` takes.
const TYPES: [&str; 8] = [
    "capacity",
    "group_balance",
    "no_overlap",
    "skill_match",
    "minimize_field",
    "minimize_cost",
    "pin_current",
    "assignment",
];

pub fn is_valid_constraint_type(name: &str) -> bool {
    TYPES.contains(&name)
}

#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Each {
    Item,
    Slot,
}

/// One typed constraint. Configs are in the caller's terms: an item is `i` and a
/// slot `j` in `x_i_j`, whichever side gets exactly one partner.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Typed {
    Assignment {
        each: Each,
    },
    /// At most `limit` assignments on the side that can have several.
    Capacity {
        limit: u32,
    },
    /// Every slot gets `count_per_target` items of each group; `groups[item]`.
    GroupBalance {
        groups: Vec<String>,
        count_per_target: u32,
    },
    /// `overlap_pairs[item]`: pairs of slots the item cannot both take.
    NoOverlap {
        overlap_pairs: Vec<Vec<(usize, usize)>>,
    },
    /// `feasible[item][slot]`.
    SkillMatch {
        feasible: Vec<Vec<bool>>,
    },
    /// `weight · costs[item]` per assignment.
    MinimizeField {
        costs: Vec<f64>,
        weight: f64,
    },
    /// `weight · item_costs[item] · slot_costs[slot]` per assignment.
    MinimizeCost {
        item_costs: Vec<f64>,
        slot_costs: Vec<f64>,
        weight: f64,
    },
    /// `weight` for each change. `current` has one entry per side that gets
    /// exactly one partner: the partner it has now, or null.
    PinCurrent {
        current: Vec<Option<usize>>,
        weight: f64,
    },
}

fn invalid(message: String) -> OrtoolsCoreError {
    OrtoolsCoreError::InvalidConstraint(message)
}

fn parse(name: &str, config: &Value) -> Result<Typed, OrtoolsCoreError> {
    let error = |e: String| {
        invalid(format!(
            "typed constraint {name}: config {config} does not parse: {e}"
        ))
    };
    let mut tagged = config.clone();
    tagged
        .as_object_mut()
        .ok_or_else(|| error("expected an object".into()))?
        .insert("type".into(), name.into());
    serde_json::from_value(tagged).map_err(|e| error(e.to_string()))
}

/// The assignment variables of a problem, by item and slot.
struct Grid {
    by_pair: BTreeMap<(usize, usize), VarId>,
    items: usize,
    slots: usize,
}

impl Grid {
    fn of(model: &Model) -> Result<Self, OrtoolsCoreError> {
        let mut by_pair = BTreeMap::new();
        for v in model.vars() {
            if let (Some(pair), Some(id)) = (pair(&v.name), model.var(&v.name)) {
                by_pair.insert(pair, id);
            }
        }
        let size = |side: fn(&(usize, usize)) -> usize| by_pair.keys().map(side).max();
        match (size(|p| p.0), size(|p| p.1)) {
            (Some(i), Some(j)) => Ok(Grid {
                items: i + 1,
                slots: j + 1,
                by_pair,
            }),
            _ => Err(OrtoolsCoreError::InvalidParameter(
                "No assignment variables (x_i_j pattern) found".to_string(),
            )),
        }
    }

    /// The variables of item `i`, and of slot `j`. A pair without a variable
    /// cannot be assigned.
    fn lines(&self, side: fn(&(usize, usize)) -> usize, n: usize) -> Vec<Vec<VarId>> {
        let mut lines = vec![Vec::new(); n];
        for (pair, &v) in &self.by_pair {
            lines[side(pair)].push(v);
        }
        lines
    }

    fn weighted(&self, weight: impl Fn(usize, usize) -> f64) -> LinExpr {
        let mut sum = LinExpr::default();
        for (&(i, j), &v) in &self.by_pair {
            sum.add_scaled(&LinExpr::term(v, weight(i, j)), 1.0);
        }
        sum
    }
}

/// `x_3_7` is item 3, slot 7.
fn pair(name: &str) -> Option<(usize, usize)> {
    let (i, j) = name.strip_prefix("x_")?.split_once('_')?;
    Some((i.parse().ok()?, j.parse().ok()?))
}

/// Add typed constraints to `model`. Returns what they ask to minimise, if
/// anything. A config that does not parse, or whose shape does not match the
/// variables, is an error: skipping it would be ignoring a rule.
pub(crate) fn lower(
    model: &mut Model,
    typed: &[(String, Value)],
) -> Result<Option<LinExpr>, OrtoolsCoreError> {
    if typed.is_empty() {
        return Ok(None);
    }
    let rules = typed
        .iter()
        .map(|(name, config)| parse(name, config))
        .collect::<Result<Vec<_>, _>>()?;
    let grid = Grid::of(model)?;
    let (items, slots) = (grid.items, grid.slots);
    let each = rules
        .iter()
        .rev()
        .find_map(|r| match r {
            Typed::Assignment { each } => Some(*each),
            _ => None,
        })
        .unwrap_or(Each::Item);
    let (per_item, per_slot) = (grid.lines(|p| p.0, items), grid.lines(|p| p.1, slots));
    let shape = |what: &str, holds: bool| {
        if holds {
            return Ok(());
        }
        Err(invalid(format!(
            "{what} does not match the {items} items and {slots} slots of the variables"
        )))
    };

    let (word, single, several, other) = match each {
        Each::Item => ("item", &per_item, &per_slot, "slot"),
        Each::Slot => ("slot", &per_slot, &per_item, "item"),
    };
    for (n, line) in single.iter().enumerate() {
        model.add_constraint(
            format!("assignment for {word} {n}"),
            Rule::ExactlyOne(line.clone()),
        );
    }

    let mut cost: Option<LinExpr> = None;
    let mut minimise = |term: LinExpr, weight: f64| {
        cost.get_or_insert_with(LinExpr::default)
            .add_scaled(&term, weight);
    };
    for rule in rules {
        match rule {
            Typed::Assignment { .. } => {}
            Typed::Capacity { limit } => {
                for (n, line) in several.iter().enumerate() {
                    let rule = count(line, Cmp::Le, limit);
                    model.add_constraint(format!("capacity for {other} {n}"), rule);
                }
            }
            Typed::GroupBalance {
                groups,
                count_per_target,
            } => {
                if each == Each::Slot {
                    return Err(invalid(
                        "group_balance is not supported with assignment each: slot (every slot \
                         holds exactly one item)"
                            .into(),
                    ));
                }
                shape("group_balance: groups", groups.len() == items)?;
                let mut members: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
                for (i, group) in groups.iter().enumerate() {
                    members.entry(group).or_default().push(i);
                }
                for j in 0..slots {
                    for (group, of) in &members {
                        let line: Vec<VarId> = of
                            .iter()
                            .filter_map(|&i| grid.by_pair.get(&(i, j)).copied())
                            .collect();
                        let rule = count(&line, Cmp::Eq, count_per_target);
                        model.add_constraint(format!("group_balance for slot {j}, {group}"), rule);
                    }
                }
            }
            Typed::NoOverlap { overlap_pairs } => {
                let in_range = |&(a, b): &(usize, usize)| a < slots && b < slots;
                shape(
                    "no_overlap: overlap_pairs",
                    overlap_pairs.len() == items && overlap_pairs.iter().flatten().all(in_range),
                )?;
                for (i, pairs) in overlap_pairs.iter().enumerate() {
                    for &(a, b) in pairs {
                        let at = |j| grid.by_pair.get(&(i, j)).copied();
                        if let (Some(a_var), Some(b_var)) = (at(a), at(b)) {
                            let name = format!("no_overlap for item {i}, slots {a} and {b}");
                            model.add_constraint(name, Rule::AtMostOne(vec![a_var, b_var]));
                        }
                    }
                }
            }
            Typed::SkillMatch { feasible } => {
                shape(
                    "skill_match: feasible",
                    feasible.len() == items && feasible.iter().all(|row| row.len() == slots),
                )?;
                for (&(i, j), &v) in &grid.by_pair {
                    if !feasible[i][j] {
                        model.fix(v, 0.0, format!("skill_match for item {i}, slot {j}"));
                    }
                }
            }
            Typed::MinimizeField { costs, weight } => {
                shape("minimize_field: costs", costs.len() == items)?;
                minimise(grid.weighted(|i, _| costs[i]), weight);
            }
            Typed::MinimizeCost {
                item_costs,
                slot_costs,
                weight,
            } => {
                shape(
                    "minimize_cost: item_costs or slot_costs",
                    item_costs.len() == items && slot_costs.len() == slots,
                )?;
                minimise(grid.weighted(|i, j| item_costs[i] * slot_costs[j]), weight);
            }
            Typed::PinCurrent { current, weight } => {
                let held: HashSet<(usize, usize)> = current
                    .iter()
                    .enumerate()
                    .filter_map(|(n, partner)| {
                        let partner = (*partner)?;
                        Some(match each {
                            Each::Item => (n, partner),
                            Each::Slot => (partner, n),
                        })
                    })
                    .collect();
                shape(
                    "pin_current: current",
                    current.len() == single.len()
                        && held.iter().all(|&(i, j)| i < items && j < slots),
                )?;
                // Each kept assignment saves its change, so this counts changes.
                let mut changes =
                    grid.weighted(|i, j| if held.contains(&(i, j)) { -1.0 } else { 0.0 });
                changes.constant = held.len() as f64;
                minimise(changes, weight);
                for (pair, &v) in &grid.by_pair {
                    model.hint(v, f64::from(u8::from(held.contains(pair))));
                }
            }
        }
    }
    Ok(cost)
}

fn count(of: &[VarId], cmp: Cmp, n: u32) -> Rule {
    let mut expr = LinExpr::default();
    for &v in of {
        expr.add_scaled(&LinExpr::term(v, 1.0), 1.0);
    }
    Rule::Linear {
        expr,
        cmp,
        rhs: f64::from(n),
    }
}
