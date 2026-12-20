//! A problem as pg_ortools stores it: names, and linear rules as strings.

use super::parser::{parse_constraint, parse_expression};
use crate::error::OrtoolsCoreError;
use crate::model::{Direction, Domain, Model, Objective};

#[derive(Debug)]
pub struct VariableData {
    pub name: String,
    pub var_type: String,
    pub domain_min: i64,
    pub domain_max: i64,
}

#[derive(Debug)]
pub struct ConstraintData {
    pub expression: String,
}

#[derive(Debug)]
pub struct ProblemData {
    #[allow(dead_code)]
    pub id: i64,
    pub variables: Vec<VariableData>,
    pub constraints: Vec<ConstraintData>,
    pub objective_type: Option<String>,
    pub objective_expr: Option<String>,
}

impl ProblemData {
    /// The solver-neutral form of this problem.
    pub fn to_model(&self) -> Result<Model, OrtoolsCoreError> {
        let mut model = Model::new();
        for v in &self.variables {
            let domain = match v.var_type.as_str() {
                "bool" => Domain::Bool,
                "int" => Domain::Int {
                    min: v.domain_min,
                    max: v.domain_max,
                },
                _ => Domain::Real {
                    min: v.domain_min as f64,
                    max: v.domain_max as f64,
                },
            };
            model.add_var(&v.name, domain)?;
        }
        for c in &self.constraints {
            let rule = parse_constraint(&c.expression, &model)?;
            // The text is the only name a string constraint has; long ones are cut.
            let name: String = c.expression.chars().take(120).collect();
            model.add_constraint(format!("\"{name}\""), rule);
        }
        if let Some(text) = &self.objective_expr {
            let direction = match self.objective_type.as_deref() {
                Some("maximize") => Direction::Maximize,
                _ => Direction::Minimize,
            };
            let expr = parse_expression(text, &model)?;
            model.objective = Some(Objective { direction, expr });
        }
        Ok(model)
    }
}
