//! ortools_core: pure Rust optimization engine.
//!
//! A problem is a [`model::Model`], written as text ([`dsl`]) or stored row by
//! row ([`stored`]); every
//! [`solve::Solver`] reads that one form and [`solve::solve`] checks every plan
//! before returning it. Solvers: HiGHS ([`mip::Highs`]), local search
//! ([`local_search::LocalSearch`]) and, for schedules, Pumpkin (`pumpkin::Pumpkin`).
//!
//! This crate has zero database dependencies. Design: `design/pg_ortools/model.md`.

pub mod dsl;
pub mod error;
pub mod local_search;
pub mod mip;
pub mod model;
#[cfg(feature = "cpsat")]
pub mod pumpkin;
pub mod solve;
pub mod solvers;
pub mod stored;
pub mod typed;

pub use error::OrtoolsCoreError;
pub use local_search::{Algorithm, LocalSearch};
pub use mip::{ConstraintData, ProblemData, VariableData};
pub use stored::StoredProblem;
