//! MIP: linear models solved through `good_lp`, and pg_ortools' string problems.

pub mod data;
#[cfg(feature = "highs")]
pub mod highs;
mod linear;
#[cfg(feature = "microlp")]
pub mod microlp;
mod parser;
pub mod solver;

pub use data::{ConstraintData, ProblemData, VariableData};
#[cfg(feature = "highs")]
pub use highs::Highs;
#[cfg(feature = "microlp")]
pub use microlp::Microlp;
pub use solver::{solve_mip, solve_mip_with_limit};

#[cfg(not(any(feature = "highs", feature = "microlp")))]
compile_error!("ortools_core needs a MIP solver: enable the feature highs or microlp");
