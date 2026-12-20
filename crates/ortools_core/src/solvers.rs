//! The solvers this build has, by name.

use crate::error::OrtoolsCoreError;
use crate::local_search::{Algorithm, LocalSearch};
use crate::model::Model;
use crate::solve::Solver;

/// One of each, in the order `auto` tries them.
pub fn all() -> Vec<(&'static str, Box<dyn Solver>)> {
    vec![
        #[cfg(feature = "highs")]
        ("highs", Box::new(crate::mip::Highs)),
        #[cfg(feature = "microlp")]
        ("microlp", Box::new(crate::mip::Microlp)),
        ("local_search", Box::<LocalSearch>::default()),
        #[cfg(feature = "cpsat")]
        ("pumpkin", Box::new(crate::pumpkin::Pumpkin)),
    ]
}

/// The MIP solver of this build: HiGHS when it is there.
pub fn mip() -> Box<dyn Solver> {
    #[cfg(feature = "highs")]
    let solver = crate::mip::Highs;
    #[cfg(not(feature = "highs"))]
    let solver = crate::mip::Microlp;
    Box::new(solver)
}

/// The solver a caller asked for: `auto`, `highs`, `microlp`, `mip` (the
/// better of those two in this build), `pumpkin` (or
/// `cpsat`), `local_search`, or a local search algorithm.
///
/// `auto` takes the first solver that can honour the whole model, except that a
/// model of at least `large` variables goes to local search when that can.
pub fn by_name(
    name: &str,
    model: &Model,
    large: usize,
) -> Result<Box<dyn Solver>, OrtoolsCoreError> {
    match name {
        "auto" => {
            let mut able = all();
            able.retain(|(_, s)| s.supports(model).is_ok());
            let local = LocalSearch::default();
            if model.vars().len() >= large && local.supports(model).is_ok() {
                return Ok(Box::new(local));
            }
            able.into_iter().map(|(_, s)| s).next().ok_or_else(|| {
                OrtoolsCoreError::InvalidParameter(format!(
                    "no solver can honour this whole model: {}",
                    refusals(model).join("; ")
                ))
            })
        }
        "mip" => Ok(mip()),
        #[cfg(feature = "highs")]
        "highs" => Ok(Box::new(crate::mip::Highs)),
        #[cfg(feature = "microlp")]
        "microlp" => Ok(Box::new(crate::mip::Microlp)),
        #[cfg(feature = "cpsat")]
        "pumpkin" | "cpsat" => Ok(Box::new(crate::pumpkin::Pumpkin)),
        "local_search" => Ok(Box::<LocalSearch>::default()),
        other => {
            let algorithm = Algorithm::parse(other).map_err(|_| {
                OrtoolsCoreError::InvalidParameter(format!(
                    "unknown solver {other}. Valid: auto, highs, microlp, pumpkin, local_search, \
                     hill_climbing, tabu_search, simulated_annealing, late_acceptance"
                ))
            })?;
            Ok(Box::new(LocalSearch { algorithm, seed: 0 }))
        }
    }
}

fn refusals(model: &Model) -> Vec<String> {
    let refusal = |(name, s): (&str, Box<dyn Solver>)| {
        let reason = s.supports(model).err()?;
        Some(format!("{name}: {reason}"))
    };
    all().into_iter().filter_map(refusal).collect()
}
