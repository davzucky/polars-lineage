//! Column-level provenance and OpenLineage export for canonical Polars plans.

pub mod analyzer;
pub mod error;
pub mod export;
pub mod ir;
pub mod model;
pub mod openlineage;
pub mod uri;

pub use analyzer::analyze;
pub use error::LineageError;

pub const VERSION: &str = env!("CARGO_PKG_VERSION");

#[cfg(test)]
mod tests;
