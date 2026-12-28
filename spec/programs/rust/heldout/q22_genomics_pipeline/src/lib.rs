//! A genomics cohort pipeline on perennial: one root graph per cohort with one child graph per sample, a 95% quorum
//! before the cohort manifest, at most 50 open samples per cohort, and operator calls that know only the root run id.

pub mod app;
pub mod clients;
pub mod domain;
pub mod graphs;
pub mod ops;
pub mod tasks;
