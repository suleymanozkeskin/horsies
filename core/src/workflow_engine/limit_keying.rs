//! How the run limit of a step's target keys its runs, read once from the
//! registry columns of the target (a task or a workflow version).
//!
//! A run that a workflow engine starts (a durable task step, a durable child,
//! a graph task node, a graph child node) takes the key that every other path
//! takes for the same limit and the same key value: a whole limit has one key
//! ([`whole_limit_key_digest`]); a creating-run limit has the key of the run
//! that starts the step ([`creating_run_limit_key_digest`]); a limit keyed by
//! an input field has the digest of the limit name, the key field that the
//! limit stores (`horsies_run_limits.key_field`) and the plain canonical JSON
//! of the key value ([`input_field_limit_key_digest`]), as a send, a recorded
//! call and `limits.list_runs` make it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use crate::broker::error::BrokerError;
use crate::broker::registries::RunLimitScope;
use crate::core::history::enqueue::RunLimitKeying;
use crate::core::history::identity::keys::{creating_run_limit_key_digest, whole_limit_key_digest};

/// The run limit columns of a target's registry row, as the read gives them:
/// the limit id of the target with the scope of its binding, and the name and
/// the key field of the joined `horsies_run_limits` row.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RegisteredLimitColumns<'a> {
    pub(crate) run_limit_id: Option<i32>,
    pub(crate) scope: Option<i16>,
    pub(crate) name: Option<&'a str>,
    pub(crate) key_field: Option<&'a str>,
}

/// The run limit that a target names, with how it keys its runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TargetRunLimit<'a> {
    pub(crate) run_limit_id: i32,
    pub(crate) limit_name: &'a str,
    pub(crate) keying: LimitKeying<'a>,
}

/// How a run limit keys its runs (the `scope` of the limit with the facts
/// that each scope needs).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LimitKeying<'a> {
    /// One key for the whole limit.
    WholeLimit,
    /// One key per creating run.
    CreatingRun,
    /// One key per value of the input field `key_field`.
    InputField { key_field: &'a str },
}

impl<'a> TargetRunLimit<'a> {
    /// The run limit of the target `subject` from its registry columns, or
    /// `None` for a target that names no limit. Pure.
    ///
    /// Errors: [`BrokerError::HistoryReadContract`] naming the subject and the
    /// limit when a limit id comes without its scope or its name, with an
    /// unknown scope, or with scope 2 and no key field: the CHECK
    /// `horsies_task_names_run_limit_shape` (and its workflow version twin),
    /// the foreign key to `horsies_run_limits (run_limit_id, scope)`, the
    /// NOT NULL `name` and the CHECK `horsies_run_limits_scope_matches_key_field`
    /// hold each of them.
    pub(crate) fn of_columns(
        subject: &str,
        columns: RegisteredLimitColumns<'a>,
    ) -> Result<Option<Self>, BrokerError> {
        let Some(run_limit_id) = columns.run_limit_id else {
            return Ok(None);
        };
        let contract = |what: &str| {
            BrokerError::HistoryReadContract(format!(
                "run limit {run_limit_id} of {subject} {what}"
            ))
        };
        let Some(scope_code) = columns.scope else {
            return Err(contract("has no scope"));
        };
        let scope = RunLimitScope::from_i16(scope_code)
            .map_err(|_| contract(&format!("has the unknown scope {scope_code}")))?;
        let Some(limit_name) = columns.name else {
            return Err(contract("has no name"));
        };
        let keying = match scope {
            RunLimitScope::WholeLimit => LimitKeying::WholeLimit,
            RunLimitScope::CreatingRun => LimitKeying::CreatingRun,
            RunLimitScope::InputField => {
                let Some(key_field) = columns.key_field else {
                    return Err(contract("is keyed by an input field and has no key field"));
                };
                LimitKeying::InputField { key_field }
            }
        };
        Ok(Some(Self {
            run_limit_id,
            limit_name,
            keying,
        }))
    }

    /// The key of a run that `creating_run` starts under this limit, as far
    /// as the scope makes it. Pure.
    pub(crate) fn scope_key(&self, creating_run: Uuid) -> ScopeKey<'a> {
        match self.keying {
            LimitKeying::WholeLimit => ScopeKey::Known(whole_limit_key_digest(self.limit_name)),
            LimitKeying::CreatingRun => {
                ScopeKey::Known(creating_run_limit_key_digest(creating_run))
            }
            LimitKeying::InputField { key_field } => ScopeKey::FromKeyValue {
                limit_name: self.limit_name,
                key_field,
            },
        }
    }
}

/// The run limit that a target registers, owned: the limit id, the name and
/// how the limit keys its runs, read once from the target's registry row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RegisteredRunLimit {
    pub(crate) run_limit_id: i32,
    pub(crate) limit_name: String,
    pub(crate) keying: RunLimitKeying,
}

impl RegisteredRunLimit {
    /// The run limit of the target `subject` from its registry columns, or
    /// `None` for a target that names no limit. Pure.
    ///
    /// Errors: as [`TargetRunLimit::of_columns`].
    pub(crate) fn of_columns(
        subject: &str,
        columns: RegisteredLimitColumns<'_>,
    ) -> Result<Option<Self>, BrokerError> {
        let Some(target) = TargetRunLimit::of_columns(subject, columns)? else {
            return Ok(None);
        };
        let keying = match target.keying {
            LimitKeying::WholeLimit => RunLimitKeying::WholeLimit,
            LimitKeying::CreatingRun => RunLimitKeying::CreatingRun,
            LimitKeying::InputField { key_field } => RunLimitKeying::InputField {
                key_field: key_field.to_owned(),
            },
        };
        Ok(Some(Self {
            run_limit_id: target.run_limit_id,
            limit_name: target.limit_name.to_owned(),
            keying,
        }))
    }
}

/// The key of a run under a limit, as far as the scope of the limit makes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ScopeKey<'a> {
    /// The key of a whole limit or of a creating-run limit.
    Known(Uuid),
    /// The limit `limit_name` is keyed by the input field `key_field`: the key
    /// is the digest of the run's key value (`input_field_limit_key_digest`).
    FromKeyValue {
        limit_name: &'a str,
        key_field: &'a str,
    },
}

#[cfg(test)]
#[path = "limit_keying_tests.rs"]
mod tests;
