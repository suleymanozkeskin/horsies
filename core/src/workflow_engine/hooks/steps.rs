//! The step hooks of the steps that one transaction may end.
//!
//! A transaction that writes step ends reads, before its first in-flight
//! write, the hook lists of the steps that it may end (the steps that are open
//! with work), and the facts of their targets. It takes the limit key locks of
//! the limited targets with its other limit key locks, in ascending second
//! key. After it wrote the ends, it starts the hooks of each of those steps
//! that ended. A step that did not end starts nothing.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::core_rows::{query_in, StatementLog};
use crate::broker::error::BrokerError;
use crate::core::defaults::LOCK_NS_LIMIT_KEY;
use crate::db::{ParameterType, Transaction, TypedStatement, WorkDeadline};
use crate::workflow_engine::hooks::model::{
    EndHookList, HookOwnerRun, HookStartReport, HookSubject,
};
use crate::workflow_engine::hooks::start::{start_end_hooks_in, HookStartInput};
use crate::workflow_engine::hooks::targets::{read_hook_targets_in, HookTargets};

static LOCK_LIMIT_KEYS_ASCENDING: TypedStatement = TypedStatement::new(
    "end_hooks_lock_limit_keys_ascending",
    "SELECT pg_advisory_xact_lock($1, k) \
     FROM ( \
         SELECT DISTINCT horsies.horsies_run_limit_lock_key(lim_id, key_digest) AS k \
         FROM unnest($2::int4[], $3::uuid[]) AS u(lim_id, key_digest) \
         ORDER BY 1 \
     ) s",
    &[
        ParameterType::Int4,
        ParameterType::Int4Array,
        ParameterType::UuidArray,
    ],
);

/// The hooks of the steps that a transaction may end, with their targets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StepHookPlan {
    owner: HookOwnerRun,
    lists: BTreeMap<i32, EndHookList>,
    targets: HookTargets,
}

impl StepHookPlan {
    /// Reads the targets of `lists` (step number to its hook list; steps with
    /// no hook are not in it). Reads only.
    pub(crate) async fn read_in(
        tx: &mut Transaction<'_>,
        log: StatementLog,
        owner: HookOwnerRun,
        lists: BTreeMap<i32, EndHookList>,
        deadline: WorkDeadline,
    ) -> Result<Self, BrokerError> {
        let ids: Vec<_> = lists
            .values()
            .flat_map(|list| list.targets().iter().copied())
            .collect();
        let targets = read_hook_targets_in(tx, log, &ids, deadline).await?;
        Ok(Self {
            owner,
            lists,
            targets,
        })
    }

    /// The `(run_limit_id, key_digest)` locks that the starts need.
    pub(crate) fn limit_keys(&self) -> Vec<(i32, Uuid)> {
        self.targets.limit_keys(self.owner.run.workflow_run_id)
    }

    /// Takes the limit key locks of the plan, in ascending second key. Only for
    /// a transaction that takes no other limit key lock.
    pub(crate) async fn lock_limit_keys_in(
        &self,
        tx: &mut Transaction<'_>,
        log: StatementLog,
        deadline: WorkDeadline,
    ) -> Result<(), BrokerError> {
        lock_limit_key_pairs_in(tx, log, &self.limit_keys(), deadline).await
    }

    /// Starts the hooks of each step of `ended` that has a list in the plan.
    /// The caller wrote the end of each step of `ended` in this transaction.
    pub(crate) async fn start_for_ended_in(
        &self,
        tx: &mut Transaction<'_>,
        log: StatementLog,
        ended: &[i32],
        now: DateTime<Utc>,
        deadline: WorkDeadline,
    ) -> Result<Vec<(i32, HookStartReport)>, BrokerError> {
        let mut reports = Vec::new();
        for step_seq in ended {
            let Some(list) = self.lists.get(step_seq) else {
                continue;
            };
            let input = HookStartInput {
                owner: &self.owner,
                subject: HookSubject::StepEnd {
                    step_seq: *step_seq,
                },
                list,
                targets: &self.targets,
                now,
            };
            reports.push((
                *step_seq,
                start_end_hooks_in(tx, log, input, deadline).await?,
            ));
        }
        Ok(reports)
    }
}

/// Takes the limit key locks of `pairs` in ascending second key.
pub(crate) async fn lock_limit_key_pairs_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    pairs: &[(i32, Uuid)],
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    if pairs.is_empty() {
        return Ok(());
    }
    let limit_ids: Vec<i32> = pairs.iter().map(|pair| pair.0).collect();
    let digests: Vec<Uuid> = pairs.iter().map(|pair| pair.1).collect();
    let bound = LOCK_LIMIT_KEYS_ASCENDING
        .bind()
        .value(&LOCK_NS_LIMIT_KEY)
        .value(&limit_ids)
        .value(&digests)
        .finish();
    let _locked = query_in(tx, log, &bound, deadline).await?;
    Ok(())
}
