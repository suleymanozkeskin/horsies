//! The step hooks of the steps that one transaction may end.
//!
//! A transaction that writes step ends reads, before its first in-flight
//! write, the hook lists of the steps that it may end, and the facts
//! of their targets. It takes the limit key locks of the limited targets with
//! its other limit key locks, in ascending second key. After it wrote the ends,
//! it starts the hooks of each of those steps that ended. A step that did not
//! end starts nothing.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::core_rows::{query_in, StatementLog};
use crate::broker::error::BrokerError;
use crate::workflow_engine::hooks::model::{
    EndHookList, HookOwnerRun, HookStartReport, HookSubject,
};
use crate::workflow_engine::hooks::refused_step::RefusedStart;
use crate::workflow_engine::hooks::start::{
    start_hooks_of_ends_in, EndedSubject, HookStartBatch, SubjectEnd,
};
use crate::workflow_engine::hooks::targets::{read_hook_targets_in, HookTargets};
use perennial_core_db::db::{ParameterType, Transaction, TypedStatement, WorkDeadline};
use perennial_core_model::compiled_once::compiled_once;
use perennial_core_model::core::defaults::LOCK_NS_LIMIT_KEY;

static LOCK_LIMIT_KEYS_ASCENDING: TypedStatement = TypedStatement::new(
    "end_hooks_lock_limit_keys_ascending",
    "SELECT pg_advisory_xact_lock($1, k) \
     FROM ( \
         SELECT DISTINCT perennial.perennial_run_limit_lock_key(lim_id, key_digest) AS k \
         FROM unnest($2::int4[], $3::uuid[]) AS u(lim_id, key_digest) \
         ORDER BY 1 \
     ) s",
    &[
        ParameterType::Int4,
        ParameterType::Int4Array,
        ParameterType::UuidArray,
    ],
);

/// The steps that a transaction ended.
#[derive(Debug, Clone, Copy)]
pub struct EndedSteps<'a> {
    pub ended: &'a [i32],
    /// The steps of `ended` whose start the transaction refused. No row holds their
    /// end for a hook.
    pub refused: &'a BTreeMap<i32, RefusedStart<'a>>,
}

/// The hooks of the steps that a transaction may end, with their targets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StepHookPlan {
    owner: Option<HookOwnerRun>,
    lists: BTreeMap<i32, EndHookList>,
    targets: HookTargets,
}

impl StepHookPlan {
    /// A plan with no step hooks: needs no owner read and takes no locks. Pure.
    pub fn empty() -> Self {
        Self {
            owner: None,
            lists: BTreeMap::new(),
            targets: HookTargets::default(),
        }
    }

    /// Whether no step of the plan has a hook. Pure.
    pub fn has_no_hooks(&self) -> bool {
        self.lists.is_empty()
    }

    /// Reads the targets of `lists` (step number to its hook list; steps with
    /// no hook are not in it). Reads only.
    #[compiled_once]
    pub async fn read_in(
        tx: &mut Transaction<'_>,
        log: StatementLog,
        owner: HookOwnerRun,
        lists: BTreeMap<i32, EndHookList>,
        deadline: WorkDeadline,
    ) -> Result<Self, BrokerError> {
        if lists.is_empty() {
            return Ok(Self::empty());
        }
        let ids: Vec<_> = lists
            .values()
            .flat_map(|list| list.targets().iter().copied())
            .collect();
        let targets = read_hook_targets_in(tx, log, &ids, deadline).await?;
        Ok(Self {
            owner: Some(owner),
            lists,
            targets,
        })
    }

    /// The `(run_limit_id, key_digest)` locks that the starts need.
    pub fn limit_keys(&self) -> Vec<(i32, Uuid)> {
        let Some(owner) = self.owner else {
            return Vec::new();
        };
        self.targets.limit_keys(owner.run.workflow_run_id)
    }

    /// Takes the limit key locks of the plan, in ascending second key. Only for
    /// a transaction that takes no other limit key lock.
    pub async fn lock_limit_keys_in(
        &self,
        tx: &mut Transaction<'_>,
        log: StatementLog,
        deadline: WorkDeadline,
    ) -> Result<(), BrokerError> {
        lock_limit_key_pairs_in(tx, log, &self.limit_keys(), deadline).await
    }

    /// The number of hook runs that the end of step `step_seq` starts. Pure.
    pub fn hook_count_of(&self, step_seq: i32) -> usize {
        self.lists
            .get(&step_seq)
            .map_or(0, |list| list.targets().len())
    }

    /// Starts the hooks of each step of `ended` that has a list in the plan, with
    /// set statements ([`start_hooks_of_ends_in`]): a caller names every step that
    /// its transaction ended in one call. The caller wrote the end of each step of
    /// `ended` in this transaction, and refused the start of none of them
    /// ([`Self::start_for_ended_and_refused_in`]).
    pub async fn start_for_ended_in(
        &self,
        tx: &mut Transaction<'_>,
        log: StatementLog,
        ended: &[i32],
        now: DateTime<Utc>,
        deadline: WorkDeadline,
    ) -> Result<Vec<(i32, HookStartReport)>, BrokerError> {
        let steps = EndedSteps {
            ended,
            refused: &BTreeMap::new(),
        };
        self.start_for_ended_and_refused_in(tx, log, steps, now, deadline)
            .await
    }

    /// As [`Self::start_for_ended_in`], for a transaction that can refuse the start
    /// of a step: the hook runs of such a step store its end.
    #[compiled_once]
    pub async fn start_for_ended_and_refused_in(
        &self,
        tx: &mut Transaction<'_>,
        log: StatementLog,
        steps: EndedSteps<'_>,
        now: DateTime<Utc>,
        deadline: WorkDeadline,
    ) -> Result<Vec<(i32, HookStartReport)>, BrokerError> {
        let hooked: Vec<(i32, &EndHookList)> = steps
            .ended
            .iter()
            .filter_map(|step_seq| self.lists.get(step_seq).map(|list| (*step_seq, list)))
            .collect();
        if hooked.is_empty() {
            return Ok(Vec::new());
        }
        let ends: Vec<EndedSubject<'_>> = hooked
            .iter()
            .map(|(step_seq, list)| EndedSubject {
                subject: HookSubject::StepEnd {
                    step_seq: *step_seq,
                },
                list,
                end: match steps.refused.get(step_seq) {
                    Some(refused) => SubjectEnd::OfRefusedStart(*refused),
                    None => SubjectEnd::InItsRows,
                },
            })
            .collect();
        let owner = self
            .owner
            .as_ref()
            .expect("StepHookPlan with non-empty hook lists always holds its owner");
        let batch = HookStartBatch {
            owner,
            ends: &ends,
            targets: &self.targets,
            now,
        };
        let reports = Box::pin(start_hooks_of_ends_in(tx, log, batch, deadline)).await?;
        Ok(hooked
            .into_iter()
            .map(|(step_seq, _list)| step_seq)
            .zip(reports)
            .collect())
    }
}

/// Takes the limit key locks of `pairs` in ascending second key.
pub async fn lock_limit_key_pairs_in(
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
