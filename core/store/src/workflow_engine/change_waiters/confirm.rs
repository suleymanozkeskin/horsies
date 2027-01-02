//! The confirmation that many targets have not changed, in one statement for
//! up to [`TARGETS_CONFIRMED_AT_ONCE`] targets. It waits for no lock.
//!
//! A wait on many other runs commits the waiter rows of its members first and
//! reads their facts after that. A confirmed target needs no read under its
//! lock, for these reasons:
//! - The statement locks the row that a writer of the fact changes or deletes:
//!   the run row of a workflow run `FOR SHARE`, the attempt entry of a task run
//!   `FOR KEY SHARE`. A writer keeps its lock of that row up to its commit. The
//!   statement passes over a row that a writer holds, so no change of a
//!   confirmed target was open at that time, and each committed change is in
//!   the row that the statement gave.
//! - An end deletes the attempt entry, which `FOR KEY SHARE` keeps away. A
//!   claim, a begin and a stop request change it, and the lock is no obstacle
//!   for them: a claim would pass over a locked entry, and the task run would
//!   wait for a later claim.
//! - A writer looks for waiter rows in a statement after its change. The
//!   waiter rows of a confirmed target were committed, and the statement saw
//!   them. So a later change finds them and writes its notice.
//!
//! Only a fact that this row shows can be confirmed: the end and the state of
//! a workflow run, and the end of a task run. A task run that ended has no
//! attempt entry any more, so it is never confirmed. A published value and a
//! reply have rows of their own. A target that is not confirmed is read under
//! its lock.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeMap, BTreeSet};

use uuid::Uuid;

use super::leaves::{groups_by_leaf, LeafGroup};
use super::{
    is_ended, shape, state_wait_changed, value, SeenToken, TaskRunFact, WatchedFact,
    WorkflowRunFact,
};
use crate::broker::claims::{is_undefined_table, load_retention_classes_on};
use crate::broker::core_rows::{column, query_on, query_unnamed_on, StatementLog};
use crate::broker::error::BrokerError;
use perennial_core_db::db::{ParameterType, PooledConnection, Row, TypedStatement, WorkDeadline};
use perennial_core_model::catalog::WorkflowRunState;
use perennial_core_model::core::defaults::TARGETS_CONFIRMED_AT_ONCE;

/// A fact that a member of a wait waits for, with the token that it saw.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WaitedFact {
    pub watched: WatchedFact,
    pub token: SeenToken,
}

impl WaitedFact {
    /// Whether the row that the confirmation locks shows this fact. Pure.
    pub fn is_in_the_locked_row(&self) -> bool {
        match self.watched {
            WatchedFact::WorkflowRun {
                fact: WorkflowRunFact::End | WorkflowRunFact::State,
                ..
            }
            | WatchedFact::TaskRun {
                fact: TaskRunFact::End,
                ..
            } => true,
            WatchedFact::WorkflowRun {
                fact: WorkflowRunFact::PublishedValue { .. },
                ..
            }
            | WatchedFact::TaskRun {
                fact: TaskRunFact::PublishedValue { .. },
                ..
            } => false,
        }
    }

    /// Whether a workflow run row with this state and this state change number
    /// shows no change past the token. Pure.
    fn has_not_changed_in(&self, state: WorkflowRunState, state_change_seq: i32) -> bool {
        match self.watched {
            WatchedFact::WorkflowRun {
                fact: WorkflowRunFact::End,
                ..
            } => !is_ended(state),
            WatchedFact::WorkflowRun {
                fact: WorkflowRunFact::State,
                ..
            } => !state_wait_changed(state_change_seq, self.token),
            WatchedFact::WorkflowRun {
                fact: WorkflowRunFact::PublishedValue { .. },
                ..
            }
            | WatchedFact::TaskRun { .. } => false,
        }
    }
}

/// The facts of each target that the confirmation can ask for: a target with
/// one fact that its row does not show is left out. Pure.
fn asked_targets(facts: &[WaitedFact]) -> BTreeMap<Uuid, Vec<WaitedFact>> {
    let mut asked: BTreeMap<Uuid, Vec<WaitedFact>> = BTreeMap::new();
    for fact in facts {
        asked
            .entry(fact.watched.target_id())
            .or_default()
            .push(*fact);
    }
    asked.retain(|_, facts| facts.iter().all(WaitedFact::is_in_the_locked_row));
    asked
}

/// The live task runs among `$1`, and whether the run `$2` has a waiter row for
/// the end of each.
static CONFIRM_TASK_RUNS: TypedStatement = TypedStatement::new(
    "change_waiters_confirm_task_runs",
    "SELECT q.task_run_id, \
            EXISTS (SELECT 1 FROM perennial.perennial_run_change_waiters c \
                    WHERE c.target_id = q.task_run_id AND c.fact_kind = 1 \
                      AND c.value_name_id = 0 AND c.waiter_run_id = $2) AS has_waiter_row \
     FROM perennial.perennial_attempt_queue q \
     WHERE q.task_run_id = ANY($1::uuid[]) \
     FOR KEY SHARE OF q SKIP LOCKED",
    &[ParameterType::UuidArray, ParameterType::Uuid],
);

const CONFIRM_WORKFLOW_RUNS: &str = "change_waiters_confirm_workflow_runs";

/// The state of the runs `$1` of the class `$2` in the leaf `leaf`, and the
/// facts of each for which the run `$3` has a waiter row.
fn confirm_workflow_runs_sql(leaf: &str) -> String {
    format!(
        "SELECT w.id, w.state, w.state_change_seq, \
                ARRAY(SELECT c.fact_kind FROM perennial.perennial_run_change_waiters c \
                      WHERE c.target_id = w.id AND c.waiter_run_id = $3) AS facts_with_a_row \
         FROM perennial.{leaf} w \
         WHERE w.id = ANY($1::uuid[]) AND w.retention_class_id = $2 \
         FOR SHARE OF w SKIP LOCKED"
    )
}

/// The targets of `facts` that have not changed past any of their tokens and
/// for which the run `waiter_run_id` holds the waiter row of each fact.
///
/// It runs in autocommit, so the share locks last as long as one statement. A
/// target that is not in the answer changed, or another transaction holds its
/// row, or the row does not show the fact, or a waiter row is gone.
///
/// Errors: a failed statement. It changes no row in any case.
pub async fn confirm_unchanged_targets_on(
    conn: &mut PooledConnection,
    log: StatementLog,
    waiter_run_id: Uuid,
    facts: &[WaitedFact],
    deadline: WorkDeadline,
) -> Result<BTreeSet<Uuid>, BrokerError> {
    let asked = asked_targets(facts);
    let mut task_runs: Vec<Uuid> = Vec::new();
    let mut workflow_runs: Vec<(Uuid, i16)> = Vec::new();
    for (target, facts) in &asked {
        match facts.iter().find_map(|fact| fact.watched.workflow_run()) {
            Some(run) => workflow_runs.push((*target, run.retention_class_id)),
            None => task_runs.push(*target),
        }
    }
    let mut confirmed = BTreeSet::new();
    for ids in task_runs.chunks(TARGETS_CONFIRMED_AT_ONCE) {
        confirmed.extend(live_task_runs_on(conn, log, waiter_run_id, ids, deadline).await?);
    }
    let class_ids: Vec<i16> = workflow_runs
        .iter()
        .map(|(_, class_id)| *class_id)
        .collect::<BTreeSet<i16>>()
        .into_iter()
        .collect();
    let classes = load_retention_classes_on(conn, log, &class_ids, deadline).await?;
    for group in groups_by_leaf("perennial_workflow_runs", workflow_runs, &classes)? {
        for ids in group.ids.chunks(TARGETS_CONFIRMED_AT_ONCE) {
            let rows =
                read_workflow_rows_on(conn, log, waiter_run_id, (&group, ids), deadline).await?;
            for row in &rows {
                if let Some(target) = confirmed_target_of(row, &asked)? {
                    confirmed.insert(target);
                }
            }
        }
    }
    Ok(confirmed)
}

/// The task runs among `ids` that have a free attempt entry, and a waiter row
/// of the run `waiter_run_id` for their end.
async fn live_task_runs_on(
    conn: &mut PooledConnection,
    log: StatementLog,
    waiter_run_id: Uuid,
    ids: &[Uuid],
    deadline: WorkDeadline,
) -> Result<Vec<Uuid>, BrokerError> {
    let statement = CONFIRM_TASK_RUNS
        .bind()
        .value(&ids)
        .value(&waiter_run_id)
        .finish();
    let mut live = Vec::new();
    for row in &query_on(conn, log, &statement, deadline).await? {
        if column::<bool>(row, &CONFIRM_TASK_RUNS, "has_waiter_row")? {
            live.push(column::<Uuid>(row, &CONFIRM_TASK_RUNS, "task_run_id")?);
        }
    }
    Ok(live)
}

/// The rows of the runs `ids` of one leaf. A leaf that does not exist has none.
async fn read_workflow_rows_on(
    conn: &mut PooledConnection,
    log: StatementLog,
    waiter_run_id: Uuid,
    (group, ids): (&LeafGroup, &[Uuid]),
    deadline: WorkDeadline,
) -> Result<Vec<Row>, BrokerError> {
    let sql = confirm_workflow_runs_sql(&group.leaf);
    let read = query_unnamed_on(
        conn,
        log,
        CONFIRM_WORKFLOW_RUNS,
        &sql,
        &[
            ParameterType::UuidArray,
            ParameterType::Int2,
            ParameterType::Uuid,
        ],
        &[&ids, &group.retention_class_id, &waiter_run_id],
        deadline,
    )
    .await;
    match read {
        Ok(rows) => Ok(rows),
        Err(failure) if is_undefined_table(&failure) => Ok(Vec::new()),
        Err(failure) => Err(failure.into()),
    }
}

/// The run of `row`, when the row shows no change for any fact that `asked`
/// holds for it and each of these facts has its waiter row. Pure.
///
/// Errors: a column that does not decode, or an unknown run state.
fn confirmed_target_of(
    row: &Row,
    asked: &BTreeMap<Uuid, Vec<WaitedFact>>,
) -> Result<Option<Uuid>, BrokerError> {
    let target: Uuid = value(row, CONFIRM_WORKFLOW_RUNS, "id")?;
    let state_code: i16 = value(row, CONFIRM_WORKFLOW_RUNS, "state")?;
    let state = WorkflowRunState::from_db_code(state_code).ok_or_else(|| {
        shape(
            CONFIRM_WORKFLOW_RUNS,
            format!("unknown workflow run state {state_code}"),
        )
    })?;
    let state_change_seq: i32 = value(row, CONFIRM_WORKFLOW_RUNS, "state_change_seq")?;
    let facts_with_a_row: Vec<i16> = value(row, CONFIRM_WORKFLOW_RUNS, "facts_with_a_row")?;
    let unchanged = asked.get(&target).is_some_and(|facts| {
        facts.iter().all(|fact| {
            fact.has_not_changed_in(state, state_change_seq)
                && facts_with_a_row.contains(&fact.watched.fact_code())
        })
    });
    Ok(unchanged.then_some(target))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::claims::{
        claim_attempts, ClaimAttemptsRequest, ClaimRouteInput, SkippedTaskNameIds,
    };
    use crate::broker::enqueue_task::{send_task, NoticeDrain, SendMode};
    use crate::broker::workflow_reads::WorkflowRunLocation;
    use crate::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
    use crate::test_support::registries::registration_of;
    use crate::test_support::task_send_fixture::TaskSendFixture;
    use crate::workflow_engine::change_waiters::TaskRunLocation;
    use perennial_core_model::core::config::bounded::ClaimLimit;
    use perennial_core_model::core::task::execution::ExecutionMode;

    /// A claim passes over an entry that is locked against it, and no notice
    /// follows: the task run would wait for the next claim of a worker. The
    /// confirmation is held open here, as it is while its statement runs.
    #[tokio::test]
    async fn a_due_attempt_is_claimed_while_a_wait_confirms_it() {
        let fx = TaskSendFixture::new().await;
        let item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
        let send = prepare_task_send(&item, &PrepareSendConfig::default()).expect("a send");
        let _sent = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &send,
            SendMode::Fresh,
        )
        .await
        .expect("the send");
        let mut waiter = crate::test_support::connect(fx.pool.url()).await;
        let confirmation = waiter.transaction().await.expect("begin");
        let confirmed = confirmation
            .query(
                CONFIRM_TASK_RUNS.sql(),
                &[&vec![send.task_run_id], &Uuid::nil()],
            )
            .await
            .expect("the confirmation");
        assert_eq!(confirmed.len(), 1, "the confirmation holds the entry");

        let queue_id = fx.ids.queues["default"];
        let request = ClaimAttemptsRequest {
            registration: registration_of(&fx.core, fx.ids.worker_id).await,
            routes: vec![ClaimRouteInput {
                route_id: fx.ids.attempt_routes[&(queue_id, ExecutionMode::Isolated)],
                queue_id,
                queue_priority: 50,
                execution_mode: ExecutionMode::Isolated,
            }],
            limit: ClaimLimit::from_constant(1),
            lease: std::time::Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        };
        let claim = claim_attempts(&fx.core, StatementLog::Off, &request)
            .await
            .expect("the claim");
        assert_eq!(claim.claimed.len(), 1, "the due attempt is claimed");
        confirmation
            .rollback()
            .await
            .expect("the confirmation ends");
    }

    fn of_workflow_run(id: u128, fact: WorkflowRunFact, token: SeenToken) -> WaitedFact {
        WaitedFact {
            watched: WatchedFact::WorkflowRun {
                run: WorkflowRunLocation {
                    workflow_run_id: Uuid::from_u128(id),
                    retention_class_id: 2,
                },
                fact,
            },
            token,
        }
    }

    fn of_task_run(id: u128, fact: TaskRunFact) -> WaitedFact {
        WaitedFact {
            watched: WatchedFact::TaskRun {
                run: TaskRunLocation {
                    task_run_id: Uuid::from_u128(id),
                    retention_class_id: 1,
                },
                fact,
            },
            token: SeenToken::NotSeenYet,
        }
    }

    #[test]
    fn a_target_is_asked_only_when_its_row_shows_every_fact_that_waits_for_it() {
        let published = WorkflowRunFact::PublishedValue { value_name_id: 4 };
        let facts = [
            of_workflow_run(1, WorkflowRunFact::End, SeenToken::NotSeenYet),
            of_workflow_run(1, WorkflowRunFact::State, SeenToken::StateChangeSeq(3)),
            of_workflow_run(2, WorkflowRunFact::End, SeenToken::NotSeenYet),
            of_workflow_run(2, published, SeenToken::NotSeenYet),
            of_task_run(3, TaskRunFact::End),
            of_task_run(4, TaskRunFact::PublishedValue { value_name_id: 5 }),
        ];
        let asked = asked_targets(&facts);
        let targets: Vec<Uuid> = asked.keys().copied().collect();
        assert_eq!(targets, vec![Uuid::from_u128(1), Uuid::from_u128(3)]);
        assert_eq!(asked[&Uuid::from_u128(1)].len(), 2);
    }

    #[test]
    fn a_run_row_confirms_an_open_run_and_a_state_that_the_token_has_seen() {
        let end = of_workflow_run(1, WorkflowRunFact::End, SeenToken::NotSeenYet);
        assert!(end.has_not_changed_in(WorkflowRunState::Ending, 4));
        assert!(!end.has_not_changed_in(WorkflowRunState::Completed, 5));
        let seen = of_workflow_run(1, WorkflowRunFact::State, SeenToken::StateChangeSeq(4));
        assert!(seen.has_not_changed_in(WorkflowRunState::Ending, 4));
        assert!(!seen.has_not_changed_in(WorkflowRunState::Active, 5));
        let nothing_seen = of_workflow_run(1, WorkflowRunFact::State, SeenToken::NotSeenYet);
        assert!(!nothing_seen.has_not_changed_in(WorkflowRunState::Active, 1));
    }
}
