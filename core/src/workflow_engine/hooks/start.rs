//! The hook start: the writes that the transaction of an end makes for each
//! hook of its subject.
//!
//! Preconditions, which every caller keeps:
//! - The transaction writes the subject's end, under the locks of that end.
//! - It took the limit key lock of every limited target of the list (see
//!   [`super::targets::HookTargets::limit_keys`]) before its first in-flight
//!   write, in ascending second key with its other limit key locks.
//!
//! Effects per hook, in hook index order: a task target gets its route pair,
//! its task run (origin 5 or 6) and its attempt entry; a workflow target gets
//! its route pair, its workflow run (origin 6, one level deeper in the tree)
//! and its first wake-up entry. A target whose run would pass the tree depth
//! bound, whose `REFUSE` limit has no free place, or whose task a later deploy
//! made a database step task, gets no run: the owner run gets the event 'end
//! hook not started' with the cause, and the end goes on. A hook run that exists already (a repeated end) is checked for its
//! owner and left as it is. Nothing here locks, checks or wakes the owner run.
//! It does not commit.

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::core_rows::{column, execute_in, first_row, one_row, query_in, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::registries::WorkflowForm;
use crate::core::defaults::WORKFLOW_TREE_DEPTH_MAXIMUM;
use crate::core::history::identity::fingerprint::workflow_request_digest;
use crate::db::{ParameterType, Transaction, TypedStatement, WorkDeadline};
use crate::workflow_engine::hooks::events::write_hook_not_started_in;
use crate::workflow_engine::hooks::ids::{hook_task_run_id, hook_workflow_run_id};
use crate::workflow_engine::hooks::model::{
    EndHookList, HookIndex, HookNotStartedCause, HookOwnerRun, HookRun, HookStart, HookStartReport,
    HookSubject,
};
use crate::workflow_engine::hooks::reference::EndHookReference;
use crate::workflow_engine::hooks::targets::{
    HookTarget, HookTargetLimit, HookTargets, TaskHookTarget, WorkflowHookTarget,
};

/// `deadline_scope` 2: the deadline holds before every attempt.
const DEADLINE_BEFORE_EVERY_ATTEMPT: i16 = 2;
/// `horsies_run_limit_arrive_locked` subject kinds.
const LIMIT_SUBJECT_TASK_RUN: i16 = 1;
const LIMIT_SUBJECT_WORKFLOW_RUN: i16 = 2;

static PROBE_HOOK_TASK_RUN: TypedStatement = TypedStatement::new(
    "end_hooks_probe_task_run",
    "SELECT workflow_run_id, origin, step_seq, hook_index \
     FROM horsies.horsies_task_runs WHERE id = $1 AND retention_class_id = $2",
    &[ParameterType::Uuid, ParameterType::Int2],
);

static PROBE_HOOK_WORKFLOW_RUN: TypedStatement = TypedStatement::new(
    "end_hooks_probe_workflow_run",
    "SELECT hook_of_workflow_run_id AS workflow_run_id, origin, hook_of_step_seq AS step_seq, \
            hook_index \
     FROM horsies.horsies_workflow_runs WHERE id = $1 AND retention_class_id = $2",
    &[ParameterType::Uuid, ParameterType::Int2],
);

static ARRIVE_AT_LIMIT: TypedStatement = TypedStatement::new(
    "end_hooks_arrive_at_limit",
    "SELECT status, due_at, wait_seq FROM horsies.horsies_run_limit_arrive_locked($1, $2, $3, $4, $5)",
    &[
        ParameterType::Int4,
        ParameterType::Uuid,
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int2,
    ],
);

static INSERT_ROUTE_PAIR: TypedStatement = TypedStatement::new(
    "end_hooks_insert_route_pair",
    "INSERT INTO horsies.horsies_route_priorities (route_id, priority) VALUES ($1, $2) \
     ON CONFLICT (route_id, priority) DO NOTHING",
    &[ParameterType::Int4, ParameterType::Int2],
);

static INSERT_HOOK_TASK_RUN: TypedStatement = TypedStatement::new(
    "end_hooks_insert_task_run",
    "WITH ins AS ( \
         INSERT INTO horsies.horsies_task_runs ( \
             id, workflow_run_id, limit_key_digest, sent_at, due_at, deadline, task_name_id, \
             route_id, options_id, step_seq, run_limit_id, priority, max_attempts, \
             retention_class_id, origin, hook_index, deadline_scope, invocation, input, \
             trace_id, trace_carrier \
         ) VALUES ( \
             $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, \
             1::smallint, $18, \
             (SELECT r.run_trace_id FROM horsies.horsies_workflow_runs r \
              WHERE r.id = $2 AND r.retention_class_id = $14), \
             (SELECT CASE WHEN $15 = 5 THEN \
                 horsies.horsies_span_carrier(r.run_trace_id, horsies.horsies_step_span_id(r.id, $10)) \
              ELSE horsies.horsies_span_carrier(r.run_trace_id, r.run_span_id) END \
              FROM horsies.horsies_workflow_runs r \
              WHERE r.id = $2 AND r.retention_class_id = $14) \
         ) \
         ON CONFLICT (id, retention_class_id) DO NOTHING \
         RETURNING id, workflow_run_id, origin, invocation, task_name_id, sent_at, step_seq \
     ), feed AS ( \
         INSERT INTO horsies.horsies_feed_pending (xact_id, seq, event_count, events) \
         SELECT pg_current_xact_id()::text::bigint, nextval('horsies.horsies_feed_pending_seq'), \
                1::smallint, \
                horsies.horsies_feed_event(1::smallint, ins.id, ins.workflow_run_id, ins.origin, \
                                   ins.invocation, ins.task_name_id::bigint, ins.sent_at, \
                                   CASE ins.origin WHEN 5 THEN int4send(ins.step_seq) END, \
                                   NULL::text) \
         FROM ins \
     ) \
     SELECT id FROM ins",
    &[
        ParameterType::Uuid,        // $1 id
        ParameterType::Uuid,        // $2 workflow_run_id (the owner)
        ParameterType::Uuid,        // $3 limit_key_digest
        ParameterType::Timestamptz, // $4 sent_at
        ParameterType::Timestamptz, // $5 due_at
        ParameterType::Timestamptz, // $6 deadline
        ParameterType::Int4,        // $7 task_name_id
        ParameterType::Int4,        // $8 route_id
        ParameterType::Int4,        // $9 options_id
        ParameterType::Int4,        // $10 step_seq
        ParameterType::Int4,        // $11 run_limit_id
        ParameterType::Int2,        // $12 priority
        ParameterType::Int2,        // $13 max_attempts
        ParameterType::Int2,        // $14 retention_class_id
        ParameterType::Int2,        // $15 origin (5 or 6)
        ParameterType::Int2,        // $16 hook_index
        ParameterType::Int2,        // $17 deadline_scope
        ParameterType::Bytea,       // $18 input (the reference)
    ],
);

static INSERT_HOOK_ATTEMPT_ENTRY: TypedStatement = TypedStatement::new(
    "end_hooks_insert_attempt_entry",
    "INSERT INTO horsies.horsies_attempt_queue ( \
         task_run_id, workflow_run_id, limit_key_digest, due_at, parked_at, limit_wait_seq, \
         deadline, route_id, task_name_id, run_limit_id, priority, state, attempt, claims, \
         origin, suspect_count, retention_class_id \
     ) VALUES ( \
         $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, 1::smallint, 0::smallint, \
         $13, 0::smallint, $14 \
     ) \
     ON CONFLICT (task_run_id) DO NOTHING",
    &[
        ParameterType::Uuid,        // $1 task_run_id
        ParameterType::Uuid,        // $2 workflow_run_id
        ParameterType::Uuid,        // $3 limit_key_digest
        ParameterType::Timestamptz, // $4 due_at
        ParameterType::Timestamptz, // $5 parked_at
        ParameterType::Int8,        // $6 limit_wait_seq
        ParameterType::Timestamptz, // $7 deadline
        ParameterType::Int4,        // $8 route_id
        ParameterType::Int4,        // $9 task_name_id
        ParameterType::Int4,        // $10 run_limit_id
        ParameterType::Int2,        // $11 priority
        ParameterType::Int2,        // $12 state (1 or 6)
        ParameterType::Int2,        // $13 origin
        ParameterType::Int2,        // $14 retention_class_id
    ],
);

static INSERT_HOOK_WORKFLOW_RUN: TypedStatement = TypedStatement::new(
    "end_hooks_insert_workflow_run",
    "WITH ins AS ( \
         INSERT INTO horsies.horsies_workflow_runs ( \
             id, root_workflow_run_id, request_digest, limit_key_digest, hook_of_workflow_run_id, \
             started_at, due_at, workflow_version_id, open_steps, failed_steps, next_ended_rank, \
             segment, segment_first_seq, run_limit_id, hook_of_step_seq, state, form, depth, \
             wake_up_state, wake_up_crash_count, wake_up_suspect_count, wake_up_placement, \
             build_stage, origin, hook_index, retention_class_id, input, deadline, \
             state_change_seq, trace_id, run_trace_id, run_span_id, trace_carrier \
         ) VALUES ( \
             $1, $2, $3, $4, $5, $6, $7, $8, 0, 0, 1, $9, $10, $11, $12, 1::smallint, $13, $14, \
             1::smallint, 0::smallint, 0::smallint, 1::smallint, $15, 6::smallint, $16, $17, $18, \
             $19, 1, \
             (SELECT r.run_trace_id FROM horsies.horsies_workflow_runs r \
              WHERE r.id = $5 AND r.retention_class_id = $17), \
             (SELECT r.run_trace_id FROM horsies.horsies_workflow_runs r \
              WHERE r.id = $5 AND r.retention_class_id = $17), \
             horsies.horsies_mint_span_id(), \
             (SELECT CASE WHEN $12 IS NULL THEN \
                 horsies.horsies_span_carrier(r.run_trace_id, r.run_span_id) \
              ELSE horsies.horsies_span_carrier(r.run_trace_id, horsies.horsies_step_span_id(r.id, $12)) END \
              FROM horsies.horsies_workflow_runs r \
              WHERE r.id = $5 AND r.retention_class_id = $17) \
         ) \
         ON CONFLICT (id, retention_class_id) DO NOTHING \
         RETURNING id, hook_of_workflow_run_id, origin, form, workflow_version_id, started_at, \
                   hook_of_step_seq \
     ), feed AS ( \
         INSERT INTO horsies.horsies_feed_pending (xact_id, seq, event_count, events) \
         SELECT pg_current_xact_id()::text::bigint, nextval('horsies.horsies_feed_pending_seq'), \
                1::smallint, \
                horsies.horsies_feed_event(4::smallint, ins.id, ins.hook_of_workflow_run_id, ins.origin, \
                                   ins.form, ins.workflow_version_id::bigint, ins.started_at, \
                                   int4send(ins.hook_of_step_seq), NULL::text) \
         FROM ins \
     ) \
     SELECT id FROM ins",
    &[
        ParameterType::Uuid,        // $1 id
        ParameterType::Uuid,        // $2 root_workflow_run_id
        ParameterType::Uuid,        // $3 request_digest
        ParameterType::Uuid,        // $4 limit_key_digest
        ParameterType::Uuid,        // $5 hook_of_workflow_run_id
        ParameterType::Timestamptz, // $6 started_at
        ParameterType::Timestamptz, // $7 due_at
        ParameterType::Int4,        // $8 workflow_version_id
        ParameterType::Int4,        // $9 segment
        ParameterType::Int4,        // $10 segment_first_seq
        ParameterType::Int4,        // $11 run_limit_id
        ParameterType::Int4,        // $12 hook_of_step_seq
        ParameterType::Int2,        // $13 form
        ParameterType::Int2,        // $14 depth
        ParameterType::Int2,        // $15 build_stage
        ParameterType::Int2,        // $16 hook_index
        ParameterType::Int2,        // $17 retention_class_id
        ParameterType::Bytea,       // $18 input (the reference)
        ParameterType::Timestamptz, // $19 deadline (the version's run deadline)
    ],
);

static INSERT_HOOK_WAKE_UP_ENTRY: TypedStatement = TypedStatement::new(
    "end_hooks_insert_wake_up_entry",
    "INSERT INTO horsies.horsies_wake_up_queue ( \
         workflow_run_id, limit_key_digest, due_at, parked_at, limit_wait_seq, route_id, \
         run_limit_id, priority, state, retention_class_id, deadline \
     ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11) \
     ON CONFLICT (workflow_run_id) DO NOTHING",
    &[
        ParameterType::Uuid,        // $1 workflow_run_id
        ParameterType::Uuid,        // $2 limit_key_digest
        ParameterType::Timestamptz, // $3 due_at
        ParameterType::Timestamptz, // $4 parked_at
        ParameterType::Int8,        // $5 limit_wait_seq
        ParameterType::Int4,        // $6 route_id
        ParameterType::Int4,        // $7 run_limit_id
        ParameterType::Int2,        // $8 priority
        ParameterType::Int2,        // $9 state (1 or 6)
        ParameterType::Int2,        // $10 retention_class_id
        ParameterType::Timestamptz, // $11 deadline (state 6: the run deadline)
    ],
);

static OWE_ROUTE_NOTICE: TypedStatement = TypedStatement::new(
    "end_hooks_owe_route_notice",
    "SELECT horsies.horsies_owe_notice($1, $2)",
    &[ParameterType::Text, ParameterType::Text],
);

/// One end whose hooks start: its owner run, its subject, the subject's list
/// and the facts of the list's targets, and the end's database time.
#[derive(Debug, Clone, Copy)]
pub(crate) struct HookStartInput<'a> {
    pub owner: &'a HookOwnerRun,
    pub subject: HookSubject,
    pub list: &'a EndHookList,
    pub targets: &'a HookTargets,
    pub now: DateTime<Utc>,
}

/// Starts each hook of one end. See the module text for the preconditions.
pub(crate) async fn start_end_hooks_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    input: HookStartInput<'_>,
    deadline: WorkDeadline,
) -> Result<HookStartReport, BrokerError> {
    let indexed = input.list.indexed();
    let mut starts = Vec::with_capacity(indexed.len());
    for (index, target_id) in indexed {
        let start = match input.targets.get(target_id) {
            HookTarget::Task(target) => {
                start_task_hook_in(tx, log, &input, index, target, deadline).await?
            }
            HookTarget::Workflow(target) => {
                start_workflow_hook_in(tx, log, &input, index, target, deadline).await?
            }
            HookTarget::DatabaseStepTask => {
                let cause = HookNotStartedCause::TargetIsNotAQueuedTask;
                write_hook_not_started_in(tx, log, &input, index, cause, deadline).await?;
                HookStart::NotStarted { index, cause }
            }
        };
        starts.push(start);
    }
    Ok(HookStartReport { starts })
}

/// Where a new hook entry starts: waiting, or in its limit's wait line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EntryPlace {
    Waiting { due_at: DateTime<Utc> },
    WaitsForLimitPlace { wait_seq: i64 },
}

impl EntryPlace {
    const fn state(self) -> i16 {
        match self {
            Self::Waiting { .. } => 1,
            Self::WaitsForLimitPlace { .. } => 6,
        }
    }
}

/// The answer of the limit arrival of one hook run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LimitArrival {
    Unlimited,
    Placed { key: (i32, Uuid), place: EntryPlace },
    Refused,
}

impl LimitArrival {
    fn key(self) -> (Option<i32>, Option<Uuid>) {
        match self {
            Self::Placed { key, .. } => (Some(key.0), Some(key.1)),
            Self::Unlimited | Self::Refused => (None, None),
        }
    }

    fn place(self, now: DateTime<Utc>) -> EntryPlace {
        match self {
            Self::Placed { place, .. } => place,
            Self::Unlimited | Self::Refused => EntryPlace::Waiting { due_at: now },
        }
    }
}

/// The new hook run that arrives at its target's run limit.
#[derive(Debug, Clone, Copy)]
struct LimitArrivalSubject {
    run_id: Uuid,
    /// 1 a task run, 2 a workflow run.
    kind: i16,
}

async fn arrive_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    input: &HookStartInput<'_>,
    limit: &HookTargetLimit,
    subject: LimitArrivalSubject,
    deadline: WorkDeadline,
) -> Result<LimitArrival, BrokerError> {
    let owner = input.owner.run;
    let Some(key) = limit.key(owner.workflow_run_id) else {
        return Ok(LimitArrival::Unlimited);
    };
    let now = input.now;
    let subject_id = subject.run_id;
    let bound = ARRIVE_AT_LIMIT
        .bind()
        .value(&key.0)
        .value(&key.1)
        .value(&subject_id)
        .value(&subject.kind)
        .value(&owner.retention_class_id)
        .finish();
    let row = one_row(query_in(tx, log, &bound, deadline).await?, &ARRIVE_AT_LIMIT)?;
    let status: String = column(&row, &ARRIVE_AT_LIMIT, "status")?;
    let due_at: Option<DateTime<Utc>> = column(&row, &ARRIVE_AT_LIMIT, "due_at")?;
    let wait_seq: Option<i64> = column(&row, &ARRIVE_AT_LIMIT, "wait_seq")?;
    match (status.as_str(), wait_seq) {
        ("REFUSED", _) => Ok(LimitArrival::Refused),
        ("WAITING", Some(wait_seq)) => Ok(LimitArrival::Placed {
            key,
            place: EntryPlace::WaitsForLimitPlace { wait_seq },
        }),
        ("HELD", _) => Ok(LimitArrival::Placed {
            key,
            place: EntryPlace::Waiting {
                due_at: due_at.map_or(now, |due| due.max(now)),
            },
        }),
        (other, found_seq) => panic!(
            "end hook limit arrival of {subject_id}: horsies_arrive_at_limit answered status \
             {other:?} with wait seq {found_seq:?}, outside its answers"
        ),
    }
}

/// The owner facts that a hook run stores, as this end expects them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ExpectedHookOwner {
    owner_run_id: Uuid,
    origin: i16,
    step_seq: Option<i32>,
    index: HookIndex,
}

impl ExpectedHookOwner {
    fn of(input: &HookStartInput<'_>, origin: i16, index: HookIndex) -> Self {
        Self {
            owner_run_id: input.owner.run.workflow_run_id,
            origin,
            step_seq: input.subject.stored_step_seq(),
            index,
        }
    }
}

/// Whether the hook run of `id` exists. When it does, its owner facts must be
/// this end's: another owner at a fixed id is a defect.
async fn hook_run_exists_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    probe: &'static TypedStatement,
    (id, class): (Uuid, i16),
    expected: ExpectedHookOwner,
    deadline: WorkDeadline,
) -> Result<bool, BrokerError> {
    let bound = probe.bind().value(&id).value(&class).finish();
    let Some(row) = first_row(query_in(tx, log, &bound, deadline).await?) else {
        return Ok(false);
    };
    let found_owner: Option<Uuid> = column(&row, probe, "workflow_run_id")?;
    let found_origin: i16 = column(&row, probe, "origin")?;
    let found_step: Option<i32> = column(&row, probe, "step_seq")?;
    let found_index: Option<i16> = column(&row, probe, "hook_index")?;
    let same = found_owner == Some(expected.owner_run_id)
        && found_origin == expected.origin
        && found_step == expected.step_seq
        && found_index == Some(expected.index.get());
    assert!(
        same,
        "end hook run {id} exists with owner {found_owner:?}, origin {found_origin}, step \
         {found_step:?}, hook {found_index:?}; this end expected {expected:?}: an engine-made id \
         names one hook only"
    );
    Ok(true)
}

/// Inserts the route pairs `pairs` (route, priority) in ascending order. A pair
/// that exists stays as it is.
pub(crate) async fn insert_route_pairs_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    pairs: &[(i32, i16)],
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let mut sorted = pairs.to_vec();
    sorted.sort_unstable();
    sorted.dedup();
    for (route_id, priority) in sorted {
        insert_route_pair_in(tx, log, route_id, priority, deadline).await?;
    }
    Ok(())
}

async fn insert_route_pair_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    route_id: i32,
    priority: i16,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let bound = INSERT_ROUTE_PAIR
        .bind()
        .value(&route_id)
        .value(&priority)
        .finish();
    let _inserted: u64 = execute_in(tx, log, &bound, deadline).await?;
    Ok(())
}

async fn owe_route_notice_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    route_id: i32,
    run_id: Uuid,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let channel = format!("horsies_route_{route_id}");
    let payload = run_id.to_string();
    let bound = OWE_ROUTE_NOTICE
        .bind()
        .value(&channel)
        .value(&payload)
        .finish();
    let _rows = query_in(tx, log, &bound, deadline).await?;
    Ok(())
}

/// The `origin` of a task run that the end of a workflow step starts (a step
/// end hook).
pub(crate) const ORIGIN_STEP_END_HOOK: i16 = 5;

/// The `origin` of a task run that the end of a workflow run starts (a run
/// end hook).
pub(crate) const ORIGIN_RUN_END_HOOK: i16 = 6;

const fn task_origin(subject: HookSubject) -> i16 {
    match subject {
        HookSubject::StepEnd { .. } => ORIGIN_STEP_END_HOOK,
        HookSubject::RunEnd => ORIGIN_RUN_END_HOOK,
    }
}

async fn start_task_hook_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    input: &HookStartInput<'_>,
    index: HookIndex,
    target: &TaskHookTarget,
    deadline: WorkDeadline,
) -> Result<HookStart, BrokerError> {
    let id = hook_task_run_id(input.owner, input.subject, index);
    let run = HookRun::Task(id);
    let origin = task_origin(input.subject);
    let expected = ExpectedHookOwner::of(input, origin, index);
    let class = input.owner.run.retention_class_id;
    if hook_run_exists_in(
        tx,
        log,
        &PROBE_HOOK_TASK_RUN,
        (id, class),
        expected,
        deadline,
    )
    .await?
    {
        return Ok(HookStart::AlreadyStarted { index, run });
    }
    let subject = LimitArrivalSubject {
        run_id: id,
        kind: LIMIT_SUBJECT_TASK_RUN,
    };
    let arrival = arrive_in(tx, log, input, &target.limit, subject, deadline).await?;
    if arrival == LimitArrival::Refused {
        let cause = HookNotStartedCause::RunLimitFull;
        write_hook_not_started_in(tx, log, input, index, cause, deadline).await?;
        return Ok(HookStart::NotStarted { index, cause });
    }
    let priority = input.owner.wake_up_priority;
    insert_route_pair_in(tx, log, target.attempt_route_id, priority, deadline).await?;
    let rows = TaskRunRows::new(input, index, target, arrival, id);
    insert_task_run_in(tx, log, &rows, deadline).await?;
    insert_attempt_entry_in(tx, log, &rows, deadline).await?;
    if let EntryPlace::Waiting { .. } = rows.place {
        owe_route_notice_in(tx, log, target.attempt_route_id, id, deadline).await?;
    }
    Ok(HookStart::Started { index, run })
}

/// The column values of one hook task run and its attempt entry.
struct TaskRunRows<'a> {
    id: Uuid,
    input: &'a HookStartInput<'a>,
    index: HookIndex,
    target: &'a TaskHookTarget,
    limit: (Option<i32>, Option<Uuid>),
    place: EntryPlace,
    deadline_at: Option<DateTime<Utc>>,
}

impl<'a> TaskRunRows<'a> {
    fn new(
        input: &'a HookStartInput<'a>,
        index: HookIndex,
        target: &'a TaskHookTarget,
        arrival: LimitArrival,
        id: Uuid,
    ) -> Self {
        let deadline_at = target.deadline.instant_after(input.now);
        Self {
            id,
            input,
            index,
            target,
            limit: arrival.key(),
            place: arrival.place(input.now),
            deadline_at,
        }
    }

    fn due_at(&self) -> DateTime<Utc> {
        match self.place {
            EntryPlace::Waiting { due_at } => due_at,
            EntryPlace::WaitsForLimitPlace { .. } => self.input.now,
        }
    }

    fn deadline_scope(&self) -> Option<i16> {
        self.deadline_at.map(|_| DEADLINE_BEFORE_EVERY_ATTEMPT)
    }

    fn reference(&self) -> Vec<u8> {
        EndHookReference {
            owner: self.input.owner.run,
            subject: self.input.subject,
        }
        .encode()
    }
}

async fn insert_task_run_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    rows: &TaskRunRows<'_>,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let owner = rows.input.owner.run;
    let reference = rows.reference();
    let due_at = rows.due_at();
    let step_seq = rows.input.subject.stored_step_seq();
    let origin = task_origin(rows.input.subject);
    let hook_index = rows.index.get();
    let deadline_scope = rows.deadline_scope();
    let bound = INSERT_HOOK_TASK_RUN
        .bind()
        .value(&rows.id)
        .value(&owner.workflow_run_id)
        .value(&rows.limit.1)
        .value(&rows.input.now)
        .value(&due_at)
        .value(&rows.deadline_at)
        .value(&rows.target.task_name_id)
        .value(&rows.target.attempt_route_id)
        .value(&rows.target.options_id)
        .value(&step_seq)
        .value(&rows.limit.0)
        .value(&rows.input.owner.wake_up_priority)
        .value(&rows.target.max_attempts)
        .value(&owner.retention_class_id)
        .value(&origin)
        .value(&hook_index)
        .value(&deadline_scope)
        .value(&reference)
        .finish();
    let inserted = query_in(tx, log, &bound, deadline).await?;
    assert!(
        !inserted.is_empty(),
        "end hook task run {} was written by another transaction after this end's probe; the \
         locks of the end let one transaction write it",
        rows.id
    );
    Ok(())
}

async fn insert_attempt_entry_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    rows: &TaskRunRows<'_>,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let (parked_at, wait_seq) = match rows.place {
        EntryPlace::Waiting { .. } => (None, None),
        EntryPlace::WaitsForLimitPlace { wait_seq } => (Some(rows.input.now), Some(wait_seq)),
    };
    let due_at = rows.due_at();
    let state = rows.place.state();
    let origin = task_origin(rows.input.subject);
    let bound = INSERT_HOOK_ATTEMPT_ENTRY
        .bind()
        .value(&rows.id)
        .value(&rows.input.owner.run.workflow_run_id)
        .value(&rows.limit.1)
        .value(&due_at)
        .value(&parked_at)
        .value(&wait_seq)
        .value(&rows.deadline_at)
        .value(&rows.target.attempt_route_id)
        .value(&rows.target.task_name_id)
        .value(&rows.limit.0)
        .value(&rows.input.owner.wake_up_priority)
        .value(&state)
        .value(&origin)
        .value(&rows.input.owner.run.retention_class_id)
        .finish();
    let _inserted: u64 = execute_in(tx, log, &bound, deadline).await?;
    Ok(())
}

async fn start_workflow_hook_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    input: &HookStartInput<'_>,
    index: HookIndex,
    target: &WorkflowHookTarget,
    deadline: WorkDeadline,
) -> Result<HookStart, BrokerError> {
    let depth = input.owner.depth.saturating_add(1);
    let past_bound = usize::try_from(depth).map_or(true, |value| {
        value > usize::from(WORKFLOW_TREE_DEPTH_MAXIMUM)
    });
    if past_bound {
        let cause = HookNotStartedCause::DepthLimitReached;
        write_hook_not_started_in(tx, log, input, index, cause, deadline).await?;
        return Ok(HookStart::NotStarted { index, cause });
    }
    let id = hook_workflow_run_id(input.owner, input.subject, index);
    let run = HookRun::Workflow(id);
    let expected = ExpectedHookOwner::of(input, 6, index);
    let class = input.owner.run.retention_class_id;
    let probe = &PROBE_HOOK_WORKFLOW_RUN;
    if hook_run_exists_in(tx, log, probe, (id, class), expected, deadline).await? {
        return Ok(HookStart::AlreadyStarted { index, run });
    }
    let subject = LimitArrivalSubject {
        run_id: id,
        kind: LIMIT_SUBJECT_WORKFLOW_RUN,
    };
    let arrival = arrive_in(tx, log, input, &target.limit, subject, deadline).await?;
    if arrival == LimitArrival::Refused {
        let cause = HookNotStartedCause::RunLimitFull;
        write_hook_not_started_in(tx, log, input, index, cause, deadline).await?;
        return Ok(HookStart::NotStarted { index, cause });
    }
    let route = target.wake_up_route_id;
    insert_route_pair_in(tx, log, route, target.wake_up_priority, deadline).await?;
    let rows = WorkflowRunRows {
        id,
        input,
        index,
        target,
        depth,
        limit: arrival.key(),
        place: arrival.place(input.now),
    };
    insert_workflow_run_in(tx, log, &rows, deadline).await?;
    insert_wake_up_entry_in(tx, log, &rows, deadline).await?;
    if let EntryPlace::Waiting { .. } = rows.place {
        owe_route_notice_in(tx, log, route, id, deadline).await?;
    }
    Ok(HookStart::Started { index, run })
}

/// The column values of one hook workflow run and its first wake-up entry.
struct WorkflowRunRows<'a> {
    id: Uuid,
    input: &'a HookStartInput<'a>,
    index: HookIndex,
    target: &'a WorkflowHookTarget,
    depth: i16,
    limit: (Option<i32>, Option<Uuid>),
    place: EntryPlace,
}

impl WorkflowRunRows<'_> {
    fn due_at(&self) -> DateTime<Utc> {
        match self.place {
            EntryPlace::Waiting { due_at } => due_at,
            EntryPlace::WaitsForLimitPlace { .. } => self.input.now,
        }
    }

    /// `(build_stage, segment, segment_first_seq)` of a new run of the form.
    /// The run deadline: the version's run deadline after the run's due time.
    fn run_deadline_at(&self) -> Option<DateTime<Utc>> {
        self.target.run_deadline.instant_after(self.due_at())
    }

    const fn form_facts(&self) -> (Option<i16>, Option<i32>, Option<i32>) {
        match self.target.form {
            WorkflowForm::Graph => (Some(2), None, None),
            WorkflowForm::DurableFunction => (None, Some(1), Some(0)),
        }
    }
}

async fn insert_workflow_run_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    rows: &WorkflowRunRows<'_>,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let owner = rows.input.owner;
    let reference = EndHookReference {
        owner: owner.run,
        subject: rows.input.subject,
    }
    .encode();
    let target = rows.target;
    let request_digest =
        workflow_request_digest(&target.workflow_name, target.version, &reference, &[]);
    let (build_stage, segment, segment_first_seq) = rows.form_facts();
    let due_at = rows.due_at();
    let step_seq = rows.input.subject.stored_step_seq();
    let form = target.form.as_i16();
    let hook_index = rows.index.get();
    let run_deadline_at = rows.run_deadline_at();
    let bound = INSERT_HOOK_WORKFLOW_RUN
        .bind()
        .value(&rows.id)
        .value(&owner.root_workflow_run_id)
        .value(&request_digest)
        .value(&rows.limit.1)
        .value(&owner.run.workflow_run_id)
        .value(&rows.input.now)
        .value(&due_at)
        .value(&target.workflow_version_id)
        .value(&segment)
        .value(&segment_first_seq)
        .value(&rows.limit.0)
        .value(&step_seq)
        .value(&form)
        .value(&rows.depth)
        .value(&build_stage)
        .value(&hook_index)
        .value(&owner.run.retention_class_id)
        .value(&reference)
        .value(&run_deadline_at)
        .finish();
    let inserted = query_in(tx, log, &bound, deadline).await?;
    assert!(
        !inserted.is_empty(),
        "end hook workflow run {} was written by another transaction after this end's probe; the \
         locks of the end let one transaction write it",
        rows.id
    );
    Ok(())
}

async fn insert_wake_up_entry_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    rows: &WorkflowRunRows<'_>,
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let (parked_at, wait_seq, entry_deadline) = match rows.place {
        EntryPlace::Waiting { .. } => (None, None, None),
        EntryPlace::WaitsForLimitPlace { wait_seq } => {
            (Some(rows.input.now), Some(wait_seq), rows.run_deadline_at())
        }
    };
    let due_at = rows.due_at();
    let state = rows.place.state();
    let bound = INSERT_HOOK_WAKE_UP_ENTRY
        .bind()
        .value(&rows.id)
        .value(&rows.limit.1)
        .value(&due_at)
        .value(&parked_at)
        .value(&wait_seq)
        .value(&rows.target.wake_up_route_id)
        .value(&rows.limit.0)
        .value(&rows.target.wake_up_priority)
        .value(&state)
        .value(&rows.input.owner.run.retention_class_id)
        .value(&entry_deadline)
        .finish();
    let _inserted: u64 = execute_in(tx, log, &bound, deadline).await?;
    Ok(())
}
