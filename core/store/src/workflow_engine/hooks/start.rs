//! The hook starts: the writes that a transaction makes for the hooks of the
//! ends that it writes.
//!
//! One transaction can write many ends: the slice of a wake-up, or the ending
//! of a run. [`start_hooks_of_ends_in`] writes the hook runs of all of them with
//! set statements, so its statements do not grow with the ends or the hooks. A
//! statement writes at most [`FEED_GROUP_EVENTS_MAXIMUM`] runs with one feed
//! group; a caller that bounds its hook runs by that number sends each
//! statement once.
//!
//! Preconditions, which every caller keeps:
//! - The transaction writes each subject's end, under the locks of that end.
//! - It took the limit key lock of every limited target of the lists (see
//!   [`super::targets::HookTargets::limit_keys`]) before its first in-flight
//!   write, in ascending second key with its other limit key locks.
//!
//! Effects per hook: a task target gets its route pair, its task run (origin 5
//! or 6) and its attempt entry; a workflow target gets its route pair, its
//! workflow run (origin 6, one level deeper in the tree) and its first wake-up
//! entry. A target whose run would pass the tree depth bound, whose `REFUSE`
//! limit has no free place, or whose task a later deploy made a database step
//! task, gets no run: the owner run gets the event 'end hook not started' with
//! the cause, and the end goes on. A hook run that exists already (a repeated
//! end) is checked for its owner and left as it is. Each distinct route of a
//! new entry that is ready gets one owed notice. Nothing here locks, checks or
//! wakes the owner run. It does not commit.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeMap, BTreeSet, HashMap};

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{column, execute_in, one_row, query_in, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::run_limits::{move_promoted_entries_in, ArrivedWaiting};
use crate::history::identity::fingerprint::workflow_request_digest;
use crate::workflow_engine::hooks::events::{write_hooks_not_started_in, HookNotStarted};
use crate::workflow_engine::hooks::ids::{hook_task_run_id, hook_workflow_run_id};
use crate::workflow_engine::hooks::model::{
    EndHookList, HookIndex, HookOwnerRun, HookRun, HookStart, HookStartReport, HookSubject,
};
use crate::workflow_engine::hooks::reference::EndHookReference;
use crate::workflow_engine::hooks::refused_step::{RefusedStart, RefusedStepEnd};
use crate::workflow_engine::hooks::targets::{
    HookTarget, HookTargets, TaskHookTarget, WorkflowHookTarget,
};
use crate::workflow_engine::started_entries::owe_start_notices_on_routes_in;
use perennial_core_db::db::{ParameterType, Transaction, TypedStatement, WorkDeadline};
use perennial_core_model::compiled_once::compiled_once;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::defaults::{
    FEED_GROUP_EVENTS_MAXIMUM, WORKFLOW_TREE_DEPTH_MAXIMUM,
};
use perennial_core_model::events::feed_codes::HookNotStartedCause;

/// `deadline_scope` 2: the deadline holds before every attempt.
const DEADLINE_BEFORE_EVERY_ATTEMPT: i16 = 2;
/// `perennial_run_limit_arrive_locked` subject kinds.
const LIMIT_SUBJECT_TASK_RUN: i16 = 1;
const LIMIT_SUBJECT_WORKFLOW_RUN: i16 = 2;

// The probes read each id by the primary key of its partition, under any plan. The
// hook runs of one owner have the birth time of its tree, so their ids are in one
// leaf: the bounds `$3` and `$4`, the least and the greatest id, let the planner
// open and lock that leaf only.
static PROBE_HOOK_TASK_RUNS: TypedStatement = TypedStatement::new(
    "end_hooks_probe_task_runs",
    "SELECT found.id, found.workflow_run_id, found.origin, found.step_seq, found.hook_index \
     FROM pg_catalog.unnest($1::uuid[]) AS u(id) \
     CROSS JOIN LATERAL ( \
         SELECT t.id, t.workflow_run_id, t.origin, t.step_seq, t.hook_index \
         FROM perennial.perennial_task_runs t \
         WHERE t.id = u.id AND t.retention_class_id = $2 AND t.id BETWEEN $3 AND $4 \
         OFFSET 0 \
     ) AS found",
    &[
        ParameterType::UuidArray,
        ParameterType::Int2,
        ParameterType::Uuid,
        ParameterType::Uuid,
    ],
);

static PROBE_HOOK_WORKFLOW_RUNS: TypedStatement = TypedStatement::new(
    "end_hooks_probe_workflow_runs",
    "SELECT found.id, found.workflow_run_id, found.origin, found.step_seq, found.hook_index \
     FROM pg_catalog.unnest($1::uuid[]) AS u(id) \
     CROSS JOIN LATERAL ( \
         SELECT r.id, r.hook_of_workflow_run_id AS workflow_run_id, r.origin, \
                r.hook_of_step_seq AS step_seq, r.hook_index \
         FROM perennial.perennial_workflow_runs r \
         WHERE r.id = u.id AND r.retention_class_id = $2 AND r.id BETWEEN $3 AND $4 \
         OFFSET 0 \
     ) AS found",
    &[
        ParameterType::UuidArray,
        ParameterType::Int2,
        ParameterType::Uuid,
        ParameterType::Uuid,
    ],
);

// The function runs once per row of the arrays, in their order, and each call
// sees the places that the calls before it took.
static ARRIVE_AT_LIMITS: TypedStatement = TypedStatement::new(
    "end_hooks_arrive_at_limits",
    "SELECT u.subject_id, a.status, a.due_at, a.wait_seq \
     FROM unnest($1::int4[], $2::uuid[], $3::uuid[], $4::int2[]) \
          WITH ORDINALITY AS u(run_limit_id, key_digest, subject_id, subject_kind, ord) \
     CROSS JOIN LATERAL perennial.perennial_run_limit_arrive_locked( \
         u.run_limit_id, u.key_digest, u.subject_id, u.subject_kind, $5) AS a \
     ORDER BY u.ord",
    &[
        ParameterType::Int4Array,
        ParameterType::UuidArray,
        ParameterType::UuidArray,
        ParameterType::Int2Array,
        ParameterType::Int2,
    ],
);

static INSERT_ROUTE_PAIRS: TypedStatement = TypedStatement::new(
    "end_hooks_insert_route_pairs",
    "INSERT INTO perennial.perennial_route_priorities (route_id, priority) \
     SELECT DISTINCT r, p \
     FROM unnest($1::int4[], $2::int2[]) AS u(r, p) \
     ORDER BY 1, 2 \
     ON CONFLICT (route_id, priority) DO NOTHING",
    &[ParameterType::Int4Array, ParameterType::Int2Array],
);

static INSERT_HOOK_TASK_RUNS: TypedStatement = TypedStatement::new(
    "end_hooks_insert_task_runs",
    "WITH ins AS ( \
         INSERT INTO perennial.perennial_task_runs ( \
             id, workflow_run_id, limit_key_digest, sent_at, due_at, deadline, task_name_id, \
             route_id, options_id, step_seq, run_limit_id, priority, max_attempts, \
             retention_class_id, origin, hook_index, deadline_scope, invocation, input, \
             trace_id, trace_carrier \
         ) \
         SELECT \
             u.id, $1, u.limit_key_digest, $2, u.due_at, u.deadline, u.task_name_id, \
             u.route_id, u.options_id, u.step_seq, u.run_limit_id, $3, u.max_attempts, \
             $4, u.origin, u.hook_index, u.deadline_scope, 1::smallint, u.input, \
             $19, \
             perennial.perennial_span_carrier( \
                 $19, \
                 CASE WHEN u.step_seq IS NOT NULL \
                      THEN perennial.perennial_step_span_id($1, u.step_seq) \
                      ELSE $20 END) \
         FROM unnest( \
             $5::uuid[], $6::uuid[], $7::timestamptz[], $8::timestamptz[], $9::int4[], \
             $10::int4[], $11::int4[], $12::int4[], $13::int4[], $14::int2[], $15::int2[], \
             $16::int2[], $17::int2[], $18::bytea[] \
         ) WITH ORDINALITY AS u( \
             id, limit_key_digest, due_at, deadline, task_name_id, \
             route_id, options_id, step_seq, run_limit_id, max_attempts, origin, \
             hook_index, deadline_scope, input, ord \
         ) \
         ORDER BY u.ord \
         ON CONFLICT (id, retention_class_id) DO NOTHING \
         RETURNING id, workflow_run_id, origin, invocation, task_name_id, sent_at, step_seq, \
                   hook_index \
     ), feed AS ( \
         INSERT INTO perennial.perennial_feed_pending (xact_id, seq, event_count, events) \
         SELECT pg_current_xact_id()::text::bigint, pg_catalog.nextval('perennial.perennial_feed_pending_seq'::regclass), \
                count(*)::smallint, \
                string_agg( \
                    perennial.perennial_feed_event(1::smallint, ins.id, ins.workflow_run_id, \
                                       ins.origin, ins.invocation, ins.task_name_id::bigint, \
                                       ins.sent_at, \
                                       CASE ins.origin WHEN 5 THEN int4send(ins.step_seq) END, \
                                       NULL::text), \
                    ''::bytea ORDER BY ins.step_seq, ins.hook_index) \
         FROM ins \
         HAVING count(*) > 0 \
     ) \
     SELECT count(*) AS inserted FROM ins",
    &[
        ParameterType::Uuid,             // $1 workflow_run_id (the owner)
        ParameterType::Timestamptz,      // $2 sent_at
        ParameterType::Int2,             // $3 priority
        ParameterType::Int2,             // $4 retention_class_id
        ParameterType::UuidArray,        // $5 ids
        ParameterType::UuidArray,        // $6 limit_key_digests
        ParameterType::TimestamptzArray, // $7 due_ats
        ParameterType::TimestamptzArray, // $8 deadlines
        ParameterType::Int4Array,        // $9 task_name_ids
        ParameterType::Int4Array,        // $10 route_ids
        ParameterType::Int4Array,        // $11 options_ids
        ParameterType::Int4Array,        // $12 step_seqs (NULL: the end of the run)
        ParameterType::Int4Array,        // $13 run_limit_ids
        ParameterType::Int2Array,        // $14 max_attempts
        ParameterType::Int2Array,        // $15 origins (5 or 6)
        ParameterType::Int2Array,        // $16 hook_indexes
        ParameterType::Int2Array,        // $17 deadline_scopes
        ParameterType::ByteaArray,       // $18 inputs (the references)
        ParameterType::Uuid,             // $19 the trace of the owner run
        ParameterType::Int8,             // $20 the span of the owner run
    ],
);

static INSERT_HOOK_ATTEMPT_ENTRIES: TypedStatement = TypedStatement::new(
    "end_hooks_insert_attempt_entries",
    "INSERT INTO perennial.perennial_attempt_queue ( \
         task_run_id, workflow_run_id, limit_key_digest, due_at, parked_at, limit_wait_seq, \
         deadline, route_id, task_name_id, run_limit_id, priority, state, attempt, claims, \
         origin, suspect_count, retention_class_id \
     ) \
     SELECT \
         u.task_run_id, $1, u.limit_key_digest, u.due_at, u.parked_at, u.limit_wait_seq, \
         u.deadline, u.route_id, u.task_name_id, u.run_limit_id, $2, u.state, 1::smallint, \
         0::smallint, u.origin, 0::smallint, $3 \
     FROM unnest( \
         $4::uuid[], $5::uuid[], $6::timestamptz[], $7::timestamptz[], $8::int8[], \
         $9::timestamptz[], $10::int4[], $11::int4[], $12::int4[], $13::int2[], $14::int2[] \
     ) WITH ORDINALITY AS u( \
         task_run_id, limit_key_digest, due_at, parked_at, limit_wait_seq, \
         deadline, route_id, task_name_id, run_limit_id, state, origin, ord \
     ) \
     ORDER BY u.ord \
     ON CONFLICT (task_run_id) DO NOTHING",
    &[
        ParameterType::Uuid,             // $1 workflow_run_id
        ParameterType::Int2,             // $2 priority
        ParameterType::Int2,             // $3 retention_class_id
        ParameterType::UuidArray,        // $4 task_run_ids
        ParameterType::UuidArray,        // $5 limit_key_digests
        ParameterType::TimestamptzArray, // $6 due_ats
        ParameterType::TimestamptzArray, // $7 parked_ats
        ParameterType::Int8Array,        // $8 limit_wait_seqs
        ParameterType::TimestamptzArray, // $9 deadlines
        ParameterType::Int4Array,        // $10 route_ids
        ParameterType::Int4Array,        // $11 task_name_ids
        ParameterType::Int4Array,        // $12 run_limit_ids
        ParameterType::Int2Array,        // $13 states (1 or 6)
        ParameterType::Int2Array,        // $14 origins
    ],
);

static INSERT_HOOK_WORKFLOW_RUNS: TypedStatement = TypedStatement::new(
    "end_hooks_insert_workflow_runs",
    "WITH ins AS ( \
         INSERT INTO perennial.perennial_workflow_runs ( \
             id, root_workflow_run_id, request_digest, limit_key_digest, hook_of_workflow_run_id, \
             started_at, due_at, workflow_version_id, open_steps, failed_steps, next_ended_rank, \
             segment, segment_first_seq, run_limit_id, hook_of_step_seq, state, form, depth, \
             wake_up_state, wake_up_crash_count, wake_up_suspect_count, wake_up_placement, \
             build_stage, origin, hook_index, retention_class_id, input, deadline, \
             state_change_seq, trace_id, run_trace_id, run_span_id, trace_carrier \
         ) \
         SELECT \
             u.id, $1, u.request_digest, u.limit_key_digest, $2, \
             $3, u.due_at, u.workflow_version_id, 0, 0, 1, \
             u.segment, u.segment_first_seq, u.run_limit_id, u.hook_of_step_seq, 1::smallint, \
             u.form, $4, \
             1::smallint, 0::smallint, 0::smallint, 1::smallint, \
             u.build_stage, 6::smallint, u.hook_index, $5, u.input, u.deadline, \
             1, \
             $20, \
             $20, \
             perennial.perennial_mint_span_id(), \
             perennial.perennial_span_carrier( \
                 $20, \
                 CASE WHEN u.hook_of_step_seq IS NOT NULL \
                      THEN perennial.perennial_step_span_id($2, u.hook_of_step_seq) \
                      ELSE $21 END) \
         FROM unnest( \
             $6::uuid[], $7::uuid[], $8::uuid[], $9::timestamptz[], $10::int4[], \
             $11::int4[], $12::int4[], $13::int4[], $14::int4[], $15::int2[], $16::int2[], \
             $17::int2[], $18::bytea[], $19::timestamptz[] \
         ) WITH ORDINALITY AS u( \
             id, request_digest, limit_key_digest, due_at, workflow_version_id, \
             segment, segment_first_seq, run_limit_id, hook_of_step_seq, form, build_stage, \
             hook_index, input, deadline, ord \
         ) \
         ORDER BY u.ord \
         ON CONFLICT (id, retention_class_id) DO NOTHING \
         RETURNING id, hook_of_workflow_run_id, origin, form, workflow_version_id, started_at, \
                   hook_of_step_seq, hook_index \
     ), feed AS ( \
         INSERT INTO perennial.perennial_feed_pending (xact_id, seq, event_count, events) \
         SELECT pg_current_xact_id()::text::bigint, pg_catalog.nextval('perennial.perennial_feed_pending_seq'::regclass), \
                count(*)::smallint, \
                string_agg( \
                    perennial.perennial_feed_event(4::smallint, ins.id, ins.hook_of_workflow_run_id, \
                                       ins.origin, ins.form, ins.workflow_version_id::bigint, \
                                       ins.started_at, int4send(ins.hook_of_step_seq), \
                                       NULL::text), \
                    ''::bytea ORDER BY ins.hook_of_step_seq, ins.hook_index) \
         FROM ins \
         HAVING count(*) > 0 \
     ) \
     SELECT count(*) AS inserted FROM ins",
    &[
        ParameterType::Uuid,             // $1 root_workflow_run_id
        ParameterType::Uuid,             // $2 hook_of_workflow_run_id
        ParameterType::Timestamptz,      // $3 started_at
        ParameterType::Int2,             // $4 depth
        ParameterType::Int2,             // $5 retention_class_id
        ParameterType::UuidArray,        // $6 ids
        ParameterType::UuidArray,        // $7 request_digests
        ParameterType::UuidArray,        // $8 limit_key_digests
        ParameterType::TimestamptzArray, // $9 due_ats
        ParameterType::Int4Array,        // $10 workflow_version_ids
        ParameterType::Int4Array,        // $11 segments
        ParameterType::Int4Array,        // $12 segment_first_seqs
        ParameterType::Int4Array,        // $13 run_limit_ids
        ParameterType::Int4Array,        // $14 hook_of_step_seqs (NULL: the end of the run)
        ParameterType::Int2Array,        // $15 forms
        ParameterType::Int2Array,        // $16 build_stages
        ParameterType::Int2Array,        // $17 hook_indexes
        ParameterType::ByteaArray,       // $18 inputs (the references)
        ParameterType::TimestamptzArray, // $19 deadlines (the run deadline of each version)
        ParameterType::Uuid,             // $20 the trace of the owner run
        ParameterType::Int8,             // $21 the span of the owner run
    ],
);

static INSERT_HOOK_WAKE_UP_ENTRIES: TypedStatement = TypedStatement::new(
    "end_hooks_insert_wake_up_entries",
    "INSERT INTO perennial.perennial_wake_up_queue ( \
         workflow_run_id, limit_key_digest, due_at, parked_at, limit_wait_seq, route_id, \
         run_limit_id, priority, state, retention_class_id, deadline \
     ) \
     SELECT \
         u.workflow_run_id, u.limit_key_digest, u.due_at, u.parked_at, u.limit_wait_seq, \
         u.route_id, u.run_limit_id, u.priority, u.state, $1, u.deadline \
     FROM unnest( \
         $2::uuid[], $3::uuid[], $4::timestamptz[], $5::timestamptz[], $6::int8[], \
         $7::int4[], $8::int4[], $9::int2[], $10::int2[], $11::timestamptz[] \
     ) WITH ORDINALITY AS u( \
         workflow_run_id, limit_key_digest, due_at, parked_at, limit_wait_seq, \
         route_id, run_limit_id, priority, state, deadline, ord \
     ) \
     ORDER BY u.ord \
     ON CONFLICT (workflow_run_id) DO NOTHING",
    &[
        ParameterType::Int2,             // $1 retention_class_id
        ParameterType::UuidArray,        // $2 workflow_run_ids
        ParameterType::UuidArray,        // $3 limit_key_digests
        ParameterType::TimestamptzArray, // $4 due_ats
        ParameterType::TimestamptzArray, // $5 parked_ats
        ParameterType::Int8Array,        // $6 limit_wait_seqs
        ParameterType::Int4Array,        // $7 route_ids
        ParameterType::Int4Array,        // $8 run_limit_ids
        ParameterType::Int2Array,        // $9 priorities
        ParameterType::Int2Array,        // $10 states (1 or 6)
        ParameterType::TimestamptzArray, // $11 deadlines (state 6: the run deadline)
    ],
);

/// One end that the transaction writes, with the hook list of its subject.
#[derive(Debug, Clone, Copy)]
pub(crate) struct EndedSubject<'a> {
    pub subject: HookSubject,
    pub list: &'a EndHookList,
    pub end: SubjectEnd<'a>,
}

/// Where the hook runs of an end find it.
#[derive(Debug, Clone, Copy)]
pub(crate) enum SubjectEnd<'a> {
    /// In the rows of the subject and of its work: each hook run stores a
    /// reference to them.
    InItsRows,
    /// In no row, because the start of the step was refused: each hook run stores
    /// the end.
    OfRefusedStart(RefusedStart<'a>),
}

/// The ends whose hooks start: their owner run, each end with its hook list,
/// the facts of the targets of every list, and the database time of the ends.
#[derive(Debug, Clone, Copy)]
pub(crate) struct HookStartBatch<'a> {
    pub owner: &'a HookOwnerRun,
    pub ends: &'a [EndedSubject<'a>],
    pub targets: &'a HookTargets,
    pub now: DateTime<Utc>,
}

/// One end whose hooks start: its owner run, its subject, the subject's list
/// and the facts of the list's targets, and the end's database time.
#[derive(Debug, Clone, Copy)]
pub struct HookStartInput<'a> {
    pub owner: &'a HookOwnerRun,
    pub subject: HookSubject,
    pub list: &'a EndHookList,
    pub targets: &'a HookTargets,
    pub now: DateTime<Utc>,
}

/// Starts each hook of one end. See [`start_hooks_of_ends_in`].
pub async fn start_end_hooks_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    input: HookStartInput<'_>,
    deadline: WorkDeadline,
) -> Result<HookStartReport, BrokerError> {
    let ends = [EndedSubject {
        subject: input.subject,
        list: input.list,
        end: SubjectEnd::InItsRows,
    }];
    let batch = HookStartBatch {
        owner: input.owner,
        ends: &ends,
        targets: input.targets,
        now: input.now,
    };
    let mut reports = Box::pin(start_hooks_of_ends_in(tx, log, batch, deadline)).await?;
    Ok(reports.pop().unwrap_or_default())
}

/// Starts each hook of every end of `batch` and gives one report for each end,
/// in the order of the ends. See the module text for the preconditions and the
/// effects.
///
/// Errors: a statement failed; the transaction is aborted then. A hook run that
/// exists with another owner, or that another transaction wrote after the probe
/// of this one, or an arrival that gives no answer
/// ([`BrokerError::ReadContract`]): the caller rolls back.
#[compiled_once]
pub(crate) async fn start_hooks_of_ends_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    batch: HookStartBatch<'_>,
    deadline: WorkDeadline,
) -> Result<Vec<HookStartReport>, BrokerError> {
    let mut results = HookResults::default();
    let inputs: Vec<Vec<u8>> = batch
        .ends
        .iter()
        .map(|ended| stored_input_of(&batch, ended))
        .collect();
    let hooks = hooks_to_start(&batch, &inputs, &mut results);
    let hooks = Box::pin(hooks_with_no_run_in(
        tx,
        log,
        &batch,
        hooks,
        &mut results,
        deadline,
    ))
    .await?;
    let placed = Box::pin(arrive_at_limits_in(
        tx,
        log,
        &batch,
        hooks,
        &mut results,
        deadline,
    ))
    .await?;
    Box::pin(write_hook_runs_in(tx, log, &batch, &placed, deadline)).await?;
    let not_started = results.not_started(&batch);
    Box::pin(write_hooks_not_started_in(
        tx,
        log,
        (batch.owner.run, batch.now),
        &not_started,
        deadline,
    ))
    .await?;
    Ok(results.reports(batch.ends.len()))
}

/// What each hook of a batch did, by the place of its end and its index.
#[derive(Debug, Default)]
struct HookResults {
    by_hook: BTreeMap<(usize, HookIndex), HookStart>,
}

impl HookResults {
    fn note(&mut self, end: usize, index: HookIndex, start: HookStart) {
        let _none_before = self.by_hook.insert((end, index), start);
    }

    /// The hooks that started no run, in the order of the ends. Pure.
    fn not_started(&self, batch: &HookStartBatch<'_>) -> Vec<HookNotStarted> {
        self.by_hook
            .iter()
            .filter_map(|((end, index), start)| match start {
                HookStart::NotStarted { cause, .. } => {
                    batch.ends.get(*end).map(|ended| HookNotStarted {
                        subject: ended.subject,
                        index: *index,
                        cause: *cause,
                    })
                }
                HookStart::Started { .. } | HookStart::AlreadyStarted { .. } => None,
            })
            .collect()
    }

    /// One report for each of the `ends` ends, its hooks in index order. Pure.
    fn reports(self, ends: usize) -> Vec<HookStartReport> {
        let mut reports = vec![HookStartReport::default(); ends];
        for ((end, _index), start) in self.by_hook {
            if let Some(report) = reports.get_mut(end) {
                report.starts.push(start);
            }
        }
        reports
    }
}

/// The run that one hook starts, with the facts of its target.
#[derive(Debug, Clone, Copy)]
enum RunToStart<'a> {
    Task(&'a TaskHookTarget),
    Workflow(&'a WorkflowHookTarget),
}

/// One hook of a batch whose target can start a run.
#[derive(Debug, Clone, Copy)]
struct HookToStart<'a> {
    /// The end of the hook, by its place in the batch.
    end: usize,
    subject: HookSubject,
    index: HookIndex,
    /// The engine-made id of the hook run.
    id: Uuid,
    run: RunToStart<'a>,
    /// The stored input of the hook run: the end of the subject.
    input: &'a [u8],
}

impl HookToStart<'_> {
    fn hook_run(&self) -> HookRun {
        match self.run {
            RunToStart::Task(_) => HookRun::Task(self.id),
            RunToStart::Workflow(_) => HookRun::Workflow(self.id),
        }
    }

    fn is_task(&self) -> bool {
        matches!(self.run, RunToStart::Task(_))
    }

    /// The stored `origin` of the hook run.
    fn origin(&self) -> i16 {
        match (self.run, self.subject) {
            (RunToStart::Task(_), HookSubject::StepEnd { .. }) => ORIGIN_STEP_END_HOOK,
            (RunToStart::Task(_), HookSubject::RunEnd) => ORIGIN_RUN_END_HOOK,
            (RunToStart::Workflow(_), HookSubject::StepEnd { .. } | HookSubject::RunEnd) => {
                ORIGIN_HOOK_WORKFLOW_RUN
            }
        }
    }

    /// The limit key that the start takes under the owner run `owner_run_id`.
    fn limit_key(&self, owner_run_id: Uuid) -> Option<(i32, Uuid)> {
        match self.run {
            RunToStart::Task(target) => target.limit.key(owner_run_id),
            RunToStart::Workflow(target) => target.limit.key(owner_run_id),
        }
    }

    fn limit_subject(&self) -> i16 {
        match self.run {
            RunToStart::Task(_) => LIMIT_SUBJECT_TASK_RUN,
            RunToStart::Workflow(_) => LIMIT_SUBJECT_WORKFLOW_RUN,
        }
    }

    /// The route and the priority of the entry of the hook run.
    fn route_pair(&self, owner_priority: i16) -> (i32, i16) {
        match self.run {
            RunToStart::Task(target) => (target.attempt_route_id, owner_priority),
            RunToStart::Workflow(target) => (target.wake_up_route_id, target.wake_up_priority),
        }
    }
}

/// The input that each hook run of `ended` stores. Pure.
///
/// Panics (a defect): the end of a run as a refused start.
fn stored_input_of(batch: &HookStartBatch<'_>, ended: &EndedSubject<'_>) -> Vec<u8> {
    let owner = batch.owner;
    match (ended.end, ended.subject) {
        (SubjectEnd::OfRefusedStart(refused), HookSubject::StepEnd { step_seq }) => {
            RefusedStepEnd {
                run: owner.run,
                root_workflow_run_id: owner.root_workflow_run_id,
                step_seq,
                ended_at: batch.now,
                error: refused.error,
                input: refused.input,
            }
            .encode()
        }
        (SubjectEnd::OfRefusedStart(_), HookSubject::RunEnd) => panic!(
            "end hooks of workflow run {}: only the start of a step can be refused",
            owner.run.workflow_run_id
        ),
        (SubjectEnd::InItsRows, subject) => EndHookReference {
            owner: owner.run,
            subject,
        }
        .encode(),
    }
}

/// The hooks of `batch` whose targets can start a run, in the order of the ends
/// and the hook indexes. A target that starts nothing is noted in `results`
/// with its cause. `inputs` holds the stored input of each end, in the order of the
/// ends. Pure but for `results`.
fn hooks_to_start<'a>(
    batch: &HookStartBatch<'a>,
    inputs: &'a [Vec<u8>],
    results: &mut HookResults,
) -> Vec<HookToStart<'a>> {
    let past_depth_bound = usize::try_from(batch.owner.depth.saturating_add(1))
        .map_or(true, |depth| {
            depth > usize::from(WORKFLOW_TREE_DEPTH_MAXIMUM)
        });
    let mut hooks = Vec::new();
    for (end, (ended, input)) in batch.ends.iter().zip(inputs).enumerate() {
        let subject = ended.subject;
        for (index, target_id) in ended.list.indexed() {
            let not_started = |cause| HookStart::NotStarted { index, cause };
            let (id, run) = match batch.targets.get(target_id) {
                HookTarget::Task(target) => (
                    hook_task_run_id(batch.owner, subject, index),
                    RunToStart::Task(target),
                ),
                HookTarget::Workflow(_) if past_depth_bound => {
                    let cause = HookNotStartedCause::DepthLimitReached;
                    results.note(end, index, not_started(cause));
                    continue;
                }
                HookTarget::Workflow(target) => (
                    hook_workflow_run_id(batch.owner, subject, index),
                    RunToStart::Workflow(target),
                ),
                HookTarget::DatabaseStepTask => {
                    let cause = HookNotStartedCause::TargetIsNotAQueuedTask;
                    results.note(end, index, not_started(cause));
                    continue;
                }
            };
            hooks.push(HookToStart {
                end,
                subject,
                index,
                id,
                run,
                input,
            });
        }
    }
    hooks
}

/// The owner facts that a hook run stores.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct HookOwnerFacts {
    owner_run_id: Option<Uuid>,
    origin: i16,
    step_seq: Option<i32>,
    hook_index: Option<i16>,
}

/// The hooks of `hooks` whose run does not exist. A run that exists comes from
/// an earlier end of the same subject: it is noted in `results` and stays as it
/// is.
///
/// Errors: a failed statement; a run that exists with other owner facts than
/// this end's ([`BrokerError::ReadContract`]). An engine-made id names one hook
/// only.
async fn hooks_with_no_run_in<'a>(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    batch: &HookStartBatch<'a>,
    hooks: Vec<HookToStart<'a>>,
    results: &mut HookResults,
    deadline: WorkDeadline,
) -> Result<Vec<HookToStart<'a>>, BrokerError> {
    let owner = batch.owner.run;
    let ids_of = |tasks: bool| -> Vec<Uuid> {
        hooks
            .iter()
            .filter(|hook| hook.is_task() == tasks)
            .map(|hook| hook.id)
            .collect()
    };
    let probes = [
        (&PROBE_HOOK_TASK_RUNS, ids_of(true)),
        (&PROBE_HOOK_WORKFLOW_RUNS, ids_of(false)),
    ];
    let mut existing: HashMap<Uuid, HookOwnerFacts> = HashMap::new();
    for (probe, ids) in &probes {
        let (Some(least), Some(greatest)) = (ids.iter().min(), ids.iter().max()) else {
            continue;
        };
        let bound = probe
            .bind()
            .value(ids)
            .value(&owner.retention_class_id)
            .value(least)
            .value(greatest)
            .finish();
        let rows = query_in(tx, log, &bound, deadline).await?;
        for row in &rows {
            let facts = HookOwnerFacts {
                owner_run_id: column(row, probe, "workflow_run_id")?,
                origin: column(row, probe, "origin")?,
                step_seq: column(row, probe, "step_seq")?,
                hook_index: column(row, probe, "hook_index")?,
            };
            let _other = existing.insert(column(row, probe, "id")?, facts);
        }
    }
    let mut new_hooks = Vec::with_capacity(hooks.len());
    for hook in hooks {
        let Some(found) = existing.get(&hook.id) else {
            new_hooks.push(hook);
            continue;
        };
        let expected = HookOwnerFacts {
            owner_run_id: Some(owner.workflow_run_id),
            origin: hook.origin(),
            step_seq: hook.subject.stored_step_seq(),
            hook_index: Some(hook.index.get()),
        };
        if *found != expected {
            return Err(ContractBreach::impossible(
                format!("end hook run {}", hook.id),
                format!("it exists with {found:?}, and this end starts it with {expected:?}"),
            )
            .into());
        }
        let (index, run) = (hook.index, hook.hook_run());
        results.note(hook.end, index, HookStart::AlreadyStarted { index, run });
    }
    Ok(new_hooks)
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
    Placed(EntryPlace),
    Refused,
}

/// A hook whose run starts, with the place of its entry.
#[derive(Debug, Clone, Copy)]
struct PlacedHook<'a> {
    hook: HookToStart<'a>,
    /// The key of the target's run limit; `None` for a target with no limit.
    limit_key: Option<(i32, Uuid)>,
    place: EntryPlace,
}

impl PlacedHook<'_> {
    /// The due time of the entry of the hook run: the time of its limit place.
    fn due_at(&self, now: DateTime<Utc>) -> DateTime<Utc> {
        match self.place {
            EntryPlace::Waiting { due_at } => due_at,
            EntryPlace::WaitsForLimitPlace { .. } => now,
        }
    }

    /// The columns `parked_at` and `limit_wait_seq` of the entry.
    fn wait_columns(&self, now: DateTime<Utc>) -> (Option<DateTime<Utc>>, Option<i64>) {
        match self.place {
            EntryPlace::Waiting { .. } => (None, None),
            EntryPlace::WaitsForLimitPlace { wait_seq } => (Some(now), Some(wait_seq)),
        }
    }
}

/// Takes the place of each hook of `hooks` under the run limit of its target. A
/// target with no limit is placed at once. A hook that a full `REFUSE` limit
/// refuses is noted in `results` and is not in the answer.
async fn arrive_at_limits_in<'a>(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    batch: &HookStartBatch<'a>,
    hooks: Vec<HookToStart<'a>>,
    results: &mut HookResults,
    deadline: WorkDeadline,
) -> Result<Vec<PlacedHook<'a>>, BrokerError> {
    let owner_run_id = batch.owner.run.workflow_run_id;
    let arrivals = read_arrivals_in(tx, log, batch, &hooks, deadline).await?;
    let mut placed = Vec::with_capacity(hooks.len());
    for hook in hooks {
        let limit_key = hook.limit_key(owner_run_id);
        let arrival = match limit_key {
            None => LimitArrival::Placed(EntryPlace::Waiting { due_at: batch.now }),
            Some(_) => arrivals.get(&hook.id).copied().ok_or_else(|| {
                let arrival = format!("the arrival of end hook run {} at its run limit", hook.id);
                ContractBreach::fact_missing(arrival, "answer")
            })?,
        };
        let index = hook.index;
        match arrival {
            LimitArrival::Refused => {
                let cause = HookNotStartedCause::RunLimitFull;
                results.note(hook.end, index, HookStart::NotStarted { index, cause });
            }
            LimitArrival::Placed(place) => {
                let run = hook.hook_run();
                results.note(hook.end, index, HookStart::Started { index, run });
                placed.push(PlacedHook {
                    hook,
                    limit_key,
                    place,
                });
            }
        }
    }
    Ok(placed)
}

/// The answer of the limit arrival of each limited hook of `hooks`, by the id
/// of its run. Runs no statement when no hook is limited.
async fn read_arrivals_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    batch: &HookStartBatch<'_>,
    hooks: &[HookToStart<'_>],
    deadline: WorkDeadline,
) -> Result<HashMap<Uuid, LimitArrival>, BrokerError> {
    let owner = batch.owner.run;
    let mut limit_ids: Vec<i32> = Vec::new();
    let mut digests: Vec<Uuid> = Vec::new();
    let mut subjects: Vec<Uuid> = Vec::new();
    let mut kinds: Vec<i16> = Vec::new();
    for hook in hooks {
        if let Some((run_limit_id, key_digest)) = hook.limit_key(owner.workflow_run_id) {
            limit_ids.push(run_limit_id);
            digests.push(key_digest);
            subjects.push(hook.id);
            kinds.push(hook.limit_subject());
        }
    }
    let mut arrivals = HashMap::with_capacity(subjects.len());
    if subjects.is_empty() {
        return Ok(arrivals);
    }
    let bound = ARRIVE_AT_LIMITS
        .bind()
        .value(&limit_ids)
        .value(&digests)
        .value(&subjects)
        .value(&kinds)
        .value(&owner.retention_class_id)
        .finish();
    let rows = query_in(tx, log, &bound, deadline).await?;
    for row in &rows {
        let subject: Uuid = column(row, &ARRIVE_AT_LIMITS, "subject_id")?;
        let status: String = column(row, &ARRIVE_AT_LIMITS, "status")?;
        let due_at: Option<DateTime<Utc>> = column(row, &ARRIVE_AT_LIMITS, "due_at")?;
        let wait_seq: Option<i64> = column(row, &ARRIVE_AT_LIMITS, "wait_seq")?;
        let arrival = match (status.as_str(), wait_seq) {
            ("REFUSED", _) => LimitArrival::Refused,
            ("WAITING", Some(wait_seq)) => {
                LimitArrival::Placed(EntryPlace::WaitsForLimitPlace { wait_seq })
            }
            ("HELD", _) => LimitArrival::Placed(EntryPlace::Waiting {
                due_at: due_at.map_or(batch.now, |due| due.max(batch.now)),
            }),
            (other, found_seq) => {
                return Err(ContractBreach::impossible(
                    format!("the arrival of end hook run {subject} at its run limit"),
                    format!("it answered {other:?} with the wait number {found_seq:?}"),
                )
                .into())
            }
        };
        let _none_before = arrivals.insert(subject, arrival);
    }
    Ok(arrivals)
}

/// The `origin` of a task run that the end of a workflow step starts (a step
/// end hook).
pub const ORIGIN_STEP_END_HOOK: i16 = 5;

/// The `origin` of a task run that the end of a workflow run starts (a run
/// end hook).
pub const ORIGIN_RUN_END_HOOK: i16 = 6;

/// The `origin` of a workflow run that an end hook starts.
const ORIGIN_HOOK_WORKFLOW_RUN: i16 = 6;

/// Writes the runs of `placed`, in this order: the route pairs, the task runs
/// with their entries, the workflow runs with their entries, one owed notice for
/// each distinct route of an entry that is ready, and the move of the entries
/// that got a limit place since their arrival.
#[compiled_once]
async fn write_hook_runs_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    batch: &HookStartBatch<'_>,
    placed: &[PlacedHook<'_>],
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    if placed.is_empty() {
        return Ok(());
    }
    let owner_priority = batch.owner.wake_up_priority;
    let pairs: Vec<(i32, i16)> = placed
        .iter()
        .map(|placed| placed.hook.route_pair(owner_priority))
        .collect();
    insert_route_pairs_in(tx, log, &pairs, deadline).await?;
    let mut tasks: Vec<(PlacedHook<'_>, &TaskHookTarget)> = Vec::new();
    let mut workflows: Vec<(PlacedHook<'_>, &WorkflowHookTarget)> = Vec::new();
    for hook in placed {
        match hook.hook.run {
            RunToStart::Task(target) => tasks.push((*hook, target)),
            RunToStart::Workflow(target) => workflows.push((*hook, target)),
        }
    }
    for chunk in tasks.chunks(FEED_GROUP_EVENTS_MAXIMUM) {
        Box::pin(insert_task_runs_in(tx, log, batch, chunk, deadline)).await?;
        Box::pin(insert_attempt_entries_in(tx, log, batch, chunk, deadline)).await?;
    }
    for chunk in workflows.chunks(FEED_GROUP_EVENTS_MAXIMUM) {
        Box::pin(insert_workflow_runs_in(tx, log, batch, chunk, deadline)).await?;
        Box::pin(insert_wake_up_entries_in(tx, log, batch, chunk, deadline)).await?;
    }
    let ready_routes: Vec<i32> = placed
        .iter()
        .filter(|placed| matches!(placed.place, EntryPlace::Waiting { .. }))
        .map(|placed| placed.hook.route_pair(owner_priority).0)
        .collect();
    owe_start_notices_on_routes_in(tx, log, &ready_routes, deadline).await?;
    for arrived in hooks_that_wait(placed) {
        let _promoted = move_promoted_entries_in(tx, log, &arrived, deadline).await?;
    }
    Ok(())
}

/// The hook runs of `placed` whose arrival answered that they wait for a place.
/// Pure.
fn hooks_that_wait(placed: &[PlacedHook<'_>]) -> [ArrivedWaiting; 2] {
    let waiting = |tasks: bool| -> Vec<Uuid> {
        placed
            .iter()
            .filter(|placed| {
                matches!(placed.place, EntryPlace::WaitsForLimitPlace { .. })
                    && placed.hook.is_task() == tasks
            })
            .map(|placed| placed.hook.id)
            .collect()
    };
    [
        ArrivedWaiting::TaskRuns(waiting(true)),
        ArrivedWaiting::WorkflowRuns(waiting(false)),
    ]
}

/// Inserts the distinct route pairs of `pairs` (route, priority) in ascending
/// order. A pair that exists stays as it is.
pub(crate) async fn insert_route_pairs_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    pairs: &[(i32, i16)],
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    if pairs.is_empty() {
        return Ok(());
    }
    let distinct: BTreeSet<(i32, i16)> = pairs.iter().copied().collect();
    let (routes, priorities): (Vec<i32>, Vec<i16>) = distinct.into_iter().unzip();
    let bound = INSERT_ROUTE_PAIRS
        .bind()
        .value(&routes)
        .value(&priorities)
        .finish();
    let _inserted: u64 = execute_in(tx, log, &bound, deadline).await?;
    Ok(())
}

/// Checks that the insert `statement` wrote every one of the `expected` runs of
/// `owner`.
///
/// Errors: fewer runs ([`BrokerError::ReadContract`]). The probe found none of
/// them, and the locks of the ends let one transaction write them.
fn expect_every_run_inserted(
    rows: Vec<perennial_core_db::db::Row>,
    statement: &TypedStatement,
    owner: &HookOwnerRun,
    expected: usize,
) -> Result<(), BrokerError> {
    let row = one_row(rows, statement)?;
    let inserted: i64 = column(&row, statement, "inserted")?;
    match usize::try_from(inserted).is_ok_and(|inserted| inserted == expected) {
        true => Ok(()),
        false => Err(ContractBreach::impossible(
            format!(
                "the insert of the end hook runs of workflow run {}",
                owner.run.workflow_run_id
            ),
            format!("{inserted} of {expected} are new, and the probe before it found none"),
        )
        .into()),
    }
}

/// Inserts the task runs of `hooks` with one feed group.
async fn insert_task_runs_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    batch: &HookStartBatch<'_>,
    hooks: &[(PlacedHook<'_>, &TaskHookTarget)],
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let (owner, now) = (batch.owner, batch.now);
    let ids: Vec<Uuid> = hooks.iter().map(|(h, _)| h.hook.id).collect();
    let digests: Vec<Option<Uuid>> = hooks
        .iter()
        .map(|(h, _)| h.limit_key.map(|k| k.1))
        .collect();
    let limits: Vec<Option<i32>> = hooks
        .iter()
        .map(|(h, _)| h.limit_key.map(|k| k.0))
        .collect();
    // The run is due at its end, as a send is due at its asked time. The time of its limit
    // place stands on its entry only: the deadline of the hook can come before that time.
    let due_ats: Vec<DateTime<Utc>> = vec![now; hooks.len()];
    let deadlines = task_deadlines(hooks, now);
    let scopes: Vec<Option<i16>> = deadlines
        .iter()
        .map(|deadline| deadline.map(|_| DEADLINE_BEFORE_EVERY_ATTEMPT))
        .collect();
    let task_names: Vec<i32> = hooks.iter().map(|(_, t)| t.task_name_id).collect();
    let routes: Vec<i32> = hooks.iter().map(|(_, t)| t.attempt_route_id).collect();
    let options: Vec<i32> = hooks.iter().map(|(_, t)| t.options_id).collect();
    let attempts: Vec<i16> = hooks.iter().map(|(_, t)| t.max_attempts).collect();
    let steps: Vec<Option<i32>> = hooks
        .iter()
        .map(|(h, _)| h.hook.subject.stored_step_seq())
        .collect();
    let origins: Vec<i16> = hooks.iter().map(|(h, _)| h.hook.origin()).collect();
    let indexes: Vec<i16> = hooks.iter().map(|(h, _)| h.hook.index.get()).collect();
    let inputs: Vec<Vec<u8>> = hooks.iter().map(|(h, _)| h.hook.input.to_vec()).collect();
    let bound = INSERT_HOOK_TASK_RUNS
        .bind()
        .value(&owner.run.workflow_run_id)
        .value(&now)
        .value(&owner.wake_up_priority)
        .value(&owner.run.retention_class_id)
        .value(&ids)
        .value(&digests)
        .value(&due_ats)
        .value(&deadlines)
        .value(&task_names)
        .value(&routes)
        .value(&options)
        .value(&steps)
        .value(&limits)
        .value(&attempts)
        .value(&origins)
        .value(&indexes)
        .value(&scopes)
        .value(&inputs)
        .value(&owner.run_trace_id)
        .value(&owner.run_span_id)
        .finish();
    let rows = query_in(tx, log, &bound, deadline).await?;
    expect_every_run_inserted(rows, &INSERT_HOOK_TASK_RUNS, owner, hooks.len())
}

/// The written deadline of each hook task run, from the time of the end. Pure.
fn task_deadlines(
    hooks: &[(PlacedHook<'_>, &TaskHookTarget)],
    now: DateTime<Utc>,
) -> Vec<Option<DateTime<Utc>>> {
    hooks
        .iter()
        .map(|(_, target)| target.deadline.instant_after(now))
        .collect()
}

/// Inserts the first attempt entries of the task runs of `hooks`.
async fn insert_attempt_entries_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    batch: &HookStartBatch<'_>,
    hooks: &[(PlacedHook<'_>, &TaskHookTarget)],
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let (owner, now) = (batch.owner, batch.now);
    let ids: Vec<Uuid> = hooks.iter().map(|(h, _)| h.hook.id).collect();
    let digests: Vec<Option<Uuid>> = hooks
        .iter()
        .map(|(h, _)| h.limit_key.map(|k| k.1))
        .collect();
    let limits: Vec<Option<i32>> = hooks
        .iter()
        .map(|(h, _)| h.limit_key.map(|k| k.0))
        .collect();
    let due_ats: Vec<DateTime<Utc>> = hooks.iter().map(|(h, _)| h.due_at(now)).collect();
    let (parked_ats, wait_seqs): (Vec<Option<DateTime<Utc>>>, Vec<Option<i64>>) =
        hooks.iter().map(|(h, _)| h.wait_columns(now)).unzip();
    let deadlines = task_deadlines(hooks, now);
    let routes: Vec<i32> = hooks.iter().map(|(_, t)| t.attempt_route_id).collect();
    let task_names: Vec<i32> = hooks.iter().map(|(_, t)| t.task_name_id).collect();
    let states: Vec<i16> = hooks.iter().map(|(h, _)| h.place.state()).collect();
    let origins: Vec<i16> = hooks.iter().map(|(h, _)| h.hook.origin()).collect();
    let bound = INSERT_HOOK_ATTEMPT_ENTRIES
        .bind()
        .value(&owner.run.workflow_run_id)
        .value(&owner.wake_up_priority)
        .value(&owner.run.retention_class_id)
        .value(&ids)
        .value(&digests)
        .value(&due_ats)
        .value(&parked_ats)
        .value(&wait_seqs)
        .value(&deadlines)
        .value(&routes)
        .value(&task_names)
        .value(&limits)
        .value(&states)
        .value(&origins)
        .finish();
    let _inserted: u64 = execute_in(tx, log, &bound, deadline).await?;
    Ok(())
}

/// `(build_stage, segment, segment_first_seq)` of a new run of `form`. Pure.
const fn first_stage_of(form: WorkflowForm) -> (Option<i16>, Option<i32>, Option<i32>) {
    match form {
        WorkflowForm::Graph => (Some(2), None, None),
        WorkflowForm::DurableFunction => (None, Some(1), Some(0)),
    }
}

/// Inserts the workflow runs of `hooks` with one feed group.
async fn insert_workflow_runs_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    batch: &HookStartBatch<'_>,
    hooks: &[(PlacedHook<'_>, &WorkflowHookTarget)],
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let (owner, now) = (batch.owner, batch.now);
    let depth = owner.depth.saturating_add(1);
    let ids: Vec<Uuid> = hooks.iter().map(|(h, _)| h.hook.id).collect();
    let inputs: Vec<Vec<u8>> = hooks.iter().map(|(h, _)| h.hook.input.to_vec()).collect();
    let requests: Vec<Uuid> = hooks
        .iter()
        .zip(&inputs)
        .map(|((_, t), input)| workflow_request_digest(&t.workflow_name, input, &[]))
        .collect();
    let digests: Vec<Option<Uuid>> = hooks
        .iter()
        .map(|(h, _)| h.limit_key.map(|k| k.1))
        .collect();
    let limits: Vec<Option<i32>> = hooks
        .iter()
        .map(|(h, _)| h.limit_key.map(|k| k.0))
        .collect();
    let due_ats: Vec<DateTime<Utc>> = hooks.iter().map(|(h, _)| h.due_at(now)).collect();
    let versions: Vec<i32> = hooks.iter().map(|(_, t)| t.workflow_version_id).collect();
    let forms: Vec<i16> = hooks.iter().map(|(_, t)| t.form.as_i16()).collect();
    let stages: Vec<Option<i16>> = hooks
        .iter()
        .map(|(_, t)| first_stage_of(t.form).0)
        .collect();
    let segments: Vec<Option<i32>> = hooks
        .iter()
        .map(|(_, t)| first_stage_of(t.form).1)
        .collect();
    let first_seqs: Vec<Option<i32>> = hooks
        .iter()
        .map(|(_, t)| first_stage_of(t.form).2)
        .collect();
    let steps: Vec<Option<i32>> = hooks
        .iter()
        .map(|(h, _)| h.hook.subject.stored_step_seq())
        .collect();
    let indexes: Vec<i16> = hooks.iter().map(|(h, _)| h.hook.index.get()).collect();
    let run_deadlines = run_deadlines(hooks, now);
    let bound = INSERT_HOOK_WORKFLOW_RUNS
        .bind()
        .value(&owner.root_workflow_run_id)
        .value(&owner.run.workflow_run_id)
        .value(&now)
        .value(&depth)
        .value(&owner.run.retention_class_id)
        .value(&ids)
        .value(&requests)
        .value(&digests)
        .value(&due_ats)
        .value(&versions)
        .value(&segments)
        .value(&first_seqs)
        .value(&limits)
        .value(&steps)
        .value(&forms)
        .value(&stages)
        .value(&indexes)
        .value(&inputs)
        .value(&run_deadlines)
        .value(&owner.run_trace_id)
        .value(&owner.run_span_id)
        .finish();
    let rows = query_in(tx, log, &bound, deadline).await?;
    expect_every_run_inserted(rows, &INSERT_HOOK_WORKFLOW_RUNS, owner, hooks.len())
}

/// The run deadline of each hook workflow run: the version's run deadline after
/// the due time of the run. Pure.
fn run_deadlines(
    hooks: &[(PlacedHook<'_>, &WorkflowHookTarget)],
    now: DateTime<Utc>,
) -> Vec<Option<DateTime<Utc>>> {
    hooks
        .iter()
        .map(|(hook, target)| target.run_deadline.instant_after(hook.due_at(now)))
        .collect()
}

/// Inserts the first wake-up entries of the workflow runs of `hooks`. An entry
/// that waits for a limit place holds the deadline of its run.
async fn insert_wake_up_entries_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    batch: &HookStartBatch<'_>,
    hooks: &[(PlacedHook<'_>, &WorkflowHookTarget)],
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    let (owner, now) = (batch.owner, batch.now);
    let ids: Vec<Uuid> = hooks.iter().map(|(h, _)| h.hook.id).collect();
    let digests: Vec<Option<Uuid>> = hooks
        .iter()
        .map(|(h, _)| h.limit_key.map(|k| k.1))
        .collect();
    let limits: Vec<Option<i32>> = hooks
        .iter()
        .map(|(h, _)| h.limit_key.map(|k| k.0))
        .collect();
    let due_ats: Vec<DateTime<Utc>> = hooks.iter().map(|(h, _)| h.due_at(now)).collect();
    let (parked_ats, wait_seqs): (Vec<Option<DateTime<Utc>>>, Vec<Option<i64>>) =
        hooks.iter().map(|(h, _)| h.wait_columns(now)).unzip();
    let routes: Vec<i32> = hooks.iter().map(|(_, t)| t.wake_up_route_id).collect();
    let priorities: Vec<i16> = hooks.iter().map(|(_, t)| t.wake_up_priority).collect();
    let states: Vec<i16> = hooks.iter().map(|(h, _)| h.place.state()).collect();
    let entry_deadlines: Vec<Option<DateTime<Utc>>> = hooks
        .iter()
        .zip(run_deadlines(hooks, now))
        .map(|((h, _), run_deadline)| match h.place {
            EntryPlace::Waiting { .. } => None,
            EntryPlace::WaitsForLimitPlace { .. } => run_deadline,
        })
        .collect();
    let bound = INSERT_HOOK_WAKE_UP_ENTRIES
        .bind()
        .value(&owner.run.retention_class_id)
        .value(&ids)
        .value(&digests)
        .value(&due_ats)
        .value(&parked_ats)
        .value(&wait_seqs)
        .value(&routes)
        .value(&limits)
        .value(&priorities)
        .value(&states)
        .value(&entry_deadlines)
        .finish();
    let _inserted: u64 = execute_in(tx, log, &bound, deadline).await?;
    Ok(())
}

#[cfg(test)]
mod statement_tests {
    use super::{INSERT_HOOK_TASK_RUNS, INSERT_HOOK_WORKFLOW_RUNS};

    /// The parent table of the runs. The name of each leaf begins with it.
    const RUNS: &str = "perennial_workflow_runs";

    /// The inserts of the hook runs read no row of a run: the trace and the
    /// span of the owner run are parameters. The insert of the task runs names
    /// no table of the runs, and the insert of the workflow runs names the runs
    /// once, as the table that it writes.
    #[test]
    fn the_inserts_of_hook_runs_read_no_row_of_a_run() {
        assert_eq!(INSERT_HOOK_TASK_RUNS.sql().matches(RUNS).count(), 0);
        assert_eq!(INSERT_HOOK_WORKFLOW_RUNS.sql().matches(RUNS).count(), 1);
    }
}
