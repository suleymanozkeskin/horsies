//! The start of the root steps of one graph slice: a task step becomes a task
//! run with its attempt queue entry, and a child workflow step becomes a child
//! run with its first wake-up entry.
//!
//! The start has two parts:
//! - the preparation of a root, one at a time, reads the upstream values,
//!   takes a place under its run limit when it has one, and records the root
//!   in [`PendingRootStarts`], with the started step in memory. It writes no
//!   row of a started root.
//! - the write of the pending roots ([`write_root_starts_in`]) runs a fixed
//!   number of statements for all of them: the route priority pairs (once per
//!   distinct pair), the task runs with one feed group, their attempt queue
//!   entries, the child runs with one feed group, their wake-up entries, and
//!   one owed notice per distinct route. The statements do not grow with the
//!   roots; a feed group holds at most [`FEED_GROUP_EVENTS_MAXIMUM`] events,
//!   so more roots in one write run the group statements once per that many.
//!
//! A run limit place is taken by `perennial_run_limit_arrive_locked`, which
//! reads no task run or workflow run row, so the rows of a root can follow the
//! arrival of the roots after it.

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

use super::limit_keys::{step_limit_key, StepLimitKey};
use super::step_outcomes::StepOutcomes;
use super::{
    build_upstream_outcome_map, child_entry_deadline, load_signal_payload_in,
    load_signal_payloads_in, record_immediate_step_failure_in, ChildVersionDispatchMeta,
    DispatchStepResult, InboxRow, RegistryLookup, StepRow, TaskDispatchMeta, WorkflowRunLeafRow,
    CALL_RUN_LIMIT_ARRIVE_LOCKED,
};
use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{column, execute_in, one_row, query_in, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::run_limits::{move_promoted_entries_in, ArrivedWaiting};
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::catalog::{BuiltInCode, CancelCause, DeployCode, InvalidCallCode};
use crate::core::codec::{check_json_text, object_members};
use crate::core::defaults::{FEED_GROUP_EVENTS_MAXIMUM, WORKFLOW_TREE_DEPTH_MAXIMUM};
use crate::core::history::identity::fingerprint::workflow_request_digest;
use crate::core::history::identity::key_text::{canonical_key_text, CanonicalKeyText};
use crate::core::history::identity::keys::input_field_limit_key_digest;
use crate::core::value_codec::{
    decode_stored_bytes, encode_stored_bytes, CodecContext, CodecRole, CodecRoot, ValueCodec,
    ValueCodecError,
};
use crate::db::{ParameterType, Transaction, TypedStatement, WorkDeadline};
use crate::workflow_engine::args_merge::{
    assemble_step_input_with_plain, whole_value_source, ArgsMergeError, NodeInputBinding,
    StepInputEncoding,
};
use crate::workflow_engine::durable::frontier::{cancel_causes_of_steps_in, CancelledStep};
use crate::workflow_engine::durable::step_deadline::{
    child_timing, first_wake_up_due, resolve_child_deadline, resolve_step_deadline, step_timing,
    NoTimeToBegin,
};
use crate::workflow_engine::durable::{DurableStepKind, InvalidDurableCall};
use crate::workflow_engine::graph_runtime::{
    mint_child_workflow_run_id, mint_step_task_run_id, DecodedGraphShape, GraphChildNodeSpec,
    GraphNodeKind, GraphTaskNodeSpec, ShapeNodeMeta,
};
use crate::workflow_engine::hooks::refused_step::RefusedStepInput;
use crate::workflow_engine::leaf_answer::LeafAnswer;
use crate::workflow_engine::limit_keying::{LimitKeying, TargetRunLimit};
use crate::workflow_engine::quarantine::{
    DetailProblem, QuarantineDetail, StepCallKind, UnreadableRecord,
};
use crate::workflow_engine::value_refusal::ValueRefusal;
use crate::workflow_engine::wake_up::BegunWakeUp;

/// The payload of the notice that a start owes on a route. No reader uses
/// it: a worker's doorbell takes any payload.
const START_NOTICE_PAYLOAD: &str = "start";

/// The statement names of the writes of started roots.
pub(super) const ROOT_ROUTE_PRIORITIES_UPSERT: &str = "graph_steps_upsert_route_priorities";
pub(super) const ROOT_TASK_RUNS_INSERT: &str = "graph_steps_insert_step_task_runs_with_feed";
pub(super) const ROOT_ATTEMPT_QUEUE_INSERT: &str = "graph_steps_insert_step_attempt_queue_rows";
pub(super) const ROOT_CHILD_RUNS_INSERT: &str = "graph_steps_insert_child_workflow_runs_with_feed";
pub(super) const ROOT_WAKE_UP_QUEUE_INSERT: &str = "graph_steps_insert_child_wake_up_queue_rows";
pub(crate) const ROOT_ROUTE_NOTICES_OWE: &str = "graph_steps_owe_start_route_notices";

static UPSERT_ROUTE_PRIORITIES: TypedStatement = TypedStatement::new(
    ROOT_ROUTE_PRIORITIES_UPSERT,
    "INSERT INTO perennial.perennial_route_priorities (route_id, priority) \
     SELECT DISTINCT r, p \
     FROM unnest($1::int4[], $2::int2[]) AS u(r, p) \
     ORDER BY 1, 2 \
     ON CONFLICT (route_id, priority) DO NOTHING",
    &[ParameterType::Int4Array, ParameterType::Int2Array],
);

// No task run of the ids can exist: each id is minted from the run and the
// step, and a step starts once, from ready, under the run row lock and the
// workflow run lock. The rows are written in the order of the arrays, and the
// feed group holds the events in the order of the steps.
static INSERT_STEP_TASK_RUNS_WITH_FEED: TypedStatement = TypedStatement::new(
    ROOT_TASK_RUNS_INSERT,
    "WITH ins AS ( \
         INSERT INTO perennial.perennial_task_runs ( \
             id, workflow_run_id, sent_by_workflow_run_id, limit_key_digest, request_digest, \
             key_digest, rerun_of_task_run_id, rerun_root_task_run_id, fire_command_id, trace_id, \
             sent_at, due_at, deadline, task_name_id, route_id, \
             options_id, step_seq, sent_by_step_seq, run_limit_id, schedule_name_id, \
             skipped_before, priority, max_attempts, retention_class_id, origin, \
             hook_index, fired_by, deadline_scope, invocation, input, \
             trace_carrier, key_text \
         ) \
         SELECT \
             u.id, $1, NULL, u.limit_key_digest, NULL, \
             NULL, NULL, NULL, NULL, $17, \
             $2, u.due_at, u.deadline, u.task_name_id, u.route_id, \
             u.options_id, u.step_seq, NULL, u.run_limit_id, NULL, \
             NULL, u.priority, u.max_attempts, $3, 4::smallint, \
             NULL, NULL, u.deadline_scope, 1::smallint, u.input, \
             perennial.perennial_span_carrier($17, perennial.perennial_step_span_id($1, u.step_seq)), \
             NULL \
         FROM unnest( \
             $4::uuid[], $5::uuid[], $6::timestamptz[], $7::int4[], $8::int4[], \
             $9::int4[], $10::int4[], $11::int4[], $12::int2[], $13::int2[], $14::bytea[], \
             $15::timestamptz[], $16::int2[] \
         ) WITH ORDINALITY AS u( \
             id, limit_key_digest, due_at, task_name_id, route_id, \
             options_id, step_seq, run_limit_id, priority, max_attempts, input, \
             deadline, deadline_scope, ord \
         ) \
         ORDER BY u.ord \
         RETURNING id, workflow_run_id, origin, invocation, task_name_id, sent_at, step_seq \
     ) \
     INSERT INTO perennial.perennial_feed_pending (xact_id, seq, event_count, events) \
     SELECT \
         pg_current_xact_id()::text::bigint, \
         nextval('perennial.perennial_feed_pending_seq'), \
         count(*)::smallint, \
         string_agg( \
             perennial.perennial_feed_event( \
                 1::smallint, \
                 i.id, \
                 i.workflow_run_id, \
                 i.origin, \
                 i.invocation, \
                 i.task_name_id::bigint, \
                 i.sent_at, \
                 int4send(i.step_seq), \
                 NULL::text \
             ), \
             ''::bytea ORDER BY i.step_seq \
         ) \
     FROM ins i \
     HAVING count(*) > 0",
    &[
        ParameterType::Uuid,             // $1 workflow_run_id
        ParameterType::Timestamptz,      // $2 sent_at
        ParameterType::Int2,             // $3 retention_class_id
        ParameterType::UuidArray,        // $4 ids
        ParameterType::UuidArray,        // $5 limit_key_digests
        ParameterType::TimestamptzArray, // $6 due_ats
        ParameterType::Int4Array,        // $7 task_name_ids
        ParameterType::Int4Array,        // $8 route_ids
        ParameterType::Int4Array,        // $9 options_ids
        ParameterType::Int4Array,        // $10 step_seqs
        ParameterType::Int4Array,        // $11 run_limit_ids
        ParameterType::Int2Array,        // $12 priorities
        ParameterType::Int2Array,        // $13 max_attempts
        ParameterType::ByteaArray,       // $14 inputs
        ParameterType::TimestamptzArray, // $15 deadlines
        ParameterType::Int2Array,        // $16 deadline_scopes
        ParameterType::Uuid,             // $17 the trace of the run
    ],
);

// No entry of a key can exist: its task run is one that the statement before
// inserted in this transaction, and only that start writes its entry.
static INSERT_STEP_ATTEMPT_QUEUE_ROWS: TypedStatement = TypedStatement::new(
    ROOT_ATTEMPT_QUEUE_INSERT,
    "INSERT INTO perennial.perennial_attempt_queue ( \
         task_run_id, workflow_run_id, limit_key_digest, due_at, arrives_at, \
         lease_until, claimed_at, parked_at, claim_generation, limit_wait_seq, \
         begun_at, stop_requested_at, deadline, route_id, worker_id, \
         task_name_id, run_limit_id, step_seq, priority, state, attempt, claims, \
         origin, suspect_count, stop_cause, retention_class_id, \
         queue_stripe, cluster_stripe \
     ) \
     SELECT \
         u.task_run_id, $1, u.limit_key_digest, u.due_at, NULL, \
         NULL, NULL, u.parked_at, NULL, u.limit_wait_seq, \
         NULL, NULL, u.deadline, u.route_id, NULL, \
         u.task_name_id, u.run_limit_id, u.step_seq, u.priority, u.state, 1::smallint, 0::smallint, \
         4::smallint, 0::smallint, NULL, $2, \
         NULL, NULL \
     FROM unnest( \
         $3::uuid[], $4::uuid[], $5::timestamptz[], $6::timestamptz[], $7::int8[], \
         $8::int4[], $9::int4[], $10::int4[], $11::int2[], $12::int2[], $13::timestamptz[], \
         $14::int4[] \
     ) WITH ORDINALITY AS u( \
         task_run_id, limit_key_digest, due_at, parked_at, limit_wait_seq, \
         route_id, task_name_id, run_limit_id, priority, state, deadline, step_seq, ord \
     ) \
     ORDER BY u.ord",
    &[
        ParameterType::Uuid,             // $1 workflow_run_id
        ParameterType::Int2,             // $2 retention_class_id
        ParameterType::UuidArray,        // $3 task_run_ids
        ParameterType::UuidArray,        // $4 limit_key_digests
        ParameterType::TimestamptzArray, // $5 due_ats
        ParameterType::TimestamptzArray, // $6 parked_ats
        ParameterType::Int8Array,        // $7 limit_wait_seqs
        ParameterType::Int4Array,        // $8 route_ids
        ParameterType::Int4Array,        // $9 task_name_ids
        ParameterType::Int4Array,        // $10 run_limit_ids
        ParameterType::Int2Array,        // $11 priorities
        ParameterType::Int2Array,        // $12 states (1 or 6)
        ParameterType::TimestamptzArray, // $13 deadlines
        ParameterType::Int4Array,        // $14 step_seqs
    ],
);

// No run of the ids can exist: each id is minted from the parent run and the
// step, and a step starts once, from ready, under the run row lock and the
// workflow run lock.
static INSERT_CHILD_WORKFLOW_RUNS_WITH_FEED: TypedStatement = TypedStatement::new(
    ROOT_CHILD_RUNS_INSERT,
    "WITH ins AS ( \
         INSERT INTO perennial.perennial_workflow_runs ( \
             id, root_workflow_run_id, parent_workflow_run_id, request_digest, key_digest, \
             limit_key_digest, rerun_of_workflow_run_id, rerun_root_workflow_run_id, \
             started_by_workflow_run_id, fire_command_id, hook_of_workflow_run_id, trace_id, \
             run_trace_id, run_span_id, \
             started_at, due_at, ended_at, ending_started_at, deadline, end_window_ends_at, \
             pause_event_seq, quarantine_event_seq, quarantined_at, ended_xact_id, \
             wake_up_generation, wake_up_began_at, workflow_version_id, shape_id, \
             parent_step_seq, open_steps, failed_steps, next_ended_rank, segment, \
             segment_first_seq, wake_up_worker_id, pending_version_id, run_limit_id, \
             started_by_step_seq, hook_of_step_seq, schedule_name_id, skipped_before, \
             state, pause_reason, quarantine_reason, intended_end, form, depth, \
             wake_up_state, wake_up_crash_count, wake_up_suspect_count, wake_up_placement, \
             build_stage, origin, hook_index, fired_by, ending_task_policy, ending_cause, \
             retention_class_id, input, result_or_error, key_text, quarantine_detail, trace_carrier, \
             state_change_seq, start_priority \
         ) \
         SELECT \
             u.id, $1, $2, u.request_digest, NULL, \
             u.limit_key_digest, NULL, NULL, \
             NULL, NULL, NULL, $20, \
             $20, perennial.perennial_mint_span_id(), \
             $3, u.due_at, NULL, NULL, u.deadline, NULL, \
             NULL, NULL, NULL, NULL, \
             NULL, NULL, u.workflow_version_id, NULL, \
             u.parent_step_seq, 0, 0, 1, u.segment, \
             u.segment_first_seq, NULL, NULL, u.run_limit_id, \
             NULL, NULL, NULL, NULL, \
             1::smallint, NULL, NULL, NULL, u.form, $4, \
             1::smallint, 0::smallint, 0::smallint, 1::smallint, \
             u.build_stage, 3::smallint, NULL, NULL, NULL, NULL, \
             $5, u.input, NULL, NULL, NULL, perennial.perennial_span_carrier($20, perennial.perennial_step_span_id($2, u.parent_step_seq)), 1, u.start_priority \
         FROM unnest( \
             $6::uuid[], $7::uuid[], $8::uuid[], $9::timestamptz[], $10::int4[], \
             $11::int4[], $12::int4[], $13::int4[], $14::int4[], $15::int2[], \
             $16::int2[], $17::bytea[], $18::timestamptz[], $19::int2[] \
         ) WITH ORDINALITY AS u( \
             id, request_digest, limit_key_digest, due_at, workflow_version_id, \
             parent_step_seq, segment, segment_first_seq, run_limit_id, form, \
             build_stage, input, deadline, start_priority, ord \
         ) \
         ORDER BY u.ord \
         RETURNING id, parent_workflow_run_id, origin, form, workflow_version_id, started_at, \
                   parent_step_seq \
     ) \
     INSERT INTO perennial.perennial_feed_pending (xact_id, seq, event_count, events) \
     SELECT \
         pg_current_xact_id()::text::bigint, \
         nextval('perennial.perennial_feed_pending_seq'), \
         count(*)::smallint, \
         string_agg( \
             perennial.perennial_feed_event( \
                 4::smallint, \
                 i.id, \
                 i.parent_workflow_run_id, \
                 i.origin, \
                 i.form, \
                 i.workflow_version_id::bigint, \
                 i.started_at, \
                 int4send(i.parent_step_seq), \
                 NULL::text \
             ), \
             ''::bytea ORDER BY i.parent_step_seq \
         ) \
     FROM ins i \
     HAVING count(*) > 0",
    &[
        ParameterType::Uuid,             // $1 root_workflow_run_id
        ParameterType::Uuid,             // $2 parent_workflow_run_id
        ParameterType::Timestamptz,      // $3 started_at
        ParameterType::Int2,             // $4 depth
        ParameterType::Int2,             // $5 retention_class_id
        ParameterType::UuidArray,        // $6 ids
        ParameterType::UuidArray,        // $7 request_digests
        ParameterType::UuidArray,        // $8 limit_key_digests
        ParameterType::TimestamptzArray, // $9 due_ats
        ParameterType::Int4Array,        // $10 workflow_version_ids
        ParameterType::Int4Array,        // $11 parent_step_seqs
        ParameterType::Int4Array,        // $12 segments (NULL for graph, 1 for durable)
        ParameterType::Int4Array,        // $13 segment_first_seqs (NULL for graph, 0 for durable)
        ParameterType::Int4Array,        // $14 run_limit_ids
        ParameterType::Int2Array,        // $15 forms (1 graph, 2 durable)
        ParameterType::Int2Array,        // $16 build_stages (2 for graph, NULL for durable)
        ParameterType::ByteaArray,       // $17 inputs
        ParameterType::TimestamptzArray, // $18 deadlines (the version's run deadline)
        ParameterType::Int2Array,        // $19 start_priorities (NULL: the version's)
        ParameterType::Uuid,             // $20 the trace of the parent run
    ],
);

// No entry of a key can exist: its run is a child run that the statement
// before inserted in this transaction, and only that start writes its entry.
static INSERT_CHILD_WAKE_UP_QUEUE_ROWS: TypedStatement = TypedStatement::new(
    ROOT_WAKE_UP_QUEUE_INSERT,
    "INSERT INTO perennial.perennial_wake_up_queue ( \
         workflow_run_id, limit_key_digest, due_at, arrives_at, claimed_at, \
         parked_at, claim_generation, limit_wait_seq, deadline, route_id, \
         worker_id, run_limit_id, priority, state, retention_class_id, \
         queue_stripe, cluster_stripe \
     ) \
     SELECT \
         u.workflow_run_id, u.limit_key_digest, u.due_at, NULL, NULL, \
         u.parked_at, NULL, u.limit_wait_seq, u.deadline, u.route_id, \
         NULL, u.run_limit_id, u.priority, u.state, $1, \
         NULL, NULL \
     FROM unnest( \
         $2::uuid[], $3::uuid[], $4::timestamptz[], $5::timestamptz[], $6::int8[], \
         $7::timestamptz[], $8::int4[], $9::int4[], $10::int2[], $11::int2[] \
     ) WITH ORDINALITY AS u( \
         workflow_run_id, limit_key_digest, due_at, parked_at, limit_wait_seq, \
         deadline, route_id, run_limit_id, priority, state, ord \
     ) \
     ORDER BY u.ord",
    &[
        ParameterType::Int2,             // $1 retention_class_id
        ParameterType::UuidArray,        // $2 workflow_run_ids
        ParameterType::UuidArray,        // $3 limit_key_digests
        ParameterType::TimestamptzArray, // $4 due_ats
        ParameterType::TimestamptzArray, // $5 parked_ats
        ParameterType::Int8Array,        // $6 limit_wait_seqs
        ParameterType::TimestamptzArray, // $7 deadlines (state 6: the run deadline)
        ParameterType::Int4Array,        // $8 route_ids
        ParameterType::Int4Array,        // $9 run_limit_ids
        ParameterType::Int2Array,        // $10 priorities
        ParameterType::Int2Array,        // $11 states (1 or 6)
    ],
);

static OWE_START_ROUTE_NOTICES: TypedStatement = TypedStatement::new(
    ROOT_ROUTE_NOTICES_OWE,
    "SELECT perennial.perennial_owe_notice('perennial_route_' || r.route_id::text, $2) \
     FROM ( \
         SELECT DISTINCT route_id \
         FROM unnest($1::int4[]) AS u(route_id) \
         ORDER BY route_id \
     ) r",
    &[ParameterType::Int4Array, ParameterType::Text],
);

/// What a started root's entry waits for. The codes are those of the entry's
/// `state` column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EntryState {
    /// The entry is ready for a worker (code 1).
    Ready,
    /// The entry waits in line for a place under its run limit (code 6).
    WaitingForPlace,
}

impl EntryState {
    const fn code(self) -> i16 {
        match self {
            Self::Ready => 1,
            Self::WaitingForPlace => 6,
        }
    }
}

/// The kind of subject that arrives at a run limit, as the arrival function
/// takes it.
#[derive(Debug, Clone, Copy)]
enum LimitSubject {
    TaskRun,
    WorkflowRun,
}

impl LimitSubject {
    const fn code(self) -> i16 {
        match self {
            Self::TaskRun => 1,
            Self::WorkflowRun => 2,
        }
    }
}

/// The run limit of a root, with the key that the build stored on its step
/// row (a limit keyed by an input field).
struct LimitedRoot<'a> {
    limit: TargetRunLimit<'a>,
    stored_key: Option<Uuid>,
    subject_id: Uuid,
    subject: LimitSubject,
}

/// Where the entry of a root stands after its arrival at its run limit.
#[derive(Debug, Clone, Copy)]
struct Placement {
    limit_key_digest: Option<Uuid>,
    state: EntryState,
    parked_at: Option<DateTime<Utc>>,
    limit_wait_seq: Option<i64>,
    due_at: DateTime<Utc>,
}

/// The answer of a root's arrival at its run limit.
enum Arrival {
    Placed(Placement),
    /// A limit that refuses when full has no place left.
    Refused,
    /// The limit is keyed by an input field and the step row holds no key
    /// for the root: it does not arrive, and the run quarantines.
    KeyNotStored(QuarantineDetail),
}

/// A task root that starts: the row values of its task run and its entry.
#[derive(Debug)]
struct StartedTaskRoot {
    task_run_id: Uuid,
    step_seq: i32,
    placement: Placement,
    run_due_at: DateTime<Utc>,
    task_name_id: i32,
    route_id: i32,
    options_id: i32,
    run_limit_id: Option<i32>,
    priority: i16,
    max_attempts: i16,
    input: Vec<u8>,
    deadline: Option<DateTime<Utc>>,
    deadline_scope: Option<i16>,
}

/// A child workflow root that starts: the row values of its run and its first
/// wake-up entry.
#[derive(Debug)]
struct StartedChildRoot {
    child_run_id: Uuid,
    step_seq: i32,
    placement: Placement,
    run_due_at: DateTime<Utc>,
    request_digest: Uuid,
    workflow_version_id: i32,
    form: i16,
    build_stage: Option<i16>,
    segment: Option<i32>,
    segment_first_seq: Option<i32>,
    run_limit_id: Option<i32>,
    route_id: i32,
    /// The priority that the node gives its child run.
    start_priority: Option<i16>,
    /// The priority of the first wake-up entry.
    priority: i16,
    input: Vec<u8>,
    run_deadline: Option<DateTime<Utc>>,
    entry_deadline: Option<DateTime<Utc>>,
}

/// The roots that a slice started and has not written yet, in the order of
/// their start.
#[derive(Debug, Default)]
pub(super) struct PendingRootStarts {
    tasks: Vec<StartedTaskRoot>,
    children: Vec<StartedChildRoot>,
}

impl PendingRootStarts {
    /// Whether no root waits for its write.
    pub(super) fn is_empty(&self) -> bool {
        self.tasks.is_empty() && self.children.is_empty()
    }

    /// The route and priority of every root, as two parallel arrays of the
    /// distinct pairs in order. Pure.
    fn route_priority_pairs(&self) -> (Vec<i32>, Vec<i16>) {
        let pairs: BTreeSet<(i32, i16)> = self
            .tasks
            .iter()
            .map(|root| (root.route_id, root.priority))
            .chain(
                self.children
                    .iter()
                    .map(|root| (root.route_id, root.priority)),
            )
            .collect();
        pairs.into_iter().unzip()
    }

    /// The route of every root whose entry is ready, in order, with repeats.
    /// A root that waits for a place owes no notice. Pure.
    fn ready_routes(&self) -> Vec<i32> {
        let tasks = self
            .tasks
            .iter()
            .filter(|root| root.placement.state == EntryState::Ready)
            .map(|root| root.route_id);
        let children = self
            .children
            .iter()
            .filter(|root| root.placement.state == EntryState::Ready)
            .map(|root| root.route_id);
        tasks.chain(children).collect()
    }

    /// The roots whose arrival answered that they wait for a place. Pure.
    fn arrived_waiting(&self) -> [ArrivedWaiting; 2] {
        let tasks = self
            .tasks
            .iter()
            .filter(|root| root.placement.state == EntryState::WaitingForPlace)
            .map(|root| root.task_run_id);
        let children = self
            .children
            .iter()
            .filter(|root| root.placement.state == EntryState::WaitingForPlace)
            .map(|root| root.child_run_id);
        [
            ArrivedWaiting::TaskRuns(tasks.collect()),
            ArrivedWaiting::WorkflowRuns(children.collect()),
        ]
    }
}

/// What the preparation of every root of a slice reads and writes in common:
/// the slice's run, its time and its limits. Not mutated by a root.
pub(super) struct RootStartContext<'a> {
    pub(super) log: StatementLog,
    pub(super) outcomes_leaf: &'a str,
    pub(super) signals_leaf: &'a str,
    pub(super) begun: &'a BegunWakeUp,
    pub(super) shape: &'a DecodedGraphShape,
    pub(super) reg: &'a RegistryLookup,
    pub(super) db_now: DateTime<Utc>,
    pub(super) stored_value_limit: usize,
    pub(super) deadline: WorkDeadline,
    /// The app codec that decodes an upstream result and encodes a node input.
    pub(super) codec: Option<&'a dyn ValueCodec>,
    /// The root workflow run of the tree of these steps.
    pub(super) root_workflow_run_id: Uuid,
    /// The trace of the run that starts these roots.
    pub(super) trace_id: Option<Uuid>,
    pub(super) trace_carrier: Option<String>,
}

impl RootStartContext<'_> {
    /// The run of the slice.
    const fn begun_run(&self) -> WorkflowRunLocation {
        WorkflowRunLocation {
            workflow_run_id: self.begun.workflow_run_id,
            retention_class_id: self.begun.retention_class_id,
        }
    }
}

/// Identifies a root step whose input is being assembled from static input and
/// upstream bindings.
#[derive(Clone, Copy)]
struct RootInputSpec<'a> {
    step_seq: i32,
    bindings: &'a [NodeInputBinding],
    what: &'a str,
}

impl<'a> RootInputSpec<'a> {
    fn new(step_seq: i32, bindings: &'a [NodeInputBinding], what: &'a str) -> Self {
        Self {
            step_seq,
            bindings,
            what,
        }
    }
}

/// Loads raw stored payloads for succeeded upstream signal-wait steps that
/// `bindings` references and that ended before `rank_bound`.
/// [`LeafAnswer::LeafGone`]: the leaf of the signals is gone.
async fn load_bound_signal_payloads_in(
    tx: &mut Transaction<'_>,
    ctx: &RootStartContext<'_>,
    steps: &BTreeMap<i32, StepRow>,
    outcomes: &StepOutcomes,
    rank_bound: i32,
    bindings: &[NodeInputBinding],
) -> Result<LeafAnswer<HashMap<i32, Vec<u8>>>, BrokerError> {
    // A signal ends one wait, so its seq names one step.
    let mut step_of_signal: BTreeMap<i64, i32> = BTreeMap::new();
    let mut seen: BTreeSet<i32> = BTreeSet::new();
    for binding in bindings {
        for step_seq in binding.source_step_seqs() {
            if !seen.insert(step_seq) {
                continue;
            }
            let Some(step) = steps.get(&step_seq) else {
                continue;
            };
            if step.state != 4 || step.ended_rank.is_none_or(|r| r >= rank_bound) {
                continue;
            }
            if let Some(signal_seq) = outcomes.of_step(step_seq).and_then(|o| o.signal_seq) {
                let _one_step_each = step_of_signal.insert(signal_seq, step_seq);
            }
        }
    }
    let signal_seqs: Vec<i64> = step_of_signal.keys().copied().collect();
    let run = ctx.begun_run();
    let load = load_signal_payloads_in(
        tx,
        ctx.log,
        ctx.signals_leaf,
        run,
        &signal_seqs,
        ctx.deadline,
    );
    let LeafAnswer::Answered(payloads) = load.await? else {
        return Ok(LeafAnswer::LeafGone);
    };
    let of_their_steps = payloads
        .into_iter()
        .filter_map(|(signal_seq, payload)| {
            step_of_signal
                .get(&signal_seq)
                .map(|step_seq| (*step_seq, payload))
        })
        .collect();
    Ok(LeafAnswer::Answered(of_their_steps))
}

/// The [`CancelCause`] of each cancelled upstream step that `bindings` references
/// and that ended before `rank_bound`, read as a set. No statement runs when no
/// bound upstream step is cancelled. [`LeafAnswer::LeafGone`]: as
/// [`cancel_causes_of_steps_in`].
async fn load_bound_cancelled_causes_in(
    tx: &mut Transaction<'_>,
    ctx: &RootStartContext<'_>,
    steps: &BTreeMap<i32, StepRow>,
    rank_bound: i32,
    bindings: &[NodeInputBinding],
) -> Result<LeafAnswer<HashMap<i32, CancelCause>>, BrokerError> {
    let mut cancelled: Vec<CancelledStep> = Vec::new();
    let mut seen: BTreeSet<i32> = BTreeSet::new();
    for binding in bindings {
        for step_seq in binding.source_step_seqs() {
            if !seen.insert(step_seq) {
                continue;
            }
            let Some(step) = steps.get(&step_seq) else {
                let source = format!(
                    "step {step_seq} of graph run {}, which the binding {:?} names,",
                    ctx.begun.workflow_run_id,
                    binding.field()
                );
                return Err(ContractBreach::row_missing(source, "the steps of the run").into());
            };
            if step.state != 7 || step.ended_rank.is_none_or(|r| r >= rank_bound) {
                continue;
            }
            let Some(kind) = DurableStepKind::from_db_code(step.kind) else {
                let source = format!("step {step_seq} of graph run {}", ctx.begun.workflow_run_id);
                return Err(ContractBreach::outside_its_set(source, "kind", step.kind).into());
            };
            cancelled.push(CancelledStep {
                step_seq,
                kind,
                task_run_id: step.task_run_id,
                child_workflow_run_id: step.child_workflow_run_id,
            });
        }
    }
    let run = ctx.begun_run();
    let read = cancel_causes_of_steps_in(tx, ctx.log, run, &cancelled, ctx.deadline);
    let LeafAnswer::Answered(causes) = read.await? else {
        return Ok(LeafAnswer::LeafGone);
    };
    Ok(LeafAnswer::Answered(causes.into_iter().collect()))
}

/// Why a root has no input to start with.
#[derive(Debug)]
enum RootInputRefusal {
    /// The input is above the stored value limit: the step fails.
    TooLarge { actual: usize, limit: usize },
    /// A stored part of the input, or the input itself, cannot be used.
    Refused(ValueRefusal),
}

impl RootInputRefusal {
    /// The refusal that `cause` makes of the input of the step `step_seq`,
    /// which `what` names. Pure.
    fn of(cause: &ArgsMergeError, what: &str, step_seq: i32) -> Self {
        let input = format!("input for {what} {step_seq}");
        let unreadable = |cause: &dyn std::fmt::Display| {
            QuarantineDetail::record_unreadable(
                UnreadableRecord::StepInput,
                &format!("failed to assemble {input}: {cause}"),
            )
        };
        match cause {
            ArgsMergeError::InputTooLarge { actual, limit } => Self::TooLarge {
                actual: *actual,
                limit: *limit,
            },
            ArgsMergeError::Codec(codec) => {
                let what = format!("the {input}");
                Self::Refused(ValueRefusal::of_codec(codec.clone(), what, |_| {
                    unreadable(cause)
                }))
            }
            ArgsMergeError::InvalidCodecHeader { .. }
            | ArgsMergeError::InvalidPlainJson { .. }
            | ArgsMergeError::DuplicateField { .. }
            | ArgsMergeError::ValueBindingNotSucceeded { .. }
            | ArgsMergeError::MissingOutcome { .. }
            | ArgsMergeError::MalformedEnvelope { .. } => {
                Self::Refused(ValueRefusal::Quarantine(unreadable(cause)))
            }
        }
    }
}

/// The input of a root: its static input and its bindings to upstream values
/// that ended before `rank_bound`, loading signal payloads for bound signal
/// waits and cancel causes for bound cancelled steps. [`LeafAnswer::LeafGone`]:
/// the leaf of such a payload or of such a cause is gone.
///
/// Errors: a statement failure returns `Err(BrokerError)`; an input that the
/// root cannot start with answers `Err(RootInputRefusal)`.
async fn assemble_root_input_in(
    tx: &mut Transaction<'_>,
    ctx: &RootStartContext<'_>,
    steps: &BTreeMap<i32, StepRow>,
    outcomes: &StepOutcomes,
    rank_bound: i32,
    spec: RootInputSpec<'_>,
) -> Result<LeafAnswer<Result<(Vec<u8>, Option<Vec<u8>>), RootInputRefusal>>, BrokerError> {
    let load = load_bound_signal_payloads_in(tx, ctx, steps, outcomes, rank_bound, spec.bindings);
    let LeafAnswer::Answered(signal_payloads) = load.await? else {
        return Ok(LeafAnswer::LeafGone);
    };
    let load = load_bound_cancelled_causes_in(tx, ctx, steps, rank_bound, spec.bindings);
    let LeafAnswer::Answered(cancelled_causes) = load.await? else {
        return Ok(LeafAnswer::LeafGone);
    };
    let upstream = build_upstream_outcome_map(
        ctx.shape,
        steps,
        outcomes,
        &signal_payloads,
        &cancelled_causes,
        rank_bound,
        spec.bindings,
    );
    let upstream = match upstream {
        Ok(upstream) => upstream,
        Err(detail) => {
            let refusal = RootInputRefusal::Refused(ValueRefusal::Quarantine(detail));
            return Ok(LeafAnswer::Answered(Err(refusal)));
        }
    };
    let static_input = steps
        .get(&spec.step_seq)
        .and_then(|s| s.static_input.held(spec.step_seq));
    let encoding = StepInputEncoding {
        codec: ctx.codec,
        tree_root: CodecRoot::workflow_run(ctx.root_workflow_run_id),
    };
    let assembled = assemble_step_input_with_plain(
        static_input,
        spec.bindings,
        &upstream,
        ctx.stored_value_limit,
        encoding,
    )
    .map_err(|cause| RootInputRefusal::of(&cause, spec.what, spec.step_seq));
    Ok(LeafAnswer::Answered(assembled))
}

/// Holds `input` for the end hooks of the step `step_seq`, whose start the caller
/// refuses. A step with no end hook needs no input after its refusal.
fn hold_for_its_hooks(
    ctx: &RootStartContext<'_>,
    outcomes: &mut StepOutcomes,
    step_seq: i32,
    input: RefusedStepInput,
) {
    if has_end_hooks(ctx, step_seq) {
        outcomes.hold_refused_input(step_seq, input);
    }
}

fn has_end_hooks(ctx: &RootStartContext<'_>, step_seq: i32) -> bool {
    let node = ctx.shape.node(step_seq);
    node.is_some_and(|node| !node.hook_target_ids.is_empty())
}

/// The input of a root, or the answer of its start when it cannot start with
/// it: the step failed with `STEP_INPUT_REFUSED` for an input above the stored
/// value limit, a quarantine for an input that does not read, or
/// [`DispatchStepResult::LeafGone`] when a leaf that the input needs is gone.
///
/// Writes: the failed outcome of the step.
///
/// Errors: a statement failed.
async fn root_input_in(
    tx: &mut Transaction<'_>,
    ctx: &RootStartContext<'_>,
    run: &mut WorkflowRunLeafRow,
    steps: &mut BTreeMap<i32, StepRow>,
    outcomes: &mut StepOutcomes,
    spec: RootInputSpec<'_>,
) -> Result<Result<(Vec<u8>, Option<Vec<u8>>), DispatchStepResult>, BrokerError> {
    let step_seq = spec.step_seq;
    let rank_bound = run.next_ended_rank;
    let assemble = assemble_root_input_in(tx, ctx, steps, outcomes, rank_bound, spec);
    let LeafAnswer::Answered(assembled) = assemble.await? else {
        return Ok(Err(DispatchStepResult::LeafGone));
    };
    match assembled {
        Ok(assembled) => Ok(Ok(assembled)),
        Err(RootInputRefusal::Refused(refusal)) => Ok(Err(DispatchStepResult::Refused(refusal))),
        Err(RootInputRefusal::TooLarge { actual, limit }) => {
            hold_for_its_hooks(ctx, outcomes, step_seq, RefusedStepInput::NotStored);
            let code = BuiltInCode::StepInputRefused;
            let message =
                format!("the step input of {actual} bytes is above the limit of {limit} bytes");
            refuse_root_in(tx, ctx, run, steps, outcomes, step_seq, code, &message)
                .await
                .map(Err)
        }
    }
}

/// The output of a run whose output node, the step `output_step_seq`, waited
/// for the signal `signal_seq`:
/// the payload of the signal, encoded for the `Output` role, under which every
/// reader of a result decodes it. `None` when the leaf has no row of the signal.
/// [`LeafAnswer::LeafGone`]: the leaf of the signals is gone.
///
/// Errors: a statement failure returns `Err(BrokerError)`; a payload that does
/// not decode, or that does not encode as an output, answers its refusal
/// `Err(ValueRefusal)`.
pub(super) async fn signal_output_in(
    tx: &mut Transaction<'_>,
    ctx: &RootStartContext<'_>,
    output_step_seq: i32,
    signal_seq: i64,
) -> Result<LeafAnswer<Result<Option<Vec<u8>>, ValueRefusal>>, BrokerError> {
    let load = load_signal_payload_in(
        tx,
        ctx.log,
        ctx.signals_leaf,
        ctx.begun.workflow_run_id,
        ctx.begun.retention_class_id,
        signal_seq,
        ctx.deadline,
    );
    let payload = match load.await? {
        LeafAnswer::Answered(Some(payload)) => payload,
        LeafAnswer::Answered(None) => return Ok(LeafAnswer::Answered(Ok(None))),
        LeafAnswer::LeafGone => return Ok(LeafAnswer::LeafGone),
    };
    let tree_root = CodecRoot::workflow_run(ctx.root_workflow_run_id);
    let output = output_of_payload(ctx.codec, output_step_seq, &payload, tree_root).map(Some);
    Ok(LeafAnswer::Answered(output))
}

/// The stored signal payload `payload` of the tree `tree_root` as a stored
/// output of that tree. An erased payload keeps its bytes: its key is the key
/// of the tree, so they read as erased under every role.
///
/// The output has no other bound than its column: the payload was inside the
/// stored value limit when its signal was accepted.
///
/// Errors: the refusal of a payload that does not decode, or of a value that the
/// codec does not encode for storage. Pure but for the codec.
fn output_of_payload(
    codec: Option<&dyn ValueCodec>,
    output_step_seq: i32,
    payload: &[u8],
    tree_root: CodecRoot,
) -> Result<Vec<u8>, ValueRefusal> {
    let as_payload = CodecContext::new(CodecRole::SignalPayload, tree_root);
    let what = || format!("the output of step {output_step_seq}, a signal payload,");
    let plain = match decode_stored_bytes(codec, payload, &as_payload) {
        Ok(plain) => plain,
        Err(ValueCodecError::Erased(_)) => return Ok(payload.to_vec()),
        Err(
            cause @ (ValueCodecError::StoredSizeExceeded { .. }
            | ValueCodecError::KeyTextTooLong { .. }
            | ValueCodecError::RecordedValueTooLarge { .. }
            | ValueCodecError::CodecPanicked { .. }
            | ValueCodecError::CodecReturnedFailure { .. }
            | ValueCodecError::CodecMissingForEncodedValue { .. }
            | ValueCodecError::MalformedHeader { .. }),
        ) => {
            return Err(ValueRefusal::of_codec(cause, what(), |cause| {
                QuarantineDetail::record_unreadable(
                    UnreadableRecord::StepOutcome,
                    &format!("the signal payload that is the output of the run: {cause}"),
                )
            }))
        }
    };
    let as_output = CodecContext::new(CodecRole::Output, tree_root);
    encode_stored_bytes(codec, &plain, &as_output, None).map_err(|cause| {
        ValueRefusal::of_codec(cause, what(), |cause| {
            QuarantineDetail::record_unreadable(
                UnreadableRecord::ValueToStore,
                &format!("the signal payload as the output of the run: {cause}"),
            )
        })
    })
}

/// The codec role of a succeeded value of the step `step_seq`: a signal wait
/// stores its payload under `SignalPayload`; every other produced value is an
/// output under `Output`.
pub(super) fn upstream_value_role(shape: &DecodedGraphShape, step_seq: i32) -> CodecRole {
    match shape.node(step_seq).map(|node| &node.kind) {
        Some(GraphNodeKind::SignalWait(_)) => CodecRole::SignalPayload,
        Some(
            GraphNodeKind::Task(_)
            | GraphNodeKind::ChildWorkflow(_)
            | GraphNodeKind::Sleep(_)
            | GraphNodeKind::Join,
        )
        | None => CodecRole::Output,
    }
}

/// The key text of the top-level field `key_field` of the plain JSON text
/// `plain`, or the quarantine detail that the node `step_seq` answers for a
/// value that is not a JSON object (`INPUT_REFUSED`), an object without that
/// field (`RUN_LIMIT_KEY_MISSING`), or a field value that is not a canonical
/// key text (`INPUT_REFUSED`). The strict reader of stored values reads the
/// text: a value at the bounds of a stored value gives its key. Pure.
fn whole_value_key_text(
    step_seq: i32,
    plain: &[u8],
    key_field: &str,
) -> Result<CanonicalKeyText, QuarantineDetail> {
    let strict_text = std::str::from_utf8(plain)
        .ok()
        .filter(|text| check_json_text(text).is_ok());
    let Some(text) = strict_text else {
        return Err(QuarantineDetail::graph_build_refused(std::iter::once(
            DetailProblem::new(
                InvalidCallCode::InputRefused.as_str(),
                &format!("step {step_seq} whole input is not JSON"),
            ),
        )));
    };
    let Ok(members) = object_members(text) else {
        return Err(QuarantineDetail::graph_build_refused(std::iter::once(
            DetailProblem::new(
                InvalidCallCode::InputRefused.as_str(),
                &format!(
                    "step {step_seq} whole-value input is not a JSON object (cannot read run limit \
                     key field {key_field:?})"
                ),
            ),
        )));
    };
    let Some((_, key_value)) = members.iter().find(|(name, _)| name == key_field) else {
        return Err(QuarantineDetail::graph_build_refused(std::iter::once(
            DetailProblem::new(
                InvalidCallCode::RunLimitKeyMissing.as_str(),
                &format!(
                    "step {step_seq} has a whole-value input without the run limit key field \
                     {key_field:?}"
                ),
            ),
        )));
    };
    canonical_key_text(key_value.as_bytes()).map_err(|refused| {
        QuarantineDetail::graph_build_refused(std::iter::once(DetailProblem::new(
            InvalidCallCode::InputRefused.as_str(),
            &format!(
                "step {step_seq} whole-value input field {key_field:?}: the run limit key value: \
                 {refused}"
            ),
        )))
    })
}

/// The whole-value source step, the limit name and the key field of `node`
/// when it is a whole-value node of a target keyed by an input field that
/// still has no stored key and gives no key value at the build. `None` for
/// every other node.
///
/// Errors: the registry contract errors of the run limit of the target.
fn whole_value_keyed_node(
    node: &ShapeNodeMeta,
    reg: &RegistryLookup,
    steps: &BTreeMap<i32, StepRow>,
) -> Result<Option<(i32, String, String)>, BrokerError> {
    let (bindings, static_input, node_field, node_key_json) = match &node.kind {
        GraphNodeKind::Task(spec) => (
            spec.input_bindings.as_slice(),
            spec.static_input.as_deref(),
            spec.run_limit_key_field.as_deref(),
            spec.limit_key_json.as_deref(),
        ),
        GraphNodeKind::ChildWorkflow(spec) => (
            spec.input_bindings.as_slice(),
            spec.static_input.as_deref(),
            spec.run_limit_key_field.as_deref(),
            spec.limit_key_json.as_deref(),
        ),
        GraphNodeKind::Sleep(_) | GraphNodeKind::SignalWait(_) | GraphNodeKind::Join => {
            return Ok(None)
        }
    };
    let Some(source_seq) = whole_value_source(static_input, bindings) else {
        return Ok(None);
    };
    if node_key_json.is_some()
        || steps
            .get(&node.step_seq)
            .is_none_or(|step| step.limit_key_digest.is_some())
    {
        return Ok(None);
    }
    let limit = match &node.kind {
        GraphNodeKind::Task(spec) => match reg.tasks.get(&spec.task_name) {
            Some(meta) => meta.run_limit(&spec.task_name)?,
            None => None,
        },
        GraphNodeKind::ChildWorkflow(spec) => {
            match reg.resolve_child_version(&spec.workflow_name, spec.version) {
                Some(meta) => meta.run_limit(&spec.workflow_name)?,
                None => None,
            }
        }
        GraphNodeKind::Sleep(_) | GraphNodeKind::SignalWait(_) | GraphNodeKind::Join => None,
    };
    Ok(match limit.map(|limit| (limit.limit_name, limit.keying)) {
        Some((limit_name, LimitKeying::InputField { key_field }))
            if node_field == Some(key_field) =>
        {
            Some((source_seq, limit_name.to_owned(), key_field.to_owned()))
        }
        Some(_) | None => None,
    })
}

/// Whether the step `source_seq` succeeded before this slice or succeeds in it
/// from `inbox`. Pure.
fn succeeds_in_this_slice(
    steps: &BTreeMap<i32, StepRow>,
    inbox: &[InboxRow],
    source_seq: i32,
) -> bool {
    steps.get(&source_seq).is_some_and(|source| {
        source.state == 4
            || inbox.iter().any(|item| {
                item.kind == 1 && item.step_seq == Some(source_seq) && item.outcome_kind == Some(1)
            })
    })
}

/// The plain value of the succeeded step `source_seq`, decoded for its role.
/// `None` for a value that does not decode (the node start answers then).
/// [`LeafAnswer::LeafGone`]: the step waited for a signal, and the leaf of the
/// signals is gone.
///
/// Errors: the broker errors of the read of a signal payload.
async fn upstream_plain_value_in(
    tx: &mut Transaction<'_>,
    ctx: &RootStartContext<'_>,
    outcomes: &StepOutcomes,
    source_seq: i32,
) -> Result<LeafAnswer<Option<Vec<u8>>>, BrokerError> {
    let Some(outcome) = outcomes.of_step(source_seq) else {
        return Ok(LeafAnswer::Answered(None));
    };
    let read = match outcome.signal_seq {
        Some(signal_seq) => {
            load_signal_payload_in(
                tx,
                ctx.log,
                ctx.signals_leaf,
                ctx.begun.workflow_run_id,
                ctx.begun.retention_class_id,
                signal_seq,
                ctx.deadline,
            )
            .await?
        }
        None => LeafAnswer::Answered(outcome.envelope.clone()),
    };
    let stored = match read {
        LeafAnswer::Answered(Some(stored)) => stored,
        LeafAnswer::Answered(None) => return Ok(LeafAnswer::Answered(None)),
        LeafAnswer::LeafGone => return Ok(LeafAnswer::LeafGone),
    };
    let context = CodecContext::new(
        upstream_value_role(ctx.shape, source_seq),
        CodecRoot::workflow_run(ctx.root_workflow_run_id),
    );
    let plain = decode_stored_bytes(ctx.codec, &stored, &context).ok();
    Ok(LeafAnswer::Answered(plain))
}

/// Fills the stored limit key of every whole-value node of `nodes` whose
/// upstream step already succeeded or succeeds in this slice from `inbox`, so
/// the prelock takes its real key lock in ascending order and the node start
/// uses the key of the real upstream value. A node whose key cannot be derived
/// yet stays without a key: its start answers the quarantine of its input, or
/// leaves the step ready for the next slice. [`LeafAnswer::LeafGone`]: an upstream
/// value is in the leaf of the outcomes or of the signals, which is gone.
pub(super) async fn derive_whole_value_limit_keys_in(
    tx: &mut Transaction<'_>,
    ctx: &RootStartContext<'_>,
    nodes: &[&ShapeNodeMeta],
    steps: &mut BTreeMap<i32, StepRow>,
    outcomes: &mut StepOutcomes,
    inbox: &[InboxRow],
) -> Result<LeafAnswer<()>, BrokerError> {
    let mut keyed: Vec<(i32, (i32, String, String))> = Vec::new();
    for node in nodes {
        if let Some(source) = whole_value_keyed_node(node, ctx.reg, steps)? {
            if succeeds_in_this_slice(steps, inbox, source.0) {
                keyed.push((node.step_seq, source));
            }
        }
    }
    let sources: BTreeSet<i32> = keyed.iter().map(|(_, source)| source.0).collect();
    let LeafAnswer::Answered(()) = outcomes.read_in(tx, ctx, &sources).await? else {
        return Ok(LeafAnswer::LeafGone);
    };
    for (step_seq, (source_seq, limit_name, key_field)) in keyed {
        let plain = match upstream_plain_value_in(tx, ctx, outcomes, source_seq).await? {
            LeafAnswer::Answered(Some(plain)) => plain,
            LeafAnswer::Answered(None) => continue,
            LeafAnswer::LeafGone => return Ok(LeafAnswer::LeafGone),
        };
        let Ok(key_text) = whole_value_key_text(step_seq, &plain, &key_field) else {
            continue;
        };
        let digest = input_field_limit_key_digest(&limit_name, &key_field, key_text.as_bytes());
        if let Some(step) = steps.get_mut(&step_seq) {
            step.limit_key_digest = Some(digest);
        }
    }
    Ok(LeafAnswer::Answered(()))
}

/// What the start of a root knows of the run limit key that its whole-value
/// input gives.
enum WholeValueKey {
    /// The start needs no key from the input: the node binds no whole value, its
    /// limit is not keyed by an input field, or the step holds its key, whose
    /// lock the slice took.
    Settled,
    /// The input gives a key, and the slice took its limit key locks without
    /// it: its source ended in this slice.
    NotLocked,
    /// The input gives no key: the quarantine of the start.
    Refused(QuarantineDetail),
}

/// The run limit key of the task node `step_seq` at its start, from the
/// already-decoded plain input `plain_input`. Pure.
///
/// Errors: the registry contract errors of the task's limit.
fn whole_value_task_key(
    step: Option<&StepRow>,
    step_seq: i32,
    spec: &GraphTaskNodeSpec,
    meta: &TaskDispatchMeta,
    plain_input: Option<&[u8]>,
) -> Result<WholeValueKey, BrokerError> {
    if whole_value_source(spec.static_input.as_deref(), &spec.input_bindings).is_none() {
        return Ok(WholeValueKey::Settled);
    }
    let node_field = spec.run_limit_key_field.as_deref();
    Ok(match meta.run_limit(&spec.task_name)? {
        Some(limit) => whole_value_limit_key(step, step_seq, limit, node_field, plain_input),
        None => WholeValueKey::Settled,
    })
}

/// The run limit key of the child node `step_seq` at its start, from the
/// already-decoded plain input `plain_input`. Pure.
///
/// Errors: the registry contract errors of the version's limit.
fn whole_value_child_key(
    step: Option<&StepRow>,
    step_seq: i32,
    spec: &GraphChildNodeSpec,
    meta: &ChildVersionDispatchMeta,
    plain_input: Option<&[u8]>,
) -> Result<WholeValueKey, BrokerError> {
    if whole_value_source(spec.static_input.as_deref(), &spec.input_bindings).is_none() {
        return Ok(WholeValueKey::Settled);
    }
    let node_field = spec.run_limit_key_field.as_deref();
    Ok(match meta.run_limit(&spec.workflow_name)? {
        Some(limit) => whole_value_limit_key(step, step_seq, limit, node_field, plain_input),
        None => WholeValueKey::Settled,
    })
}

/// The run limit key of the whole-value node `step_seq` under `limit`. A key
/// that the step row `step` does not hold was not known when the slice locked
/// its limit keys: the next slice finds it before its locks
/// ([`derive_whole_value_limit_keys_in`]), from the same stored value. Pure.
fn whole_value_limit_key(
    step: Option<&StepRow>,
    step_seq: i32,
    limit: TargetRunLimit<'_>,
    node_field: Option<&str>,
    plain_input: Option<&[u8]>,
) -> WholeValueKey {
    let LimitKeying::InputField { key_field } = limit.keying else {
        return WholeValueKey::Settled;
    };
    if node_field != Some(key_field) || step.is_none_or(|step| step.limit_key_digest.is_some()) {
        return WholeValueKey::Settled;
    }
    let Some(plain) = plain_input else {
        return WholeValueKey::Refused(QuarantineDetail::record_unreadable(
            UnreadableRecord::StepInput,
            &format!("step {step_seq} whole-value input missing decoded plain bytes"),
        ));
    };
    match whole_value_key_text(step_seq, plain, key_field) {
        Ok(_key_text) => WholeValueKey::NotLocked,
        Err(detail) => WholeValueKey::Refused(detail),
    }
}

/// The arrival of a root at its run limit, or its free placement without one.
///
/// Writes: the run limit rows of `perennial_run_limit_arrive_locked` when the
/// root has a limit.
///
/// Errors: the arrival statement failed, or answered a status that the
/// function does not define.
async fn arrive_in(
    tx: &mut Transaction<'_>,
    ctx: &RootStartContext<'_>,
    run: &WorkflowRunLeafRow,
    step_seq: i32,
    limited: Option<LimitedRoot<'_>>,
) -> Result<Arrival, BrokerError> {
    let Some(limited) = limited else {
        return Ok(Arrival::Placed(Placement {
            limit_key_digest: None,
            state: EntryState::Ready,
            parked_at: None,
            limit_wait_seq: None,
            due_at: ctx.db_now,
        }));
    };
    let key_digest = match step_limit_key(limited.limit, limited.stored_key, run.id) {
        StepLimitKey::Known(digest) => digest,
        StepLimitKey::InputFieldKeyNotStored {
            limit_name,
            key_field,
        } => {
            return Ok(Arrival::KeyNotStored(key_not_stored(
                step_seq,
                limited.limit.run_limit_id,
                limit_name,
                key_field,
            )))
        }
    };
    let rows = query_in(
        tx,
        ctx.log,
        &CALL_RUN_LIMIT_ARRIVE_LOCKED
            .bind()
            .value(&limited.limit.run_limit_id)
            .value(&key_digest)
            .value(&limited.subject_id)
            .value(&limited.subject.code())
            .value(&ctx.begun.retention_class_id)
            .finish(),
        ctx.deadline,
    )
    .await?;
    let row = one_row(rows, &CALL_RUN_LIMIT_ARRIVE_LOCKED)?;
    let status: String = column(&row, &CALL_RUN_LIMIT_ARRIVE_LOCKED, "status")?;
    let due_at: Option<DateTime<Utc>> = column(&row, &CALL_RUN_LIMIT_ARRIVE_LOCKED, "due_at")?;
    let wait_seq: Option<i64> = column(&row, &CALL_RUN_LIMIT_ARRIVE_LOCKED, "wait_seq")?;
    match status.as_str() {
        "REFUSED" => Ok(Arrival::Refused),
        "WAITING" => Ok(Arrival::Placed(Placement {
            limit_key_digest: Some(key_digest),
            state: EntryState::WaitingForPlace,
            parked_at: Some(ctx.db_now),
            limit_wait_seq: wait_seq,
            due_at: ctx.db_now,
        })),
        "HELD" => Ok(Arrival::Placed(Placement {
            limit_key_digest: Some(key_digest),
            state: EntryState::Ready,
            parked_at: None,
            limit_wait_seq: None,
            due_at: due_at.map_or(ctx.db_now, |held| held.max(ctx.db_now)),
        })),
        other => Err(ContractBreach::impossible(
            format!(
                "the arrival of step {step_seq} of graph run {} at run limit {}",
                run.id, limited.limit.run_limit_id
            ),
            format!("it answered the status {other:?}, not HELD, WAITING or REFUSED"),
        )
        .into()),
    }
}

/// The quarantine of a root `step_seq` whose run limit `run_limit_id` is keyed
/// by an input field and whose step row holds no key: the build stores the key of
/// every node whose target it resolved to such a limit, so the target that
/// this slice resolves is not the build's (a child node that names no version,
/// whose newest version changed after the build). Pure.
fn key_not_stored(
    step_seq: i32,
    run_limit_id: i32,
    limit_name: &str,
    key_field: &str,
) -> QuarantineDetail {
    QuarantineDetail::graph_build_refused(std::iter::once(DetailProblem::new(
        InvalidCallCode::RunLimitKeyMissing.as_str(),
        &format!(
            "step {step_seq} names run limit {run_limit_id} ({limit_name:?}, keyed by the input \
             field {key_field:?}), and the build stored no key value for the step: the target \
             of the step is not the one that the build resolved"
        ),
    )))
}

/// The quarantine of a graph whose node `step_seq` has a deadline that is later
/// than the latest time that every client reads (`refused`): each start of the
/// node gives it again. Pure.
fn quarantine_of_late_deadline(step_seq: i32, refused: &InvalidDurableCall) -> DispatchStepResult {
    DispatchStepResult::quarantine(QuarantineDetail::graph_build_refused(std::iter::once(
        DetailProblem::new(
            InvalidCallCode::DueTimeOverMaximum.as_str(),
            &format!("step {step_seq}: {refused}"),
        ),
    )))
}

/// [`quarantine_of_late_deadline`] of a task node, whose start bound ends at
/// `deadline`. Pure.
fn quarantine_of_late_start_bound(step_seq: i32, deadline: DateTime<Utc>) -> DispatchStepResult {
    let refused = InvalidDurableCall::StepDeadlineOverMaximum { deadline };
    quarantine_of_late_deadline(step_seq, &refused)
}

/// Fails step `step_seq` at once with `code`, before any work of it exists: its
/// limit refused it (`RUN_LIMIT_FULL`), or its input is above the stored value
/// limit (`STEP_INPUT_REFUSED`). A leaf of the outcomes that is gone is
/// [`DispatchStepResult::LeafGone`].
async fn refuse_root_in(
    tx: &mut Transaction<'_>,
    ctx: &RootStartContext<'_>,
    run: &mut WorkflowRunLeafRow,
    steps: &mut BTreeMap<i32, StepRow>,
    outcomes: &mut StepOutcomes,
    step_seq: i32,
    code: BuiltInCode,
    message: &str,
) -> Result<DispatchStepResult, BrokerError> {
    let failed = record_immediate_step_failure_in(
        tx,
        ctx.log,
        ctx.outcomes_leaf,
        ctx.begun.workflow_run_id,
        ctx.begun.retention_class_id,
        run,
        ctx.reg,
        steps,
        outcomes,
        step_seq,
        code.as_str(),
        message,
        ctx.db_now,
        ctx.deadline,
    );
    failed.await.map(DispatchStepResult::of_immediate_failure)
}

/// Fails step `step_seq` at once with `DEADLINE_PASSED_BEFORE_ATTEMPT`: its
/// absolute deadline already passed by the time the step was ready to dispatch. A leaf
/// of the outcomes that is gone is [`DispatchStepResult::LeafGone`].
async fn fail_deadline_passed_in(
    tx: &mut Transaction<'_>,
    ctx: &RootStartContext<'_>,
    run: &mut WorkflowRunLeafRow,
    steps: &mut BTreeMap<i32, StepRow>,
    outcomes: &mut StepOutcomes,
    step_seq: i32,
    message: &str,
) -> Result<DispatchStepResult, BrokerError> {
    let failed = record_immediate_step_failure_in(
        tx,
        ctx.log,
        ctx.outcomes_leaf,
        ctx.begun.workflow_run_id,
        ctx.begun.retention_class_id,
        run,
        ctx.reg,
        steps,
        outcomes,
        step_seq,
        crate::catalog::DeadlineCause::DeadlinePassedBeforeAttempt.as_str(),
        message,
        ctx.db_now,
        ctx.deadline,
    );
    failed.await.map(DispatchStepResult::of_immediate_failure)
}

/// The quarantine of the step `step_seq`, whose start meets the deployment cause
/// `deploy_code`. Pure.
fn deployment_problem(step_seq: i32, deploy_code: DeployCode) -> DispatchStepResult {
    DispatchStepResult::Refused(ValueRefusal::Quarantine(
        QuarantineDetail::StepStartDeploymentProblem {
            step_seq,
            call: StepCallKind::GraphNode,
            deploy_code,
        },
    ))
}

/// The limit of a task root, when its task declares one, with the key that
/// the build stored on the step row `step`. Pure.
///
/// Errors: the registry contract errors of the task's limit.
fn limited_task<'a>(
    meta: &'a TaskDispatchMeta,
    spec: &GraphTaskNodeSpec,
    step: Option<&StepRow>,
    task_run_id: Uuid,
) -> Result<Option<LimitedRoot<'a>>, BrokerError> {
    Ok(meta.run_limit(&spec.task_name)?.map(|limit| LimitedRoot {
        limit,
        stored_key: step.and_then(|step| step.limit_key_digest),
        subject_id: task_run_id,
        subject: LimitSubject::TaskRun,
    }))
}

/// The limit of a child root, when its workflow version declares one, with
/// the key that the build stored on the step row `step`. Pure.
///
/// Errors: the registry contract errors of the version's limit.
fn limited_child<'a>(
    meta: &'a ChildVersionDispatchMeta,
    spec: &GraphChildNodeSpec,
    step: Option<&StepRow>,
    child_run_id: Uuid,
) -> Result<Option<LimitedRoot<'a>>, BrokerError> {
    Ok(meta
        .run_limit(&spec.workflow_name)?
        .map(|limit| LimitedRoot {
            limit,
            stored_key: step.and_then(|step| step.limit_key_digest),
            subject_id: child_run_id,
            subject: LimitSubject::WorkflowRun,
        }))
}

/// Starts the task step `step` in memory: its task run is `task_run_id`, and its
/// input reads the ends below `rank_bound`.
fn start_task_step(step: &mut StepRow, task_run_id: Uuid, now: DateTime<Utc>, rank_bound: i32) {
    step.state = 3;
    step.task_run_id = Some(task_run_id);
    step.started_at = Some(now);
    step.input_rank_bound = Some(rank_bound);
    step.dirty = true;
}

/// Prepares the start of task step `step_seq`: its input, its place under its
/// run limit, and its record in `starts`; the step is started in memory.
///
/// Writes: the run limit rows of the arrival, or the failed outcome of the
/// step when its limit refuses it or its input is above the stored value
/// limit. It writes no row of a started root; that is
/// [`write_root_starts_in`].
///
/// A step whose limit key the slice did not lock stays ready.
///
/// Errors: a statement failed. A task that is not registered, and a step
/// input that does not read, answer a quarantine, not an error.
pub(super) async fn prepare_task_root_in(
    tx: &mut Transaction<'_>,
    ctx: &RootStartContext<'_>,
    run: &mut WorkflowRunLeafRow,
    steps: &mut BTreeMap<i32, StepRow>,
    outcomes: &mut StepOutcomes,
    starts: &mut PendingRootStarts,
    step_seq: i32,
    spec: &GraphTaskNodeSpec,
) -> Result<DispatchStepResult, BrokerError> {
    let (route_id, priority, meta) = match ctx.reg.resolve_task_route(spec) {
        Ok(placed) => placed,
        Err(deploy_code) => return Ok(deployment_problem(step_seq, deploy_code)),
    };
    let task_run_id = mint_step_task_run_id(run.root_workflow_run_id, run.id, step_seq)?;
    let rank_bound = run.next_ended_rank;
    let input_spec = RootInputSpec::new(step_seq, &spec.input_bindings, "step");
    let (input, plain_input) =
        match root_input_in(tx, ctx, run, steps, outcomes, input_spec).await? {
            Ok(assembled) => assembled,
            Err(answer) => return Ok(answer),
        };
    let initial_deadline = match resolve_step_deadline(spec.deadline, ctx.db_now) {
        Ok(resolved) => resolved,
        Err(NoTimeToBegin::LaterThanReadable { deadline }) => {
            return Ok(quarantine_of_late_start_bound(step_seq, deadline));
        }
        Err(
            NoTimeToBegin::DeadlinePassed { .. } | NoTimeToBegin::LengthGivesNoLaterTime { .. },
        ) => {
            hold_for_its_hooks(ctx, outcomes, step_seq, RefusedStepInput::Stored(input));
            let message = "task step deadline passed before dispatch";
            return fail_deadline_passed_in(tx, ctx, run, steps, outcomes, step_seq, message).await;
        }
    };
    let step = steps.get(&step_seq);
    match whole_value_task_key(step, step_seq, spec, meta, plain_input.as_deref())? {
        WholeValueKey::Settled => {}
        WholeValueKey::NotLocked => return Ok(DispatchStepResult::StaysReady),
        WholeValueKey::Refused(detail) => return Ok(DispatchStepResult::quarantine(detail)),
    }
    let limited = limited_task(meta, spec, steps.get(&step_seq), task_run_id)?;
    let placement = match arrive_in(tx, ctx, run, step_seq, limited).await? {
        Arrival::Placed(placement) => placement,
        Arrival::Refused => {
            hold_for_its_hooks(ctx, outcomes, step_seq, RefusedStepInput::Stored(input));
            let (code, message) = (BuiltInCode::RunLimitFull, "run limit is full (REFUSE)");
            return refuse_root_in(tx, ctx, run, steps, outcomes, step_seq, code, message).await;
        }
        Arrival::KeyNotStored(detail) => return Ok(DispatchStepResult::quarantine(detail)),
    };
    let (run_due_at, resolved_deadline) = step_timing(
        spec.deadline,
        ctx.db_now,
        initial_deadline,
        placement.due_at,
    );
    let (deadline, deadline_scope) = resolved_deadline.columns();
    starts.tasks.push(StartedTaskRoot {
        task_run_id,
        step_seq,
        placement,
        run_due_at,
        task_name_id: meta.task_name_id,
        route_id,
        options_id: meta.options_id,
        run_limit_id: meta.run_limit_id,
        priority,
        max_attempts: meta.max_attempts,
        input,
        deadline,
        deadline_scope,
    });
    if let Some(step) = steps.get_mut(&step_seq) {
        start_task_step(step, task_run_id, ctx.db_now, rank_bound);
    }
    run.open_steps += 1;
    Ok(DispatchStepResult::Started)
}

/// Fails child step `step_seq` at once with `CHILD_DEPTH_LIMIT_REACHED` when
/// its child would nest deeper than the tree maximum; `None` when the child may
/// start. The input of a step with end hooks is assembled first: they get it. A leaf
/// that is gone, of a value of that input or of the outcomes, is
/// [`DispatchStepResult::LeafGone`].
async fn refuse_deep_child_in(
    tx: &mut Transaction<'_>,
    ctx: &RootStartContext<'_>,
    run: &mut WorkflowRunLeafRow,
    steps: &mut BTreeMap<i32, StepRow>,
    outcomes: &mut StepOutcomes,
    spec: RootInputSpec<'_>,
) -> Result<Option<DispatchStepResult>, BrokerError> {
    let step_seq = spec.step_seq;
    let child_depth = run.depth.saturating_add(1);
    if u16::try_from(child_depth).unwrap_or(u16::MAX) <= WORKFLOW_TREE_DEPTH_MAXIMUM {
        return Ok(None);
    }
    if has_end_hooks(ctx, step_seq) {
        let rank_bound = run.next_ended_rank;
        let assembled = assemble_root_input_in(tx, ctx, steps, outcomes, rank_bound, spec).await?;
        let input = match assembled {
            LeafAnswer::LeafGone => return Ok(Some(DispatchStepResult::LeafGone)),
            LeafAnswer::Answered(Ok((input, _plain))) => RefusedStepInput::Stored(input),
            LeafAnswer::Answered(Err(refusal)) => {
                tracing::warn!(
                    workflow_run_id = %run.id,
                    wake_up_generation = ctx.begun.claim_generation,
                    step_seq,
                    ?refusal,
                    "a child step past the tree depth has an input that does not store: the \
                     code of its end hooks does not run"
                );
                RefusedStepInput::NotStored
            }
        };
        outcomes.hold_refused_input(step_seq, input);
    }
    let failed = record_immediate_step_failure_in(
        tx,
        ctx.log,
        ctx.outcomes_leaf,
        ctx.begun.workflow_run_id,
        ctx.begun.retention_class_id,
        run,
        ctx.reg,
        steps,
        outcomes,
        step_seq,
        BuiltInCode::ChildDepthLimitReached.as_str(),
        &format!(
            "child workflow depth {child_depth} exceeds maximum {WORKFLOW_TREE_DEPTH_MAXIMUM}"
        ),
        ctx.db_now,
        ctx.deadline,
    )
    .await?;
    Ok(Some(DispatchStepResult::of_immediate_failure(failed)))
}

/// The record of a child root from its prepared parts. Pure.
fn started_child_root(
    child_run_id: Uuid,
    step_seq: i32,
    placement: Placement,
    meta: &ChildVersionDispatchMeta,
    spec: &GraphChildNodeSpec,
    input: Vec<u8>,
    timing: (DateTime<Utc>, Option<DateTime<Utc>>),
) -> StartedChildRoot {
    let (run_due_at, run_deadline) = timing;
    let start_priority = spec.priority_override.map(|given| given.clamp(1, 100));
    let priority = start_priority.unwrap_or(meta.wake_up_priority);
    // A graph child (form 1) waits for its build; a durable child (form 2)
    // starts at its first segment.
    let (build_stage, segment, segment_first_seq): (Option<i16>, Option<i32>, Option<i32>) =
        if meta.form == 1 {
            (Some(2), None, None)
        } else {
            (None, Some(1), Some(0))
        };
    StartedChildRoot {
        child_run_id,
        step_seq,
        placement,
        run_due_at,
        request_digest: workflow_request_digest(&spec.workflow_name, &input, &[]),
        workflow_version_id: meta.workflow_version_id,
        form: meta.form,
        build_stage,
        segment,
        segment_first_seq,
        run_limit_id: meta.run_limit_id,
        route_id: meta.route_id,
        start_priority,
        priority,
        run_deadline,
        entry_deadline: child_entry_deadline(placement.state.code(), run_deadline),
        input,
    }
}

/// Prepares the start of child workflow step `step_seq`: its input, its place
/// under its run limit, and its record in `starts`; the step is started in
/// memory.
///
/// Writes: the run limit rows of the arrival, or the failed outcome of the
/// step when its limit refuses it, its depth is too great or its input is above
/// the stored value limit. It writes no row of a started root; that is
/// [`write_root_starts_in`].
///
/// A step whose limit key the slice did not lock stays ready.
///
/// Errors: a statement failed. A workflow version that is not registered, and
/// a step input that does not read, answer a quarantine, not an error.
pub(super) async fn prepare_child_root_in(
    tx: &mut Transaction<'_>,
    ctx: &RootStartContext<'_>,
    run: &mut WorkflowRunLeafRow,
    steps: &mut BTreeMap<i32, StepRow>,
    outcomes: &mut StepOutcomes,
    starts: &mut PendingRootStarts,
    step_seq: i32,
    spec: &GraphChildNodeSpec,
) -> Result<DispatchStepResult, BrokerError> {
    let input_spec = RootInputSpec::new(step_seq, &spec.input_bindings, "child step");
    if let Some(failed) = refuse_deep_child_in(tx, ctx, run, steps, outcomes, input_spec).await? {
        return Ok(failed);
    }
    let Some(meta) = ctx
        .reg
        .resolve_child_version(&spec.workflow_name, spec.version)
    else {
        let not_registered = DeployCode::WorkflowVersionNotRegistered;
        return Ok(deployment_problem(step_seq, not_registered));
    };
    let child_run_id = mint_child_workflow_run_id(run.root_workflow_run_id, run.id, step_seq)?;
    let (input, plain_input) =
        match root_input_in(tx, ctx, run, steps, outcomes, input_spec).await? {
            Ok(assembled) => assembled,
            Err(answer) => return Ok(answer),
        };
    let resolved = resolve_child_deadline(spec.deadline, meta.run_deadline, ctx.db_now);
    if let Err(refused @ InvalidDurableCall::ChildDeadlineOverMaximum { .. }) = &resolved {
        return Ok(quarantine_of_late_deadline(step_seq, refused));
    }
    let Ok(initial_deadline) = resolved else {
        hold_for_its_hooks(ctx, outcomes, step_seq, RefusedStepInput::Stored(input));
        let message = "child workflow step deadline passed before dispatch";
        return fail_deadline_passed_in(tx, ctx, run, steps, outcomes, step_seq, message).await;
    };
    let step = steps.get(&step_seq);
    match whole_value_child_key(step, step_seq, spec, meta, plain_input.as_deref())? {
        WholeValueKey::Settled => {}
        WholeValueKey::NotLocked => return Ok(DispatchStepResult::StaysReady),
        WholeValueKey::Refused(detail) => return Ok(DispatchStepResult::quarantine(detail)),
    }
    let limited = limited_child(meta, spec, steps.get(&step_seq), child_run_id)?;
    let placement = match arrive_in(tx, ctx, run, step_seq, limited).await? {
        Arrival::Placed(placement) => placement,
        Arrival::Refused => {
            hold_for_its_hooks(ctx, outcomes, step_seq, RefusedStepInput::Stored(input));
            let code = BuiltInCode::RunLimitFull;
            let message = "child workflow run limit is full (REFUSE)";
            return refuse_root_in(tx, ctx, run, steps, outcomes, step_seq, code, message).await;
        }
        Arrival::KeyNotStored(detail) => return Ok(DispatchStepResult::quarantine(detail)),
    };
    let timing = child_timing(
        spec.deadline,
        meta.run_deadline,
        (ctx.db_now, initial_deadline),
        placement.due_at,
    );
    starts.children.push(started_child_root(
        child_run_id,
        step_seq,
        placement,
        meta,
        spec,
        input,
        timing,
    ));
    if let Some(step) = steps.get_mut(&step_seq) {
        step.state = 3;
        step.child_workflow_run_id = Some(child_run_id);
        step.started_at = Some(ctx.db_now);
        step.dirty = true;
    }
    run.open_steps += 1;
    Ok(DispatchStepResult::Started)
}

/// Checks that a write inserted the rows that it must. Pure.
///
/// Errors: it wrote another count.
fn expect_rows_written(
    statement: &'static str,
    written: u64,
    expected: usize,
) -> Result<(), ContractBreach> {
    if usize::try_from(written).is_ok_and(|count| count == expected) {
        return Ok(());
    }
    Err(ContractBreach::impossible(
        format!("the statement {statement}"),
        format!("it wrote {written} rows for the start of {expected}"),
    ))
}

/// Writes the task runs of `roots` with one feed group, and their entries.
async fn write_task_roots_in(
    tx: &mut Transaction<'_>,
    ctx: &RootStartContext<'_>,
    roots: &[StartedTaskRoot],
) -> Result<(), BrokerError> {
    let workflow_run_id = ctx.begun.workflow_run_id;
    let retention = ctx.begun.retention_class_id;
    let ids: Vec<Uuid> = roots.iter().map(|r| r.task_run_id).collect();
    let digests: Vec<Option<Uuid>> = roots.iter().map(|r| r.placement.limit_key_digest).collect();
    let run_due_ats: Vec<DateTime<Utc>> = roots.iter().map(|r| r.run_due_at).collect();
    let task_names: Vec<i32> = roots.iter().map(|r| r.task_name_id).collect();
    let routes: Vec<i32> = roots.iter().map(|r| r.route_id).collect();
    let options: Vec<i32> = roots.iter().map(|r| r.options_id).collect();
    let step_seqs: Vec<i32> = roots.iter().map(|r| r.step_seq).collect();
    let limits: Vec<Option<i32>> = roots.iter().map(|r| r.run_limit_id).collect();
    let priorities: Vec<i16> = roots.iter().map(|r| r.priority).collect();
    let attempts: Vec<i16> = roots.iter().map(|r| r.max_attempts).collect();
    let inputs: Vec<&[u8]> = roots.iter().map(|r| r.input.as_slice()).collect();
    let deadlines: Vec<Option<DateTime<Utc>>> = roots.iter().map(|r| r.deadline).collect();
    let deadline_scopes: Vec<Option<i16>> = roots.iter().map(|r| r.deadline_scope).collect();
    let feed_groups = execute_in(
        tx,
        ctx.log,
        &INSERT_STEP_TASK_RUNS_WITH_FEED
            .bind()
            .value(&workflow_run_id)
            .value(&ctx.db_now)
            .value(&retention)
            .value(&ids)
            .value(&digests)
            .value(&run_due_ats)
            .value(&task_names)
            .value(&routes)
            .value(&options)
            .value(&step_seqs)
            .value(&limits)
            .value(&priorities)
            .value(&attempts)
            .value(&inputs)
            .value(&deadlines)
            .value(&deadline_scopes)
            .value(&ctx.begun.run_trace_id)
            .finish(),
        ctx.deadline,
    )
    .await?;
    expect_rows_written(ROOT_TASK_RUNS_INSERT, feed_groups, 1)?;
    write_task_entries_in(tx, ctx, roots).await
}

/// Writes the first attempt queue entries of the task runs of `roots`.
async fn write_task_entries_in(
    tx: &mut Transaction<'_>,
    ctx: &RootStartContext<'_>,
    roots: &[StartedTaskRoot],
) -> Result<(), BrokerError> {
    let workflow_run_id = ctx.begun.workflow_run_id;
    let retention = ctx.begun.retention_class_id;
    let ids: Vec<Uuid> = roots.iter().map(|r| r.task_run_id).collect();
    let digests: Vec<Option<Uuid>> = roots.iter().map(|r| r.placement.limit_key_digest).collect();
    let entry_due_ats: Vec<DateTime<Utc>> = roots.iter().map(|r| r.placement.due_at).collect();
    let parked: Vec<Option<DateTime<Utc>>> = roots.iter().map(|r| r.placement.parked_at).collect();
    let wait_seqs: Vec<Option<i64>> = roots.iter().map(|r| r.placement.limit_wait_seq).collect();
    let routes: Vec<i32> = roots.iter().map(|r| r.route_id).collect();
    let task_names: Vec<i32> = roots.iter().map(|r| r.task_name_id).collect();
    let limits: Vec<Option<i32>> = roots.iter().map(|r| r.run_limit_id).collect();
    let priorities: Vec<i16> = roots.iter().map(|r| r.priority).collect();
    let states: Vec<i16> = roots.iter().map(|r| r.placement.state.code()).collect();
    let deadlines: Vec<Option<DateTime<Utc>>> = roots.iter().map(|r| r.deadline).collect();
    let step_seqs: Vec<i32> = roots.iter().map(|r| r.step_seq).collect();
    let entries = execute_in(
        tx,
        ctx.log,
        &INSERT_STEP_ATTEMPT_QUEUE_ROWS
            .bind()
            .value(&workflow_run_id)
            .value(&retention)
            .value(&ids)
            .value(&digests)
            .value(&entry_due_ats)
            .value(&parked)
            .value(&wait_seqs)
            .value(&routes)
            .value(&task_names)
            .value(&limits)
            .value(&priorities)
            .value(&states)
            .value(&deadlines)
            .value(&step_seqs)
            .finish(),
        ctx.deadline,
    )
    .await?;
    Ok(expect_rows_written(
        ROOT_ATTEMPT_QUEUE_INSERT,
        entries,
        roots.len(),
    )?)
}

/// Writes the child runs of `roots` with one feed group, and their first
/// wake-up entries.
async fn write_child_roots_in(
    tx: &mut Transaction<'_>,
    ctx: &RootStartContext<'_>,
    root_workflow_run_id: Uuid,
    child_depth: i16,
    roots: &[StartedChildRoot],
) -> Result<(), BrokerError> {
    let retention = ctx.begun.retention_class_id;
    let ids: Vec<Uuid> = roots.iter().map(|r| r.child_run_id).collect();
    let digests: Vec<Option<Uuid>> = roots.iter().map(|r| r.placement.limit_key_digest).collect();
    let due_ats: Vec<DateTime<Utc>> = roots.iter().map(|r| r.run_due_at).collect();
    let limits: Vec<Option<i32>> = roots.iter().map(|r| r.run_limit_id).collect();
    let requests: Vec<Uuid> = roots.iter().map(|r| r.request_digest).collect();
    let versions: Vec<i32> = roots.iter().map(|r| r.workflow_version_id).collect();
    let step_seqs: Vec<i32> = roots.iter().map(|r| r.step_seq).collect();
    let segments: Vec<Option<i32>> = roots.iter().map(|r| r.segment).collect();
    let first_seqs: Vec<Option<i32>> = roots.iter().map(|r| r.segment_first_seq).collect();
    let forms: Vec<i16> = roots.iter().map(|r| r.form).collect();
    let stages: Vec<Option<i16>> = roots.iter().map(|r| r.build_stage).collect();
    let inputs: Vec<&[u8]> = roots.iter().map(|r| r.input.as_slice()).collect();
    let run_deadlines: Vec<Option<DateTime<Utc>>> = roots.iter().map(|r| r.run_deadline).collect();
    let priorities: Vec<Option<i16>> = roots.iter().map(|r| r.start_priority).collect();
    let feed_groups = execute_in(
        tx,
        ctx.log,
        &INSERT_CHILD_WORKFLOW_RUNS_WITH_FEED
            .bind()
            .value(&root_workflow_run_id)
            .value(&ctx.begun.workflow_run_id)
            .value(&ctx.db_now)
            .value(&child_depth)
            .value(&retention)
            .value(&ids)
            .value(&requests)
            .value(&digests)
            .value(&due_ats)
            .value(&versions)
            .value(&step_seqs)
            .value(&segments)
            .value(&first_seqs)
            .value(&limits)
            .value(&forms)
            .value(&stages)
            .value(&inputs)
            .value(&run_deadlines)
            .value(&priorities)
            .value(&ctx.begun.run_trace_id)
            .finish(),
        ctx.deadline,
    )
    .await?;
    expect_rows_written(ROOT_CHILD_RUNS_INSERT, feed_groups, 1)?;
    write_child_entries_in(tx, ctx, roots).await
}

/// Writes the first wake-up entries of the child runs of `roots`.
async fn write_child_entries_in(
    tx: &mut Transaction<'_>,
    ctx: &RootStartContext<'_>,
    roots: &[StartedChildRoot],
) -> Result<(), BrokerError> {
    let retention = ctx.begun.retention_class_id;
    let ids: Vec<Uuid> = roots.iter().map(|r| r.child_run_id).collect();
    let digests: Vec<Option<Uuid>> = roots.iter().map(|r| r.placement.limit_key_digest).collect();
    let due_ats: Vec<DateTime<Utc>> = roots
        .iter()
        .map(|r| first_wake_up_due(r.placement.due_at, r.run_deadline))
        .collect();
    let limits: Vec<Option<i32>> = roots.iter().map(|r| r.run_limit_id).collect();
    let routes: Vec<i32> = roots.iter().map(|r| r.route_id).collect();
    let priorities: Vec<i16> = roots.iter().map(|r| r.priority).collect();
    let parked: Vec<Option<DateTime<Utc>>> = roots.iter().map(|r| r.placement.parked_at).collect();
    let wait_seqs: Vec<Option<i64>> = roots.iter().map(|r| r.placement.limit_wait_seq).collect();
    let entry_deadlines: Vec<Option<DateTime<Utc>>> =
        roots.iter().map(|r| r.entry_deadline).collect();
    let states: Vec<i16> = roots.iter().map(|r| r.placement.state.code()).collect();
    let entries = execute_in(
        tx,
        ctx.log,
        &INSERT_CHILD_WAKE_UP_QUEUE_ROWS
            .bind()
            .value(&retention)
            .value(&ids)
            .value(&digests)
            .value(&due_ats)
            .value(&parked)
            .value(&wait_seqs)
            .value(&entry_deadlines)
            .value(&routes)
            .value(&limits)
            .value(&priorities)
            .value(&states)
            .finish(),
        ctx.deadline,
    )
    .await?;
    Ok(expect_rows_written(
        ROOT_WAKE_UP_QUEUE_INSERT,
        entries,
        roots.len(),
    )?)
}

/// Writes every pending root of the slice and empties `starts`.
///
/// Writes, in this order and in a number of statements that does not grow with
/// the roots: the distinct route priority pairs; the task runs with one feed
/// group and their attempt queue entries; the child runs with one feed group
/// and their wake-up entries; one owed notice per distinct route of a root
/// whose entry is ready; the entries of the roots that got a limit place since
/// their arrival. Nothing is written when no root is pending.
///
/// Errors: a statement failed, and the transaction is aborted then. A write
/// that inserts another row count than it must is a contract error.
pub(super) async fn write_root_starts_in(
    tx: &mut Transaction<'_>,
    ctx: &RootStartContext<'_>,
    root_workflow_run_id: Uuid,
    child_depth: i16,
    starts: &mut PendingRootStarts,
) -> Result<(), BrokerError> {
    if starts.is_empty() {
        return Ok(());
    }
    let (route_ids, priorities) = starts.route_priority_pairs();
    let _pairs_written = execute_in(
        tx,
        ctx.log,
        &UPSERT_ROUTE_PRIORITIES
            .bind()
            .value(&route_ids)
            .value(&priorities)
            .finish(),
        ctx.deadline,
    )
    .await?;
    for chunk in starts.tasks.chunks(FEED_GROUP_EVENTS_MAXIMUM) {
        write_task_roots_in(tx, ctx, chunk).await?;
    }
    for chunk in starts.children.chunks(FEED_GROUP_EVENTS_MAXIMUM) {
        write_child_roots_in(tx, ctx, root_workflow_run_id, child_depth, chunk).await?;
    }
    owe_route_notices_in(tx, ctx, &starts.ready_routes()).await?;
    for arrived in starts.arrived_waiting() {
        let _promoted = move_promoted_entries_in(tx, ctx.log, &arrived, ctx.deadline).await?;
    }
    *starts = PendingRootStarts::default();
    Ok(())
}

/// Owes one notice on each distinct route of `routes`; none when empty.
async fn owe_route_notices_in(
    tx: &mut Transaction<'_>,
    ctx: &RootStartContext<'_>,
    routes: &[i32],
) -> Result<(), BrokerError> {
    owe_start_notices_on_routes_in(tx, ctx.log, routes, ctx.deadline).await
}

/// Owes one `start` notice on each distinct route of `routes`; none when
/// empty. Writes in `tx`; it does not commit.
pub(crate) async fn owe_start_notices_on_routes_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    routes: &[i32],
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    if routes.is_empty() {
        return Ok(());
    }
    let routes = routes.to_vec();
    let _owed = query_in(
        tx,
        log,
        &OWE_START_ROUTE_NOTICES
            .bind()
            .value(&routes)
            .value(&START_NOTICE_PAYLOAD)
            .finish(),
        deadline,
    )
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::codec::{MAX_INT_DIGITS, MAX_VALUE_JSON_DEPTH};

    /// The key of the field `tenant` of `plain`, or the refusal of step 3.
    fn key_of(plain: &str) -> Result<Vec<u8>, QuarantineDetail> {
        whole_value_key_text(3, plain.as_bytes(), "tenant").map(CanonicalKeyText::into_bytes)
    }

    /// The object of the value is its first level.
    #[test]
    fn a_value_at_the_bounds_of_a_stored_value_gives_its_key() {
        let arrays = MAX_VALUE_JSON_DEPTH - 1;
        let deepest = "[".repeat(arrays) + &"]".repeat(arrays);
        let longest = "9".repeat(MAX_INT_DIGITS);
        for note in [deepest, longest] {
            let value = format!(r#"{{"note":{note},"tenant": "acme" }}"#);
            assert_eq!(key_of(&value), Ok(br#""acme""#.to_vec()));
        }
    }

    #[test]
    fn a_value_with_no_key_names_what_it_is() {
        let refused = |code: InvalidCallCode, problem: &str| {
            Err(QuarantineDetail::graph_build_refused(std::iter::once(
                DetailProblem::new(code.as_str(), problem),
            )))
        };
        assert_eq!(
            key_of(r#"{"tenant":"acme""#),
            refused(
                InvalidCallCode::InputRefused,
                "step 3 whole input is not JSON"
            )
        );
        assert_eq!(
            key_of("[1]"),
            refused(
                InvalidCallCode::InputRefused,
                "step 3 whole-value input is not a JSON object (cannot read run limit key field \"tenant\")"
            )
        );
        assert_eq!(
            key_of(r#"{"other":{"tenant":"acme"}}"#),
            refused(
                InvalidCallCode::RunLimitKeyMissing,
                "step 3 has a whole-value input without the run limit key field \"tenant\""
            )
        );
    }

    /// A codec that frames each value with its role, raises for a value of
    /// another role, and answers an erased value for `erased`.
    struct RoleCodec;

    impl ValueCodec for RoleCodec {
        fn encode(&self, data: &[u8], context: &CodecContext) -> Vec<u8> {
            assert!(data != b"\"refused\"", "the codec refuses the value");
            let mut framed = format!("{}:", context.role.as_str()).into_bytes();
            framed.extend_from_slice(data);
            framed
        }

        fn decode(&self, data: &[u8], context: &CodecContext) -> Option<Vec<u8>> {
            let framed = data
                .strip_prefix(context.role.as_str().as_bytes())
                .and_then(|rest| rest.strip_prefix(b":"))
                .expect("a value of the role");
            (framed != b"erased").then(|| framed.to_vec())
        }
    }

    /// The stored value of `framed`, as [`RoleCodec`] writes it.
    fn stored(framed: &str) -> Vec<u8> {
        let mut bytes = vec![1_u8];
        bytes.extend_from_slice(framed.as_bytes());
        bytes
    }

    fn output_of(payload: &[u8]) -> Result<Vec<u8>, ValueRefusal> {
        let tree_root = CodecRoot::workflow_run(Uuid::from_u128(7));
        output_of_payload(Some(&RoleCodec), 2, payload, tree_root)
    }

    #[test]
    fn a_payload_becomes_an_output_and_an_erased_one_keeps_its_bytes() {
        assert_eq!(
            output_of(&stored("SIGNAL_PAYLOAD:1")),
            Ok(stored("OUTPUT:1"))
        );
        let erased = stored("SIGNAL_PAYLOAD:erased");
        assert_eq!(output_of(&erased), Ok(erased.clone()));
        let tree_root = CodecRoot::workflow_run(Uuid::from_u128(7));
        assert_eq!(
            output_of_payload(None, 2, b"\x001", tree_root),
            Ok(b"\x001".to_vec()),
            "with no codec the bytes are the same"
        );
    }

    #[test]
    fn a_codec_that_fails_on_the_payload_or_on_the_output_makes_the_run_due_again() {
        for payload in ["OUTPUT:1", "SIGNAL_PAYLOAD:\"refused\""] {
            match output_of(&stored(payload)) {
                Err(ValueRefusal::CodecFailed(failure)) => {
                    assert!(failure.what.contains("step 2"), "{failure:?}");
                }
                other => panic!("expected a failure of the codec, got {other:?}"),
            }
        }
    }

    #[test]
    fn a_payload_with_an_unknown_header_quarantines_the_run() {
        match output_of(b"\x09{}") {
            Err(ValueRefusal::Quarantine(QuarantineDetail::RecordUnreadable {
                record, ..
            })) => assert_eq!(record, UnreadableRecord::StepOutcome),
            other => panic!("expected an unreadable record, got {other:?}"),
        }
    }
}
