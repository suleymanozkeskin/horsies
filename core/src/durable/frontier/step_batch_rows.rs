//! The rows of one group of a batch start ([`super::step_batch`]): set statements that
//! write what the single start of a queued step writes, row for row.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::step_batch::NewBatchStep;
use super::step_task::RegisteredStepTask;
use super::*;
use perennial_core_model::core::lifecycle::AttemptQueueState;

static UPSERT_PRIORITIES_OF_ROUTE: TypedStatement = TypedStatement::new(
    "durable_batch_upsert_route_priorities",
    "INSERT INTO perennial.perennial_route_priorities (route_id, priority) \
     SELECT DISTINCT $1::int4, p.priority FROM unnest($2::int2[]) AS p(priority) \
     ORDER BY 2 \
     ON CONFLICT (route_id, priority) DO NOTHING",
    &[ParameterType::Int4, ParameterType::Int2Array],
);

/// The task runs of the steps with one group of their feed events, in step order. Their
/// trace is the trace of the run: `$17`, which the wake-up of the call holds. The
/// statement reads no row of the run.
static INSERT_TASK_RUNS_WITH_FEED: TypedStatement = TypedStatement::new(
    "durable_batch_insert_step_task_runs_with_feed",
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
             $3, u.due_at, u.deadline, $4, $5, \
             $6, u.step_seq, NULL, $7, NULL, \
             NULL, u.priority, $8, $2, 4::smallint, \
             NULL, NULL, u.deadline_scope, 1::smallint, u.input, \
             perennial.perennial_span_carrier($17, perennial.perennial_step_span_id($1, u.step_seq)), \
             NULL \
         FROM unnest($9::uuid[], $10::int4[], $11::uuid[], $12::timestamptz[], \
                     $13::timestamptz[], $14::int2[], $15::int2[], $16::bytea[]) \
              AS u(id, step_seq, limit_key_digest, due_at, deadline, deadline_scope, priority, input) \
         ORDER BY u.id \
         ON CONFLICT (id, retention_class_id) DO NOTHING \
         RETURNING id, workflow_run_id, origin, invocation, task_name_id, sent_at, step_seq \
     ) \
     INSERT INTO perennial.perennial_feed_pending (xact_id, seq, event_count, events) \
     SELECT \
         pg_current_xact_id()::text::bigint, \
         nextval('perennial.perennial_feed_pending_seq'), \
         count(*)::smallint, \
         string_agg( \
             perennial.perennial_feed_event( \
                 1::smallint, ins.id, ins.workflow_run_id, ins.origin, ins.invocation, \
                 ins.task_name_id::bigint, ins.sent_at, int4send(ins.step_seq), NULL::text \
             ), \
             ''::bytea ORDER BY ins.step_seq \
         ) \
     FROM ins \
     HAVING count(*) > 0",
    &[
        ParameterType::Uuid,             // $1 workflow_run_id
        ParameterType::Int2,             // $2 retention_class_id
        ParameterType::Timestamptz,      // $3 sent_at
        ParameterType::Int4,             // $4 task_name_id
        ParameterType::Int4,             // $5 route_id
        ParameterType::Int4,             // $6 options_id
        ParameterType::Int4,             // $7 run_limit_id
        ParameterType::Int2,             // $8 max_attempts
        ParameterType::UuidArray,        // $9 id
        ParameterType::Int4Array,        // $10 step_seq
        ParameterType::UuidArray,        // $11 limit_key_digest
        ParameterType::TimestamptzArray, // $12 due_at
        ParameterType::TimestamptzArray, // $13 deadline
        ParameterType::Int2Array,        // $14 deadline_scope
        ParameterType::Int2Array,        // $15 priority
        ParameterType::ByteaArray,       // $16 input
        ParameterType::Uuid,             // $17 the trace of the run
    ],
);

static INSERT_ATTEMPTS: TypedStatement = TypedStatement::new(
    "durable_batch_insert_step_attempt_queue",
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
         NULL, NULL, CASE WHEN u.limit_wait_seq IS NOT NULL THEN $3 END, NULL, u.limit_wait_seq, \
         NULL, NULL, u.deadline, $4, NULL, \
         $5, $6, u.step_seq, u.priority, u.state, 1::smallint, 0::smallint, \
         4::smallint, 0::smallint, NULL, $2, \
         NULL, NULL \
     FROM unnest($7::uuid[], $8::uuid[], $9::timestamptz[], $10::int8[], \
                 $11::timestamptz[], $12::int2[], $13::int2[], $14::int4[]) \
          AS u(task_run_id, limit_key_digest, due_at, limit_wait_seq, deadline, priority, state, \
               step_seq) \
     ORDER BY u.task_run_id \
     ON CONFLICT (task_run_id) DO NOTHING",
    &[
        ParameterType::Uuid,             // $1 workflow_run_id
        ParameterType::Int2,             // $2 retention_class_id
        ParameterType::Timestamptz,      // $3 the time of the group
        ParameterType::Int4,             // $4 route_id
        ParameterType::Int4,             // $5 task_name_id
        ParameterType::Int4,             // $6 run_limit_id
        ParameterType::UuidArray,        // $7 task_run_id
        ParameterType::UuidArray,        // $8 limit_key_digest
        ParameterType::TimestamptzArray, // $9 due_at
        ParameterType::Int8Array,        // $10 limit_wait_seq
        ParameterType::TimestamptzArray, // $11 deadline
        ParameterType::Int2Array,        // $12 priority
        ParameterType::Int2Array,        // $13 state
        ParameterType::Int4Array,        // $14 step_seq
    ],
);

/// A step of the group with its place.
pub(super) struct PlacedStep<'a> {
    pub(super) step: &'a NewBatchStep,
    pub(super) place: BatchPlace,
}

/// What the start of a step gives.
pub(super) enum BatchPlace {
    /// Its task run is written: due, or waiting for a limit place.
    Starts(StepEntry),
    /// The step ends with this failure, and no task run is written.
    Refused(RefusedAtStart),
}

/// The task run and the queue entry of a step.
pub(super) struct StepEntry {
    pub(super) limit_key_digest: Option<Uuid>,
    /// The due time of the queue entry.
    pub(super) due_at: DateTime<Utc>,
    /// The due time of the task run.
    pub(super) run_due_at: DateTime<Utc>,
    pub(super) deadline: Option<DateTime<Utc>>,
    pub(super) deadline_scope: Option<i16>,
    /// The number of the step in the waiting line of its limit key; none when the step
    /// holds a place or has no limit.
    pub(super) limit_wait_seq: Option<i64>,
    pub(super) priority: i16,
}

impl StepEntry {
    /// The state of the queue entry as its column holds it. Pure.
    fn queue_state(&self) -> i16 {
        let state = match self.limit_wait_seq {
            None => AttemptQueueState::Waiting,
            Some(_) => AttemptQueueState::WaitsForLimitPlace,
        };
        state.to_db_code()
    }
}

/// The failure of a step at its start.
pub(super) struct RefusedAtStart {
    pub(super) code: &'static str,
    pub(super) envelope: Vec<u8>,
    pub(super) ended_rank: i32,
}

impl BatchPlace {
    /// The refusal with `code`, which takes the rank `next_rank`.
    pub(super) fn refused(code: &'static str, message: &str, next_rank: &mut i32) -> Self {
        let ended_rank = *next_rank;
        *next_rank += 1;
        Self::Refused(RefusedAtStart {
            code,
            envelope: encode_step_error_envelope(code, Some(message), None),
            ended_rank,
        })
    }
}

/// What the transaction of a group wrote.
pub(super) struct WrittenGroup {
    pub(super) started: i32,
    pub(super) refused: i32,
    pub(super) owes_notices: bool,
    /// The step rows with the outcomes of the refused ones, in step order.
    pub(super) record: Vec<(RecordedStepRow, Option<RecordedStepOutcomeRow>)>,
}

/// The statement that writes the step rows of a group into `steps_leaf`, a leaf name of
/// the engine: a step with a rank ended at its start. `$13` is the span of the wake-up
/// that writes them. Pure.
fn insert_steps_sql(steps_leaf: &str) -> String {
    format!(
        "INSERT INTO perennial.{steps_leaf} ( \
             workflow_run_id, task_run_id, input_digest, \
             started_at, ended_at, recorded_at, step_seq, ended_rank, segment, \
             span_id, wake_up_span_id, kind, state, retention_class_id, \
             static_input, hook_target_ids \
         ) \
         SELECT \
             $1, u.task_run_id, u.input_digest, \
             $3, CASE WHEN u.ended_rank IS NOT NULL THEN $3 END, $3, u.step_seq, u.ended_rank, $4, \
             perennial.perennial_step_span_id($1, u.step_seq), $13, 1::smallint, \
             CASE WHEN u.ended_rank IS NULL THEN $6 ELSE $7 END, $2, \
             $5, u.hook_target_ids::int4[] \
         FROM unnest($8::int4[], $9::uuid[], $10::uuid[], $11::int4[], $12::text[]) \
              AS u(step_seq, task_run_id, input_digest, ended_rank, hook_target_ids) \
         ORDER BY u.step_seq"
    )
}

/// The number of rows of a list that the call bounds far below `i32::MAX`.
fn count_of<T>(rows: &[T]) -> i32 {
    i32::try_from(rows.len()).unwrap_or(i32::MAX)
}

impl DurableContext {
    /// Writes the placed steps of `task` in `tx`. The caller holds the lock of the run
    /// and the locks of the limit keys, and `hook_plan` has the hooks of each step that is
    /// refused.
    ///
    /// Errors: a failed statement.
    pub(super) async fn write_placed_steps_in(
        &self,
        tx: &mut Transaction<'_>,
        task: &RegisteredStepTask,
        (task_name, now): (&str, DateTime<Utc>),
        placed: &[PlacedStep<'_>],
        hook_plan: Option<&StepHookPlan>,
        deadline: WorkDeadline,
    ) -> Result<WrittenGroup, BrokerError> {
        let mut starting: Vec<(&NewBatchStep, &StepEntry)> = Vec::with_capacity(placed.len());
        let mut refused: Vec<(&NewBatchStep, &RefusedAtStart)> = Vec::new();
        for PlacedStep { step, place } in placed {
            match place {
                BatchPlace::Starts(entry) => starting.push((step, entry)),
                BatchPlace::Refused(refusal) => refused.push((step, refusal)),
            }
        }
        let meta = DurableStepMetadata::for_target(task_name);
        self.insert_task_runs_in(tx, task, now, &starting, deadline)
            .await?;
        self.insert_step_rows_in(tx, (&meta, now), placed, deadline)
            .await?;
        let code_ids = self
            .write_refusals_in(tx, now, &refused, hook_plan, deadline)
            .await?;
        self.count_group_in(tx, count_of(&starting), count_of(&refused), deadline)
            .await?;
        let first_claimable = starting
            .iter()
            .find(|(_, entry)| entry.limit_wait_seq.is_none());
        if let Some((step, _)) = first_claimable {
            let channel = format!("perennial_route_{}", task.route_id);
            let payload = step.task_run_id.to_string();
            let owe = OWE_NOTICE.bind().value(&channel).value(&payload).finish();
            let _owed = query_in(tx, self.log, &owe, deadline).await?;
        }
        Ok(WrittenGroup {
            started: count_of(&starting),
            refused: count_of(&refused),
            owes_notices: first_claimable.is_some() || hook_plan.is_some(),
            record: placed
                .iter()
                .map(|placed| self.record_of(placed, &meta, now, &code_ids))
                .collect(),
        })
    }

    /// Writes the route priorities, the task runs with their feed events and the queue
    /// entries of the steps that start. Runs no statement when none starts.
    async fn insert_task_runs_in(
        &self,
        tx: &mut Transaction<'_>,
        task: &RegisteredStepTask,
        now: DateTime<Utc>,
        starting: &[(&NewBatchStep, &StepEntry)],
        deadline: WorkDeadline,
    ) -> Result<(), BrokerError> {
        if starting.is_empty() {
            return Ok(());
        }
        let run = self.wake_up.location();
        let ids: Vec<Uuid> = starting.iter().map(|(step, _)| step.task_run_id).collect();
        let digests: Vec<Option<Uuid>> = starting.iter().map(|(_, e)| e.limit_key_digest).collect();
        let due: Vec<DateTime<Utc>> = starting.iter().map(|(_, e)| e.due_at).collect();
        let deadlines: Vec<Option<DateTime<Utc>>> =
            starting.iter().map(|(_, e)| e.deadline).collect();
        let priorities: Vec<i16> = starting.iter().map(|(_, e)| e.priority).collect();
        let wait_seqs: Vec<Option<i64>> = starting.iter().map(|(_, e)| e.limit_wait_seq).collect();
        let states: Vec<i16> = starting.iter().map(|(_, e)| e.queue_state()).collect();
        let step_seqs: Vec<i32> = starting.iter().map(|(step, _)| step.step_seq).collect();

        let upsert = UPSERT_PRIORITIES_OF_ROUTE
            .bind()
            .value(&task.route_id)
            .value(&priorities)
            .finish();
        let _priorities: u64 = execute_in(tx, self.log, &upsert, deadline).await?;
        self.insert_run_rows_in(tx, task, now, starting, deadline)
            .await?;
        let attempts = INSERT_ATTEMPTS
            .bind()
            .value(&run.workflow_run_id)
            .value(&run.retention_class_id)
            .value(&now)
            .value(&task.route_id)
            .value(&task.task_name_id)
            .value(&task.run_limit_id)
            .value(&ids)
            .value(&digests)
            .value(&due)
            .value(&wait_seqs)
            .value(&deadlines)
            .value(&priorities)
            .value(&states)
            .value(&step_seqs)
            .finish();
        let _entries: u64 = execute_in(tx, self.log, &attempts, deadline).await?;
        Ok(())
    }

    /// Writes the rows of the task runs of the steps that start, with their feed events.
    async fn insert_run_rows_in(
        &self,
        tx: &mut Transaction<'_>,
        task: &RegisteredStepTask,
        now: DateTime<Utc>,
        starting: &[(&NewBatchStep, &StepEntry)],
        deadline: WorkDeadline,
    ) -> Result<(), BrokerError> {
        let run = self.wake_up.location();
        let ids: Vec<Uuid> = starting.iter().map(|(step, _)| step.task_run_id).collect();
        let step_seqs: Vec<i32> = starting.iter().map(|(step, _)| step.step_seq).collect();
        let inputs: Vec<&[u8]> = starting
            .iter()
            .map(|(step, _)| step.input_of_a_start())
            .collect();
        let digests: Vec<Option<Uuid>> = starting.iter().map(|(_, e)| e.limit_key_digest).collect();
        let run_due: Vec<DateTime<Utc>> = starting.iter().map(|(_, e)| e.run_due_at).collect();
        let deadlines: Vec<Option<DateTime<Utc>>> =
            starting.iter().map(|(_, e)| e.deadline).collect();
        let scopes: Vec<Option<i16>> = starting.iter().map(|(_, e)| e.deadline_scope).collect();
        let priorities: Vec<i16> = starting.iter().map(|(_, e)| e.priority).collect();
        let run_trace_id = self
            .wake_up
            .claimed_run_trace_id("start the steps of a group");
        let runs = INSERT_TASK_RUNS_WITH_FEED
            .bind()
            .value(&run.workflow_run_id)
            .value(&run.retention_class_id)
            .value(&now)
            .value(&task.task_name_id)
            .value(&task.route_id)
            .value(&task.options_id)
            .value(&task.run_limit_id)
            .value(&task.max_attempts)
            .value(&ids)
            .value(&step_seqs)
            .value(&digests)
            .value(&run_due)
            .value(&deadlines)
            .value(&scopes)
            .value(&priorities)
            .value(&inputs)
            .value(&run_trace_id)
            .finish();
        let _groups: u64 = execute_in(tx, self.log, &runs, deadline).await?;
        Ok(())
    }

    /// Writes the step rows of the group: started ones, and failed ones with their ranks.
    async fn insert_step_rows_in(
        &self,
        tx: &mut Transaction<'_>,
        (meta, now): (&DurableStepMetadata, DateTime<Utc>),
        placed: &[PlacedStep<'_>],
        deadline: WorkDeadline,
    ) -> Result<(), BrokerError> {
        let started = DurableStepState::Started.to_db_code();
        let failed = DurableStepState::Failed.to_db_code();
        let step_seqs: Vec<i32> = placed.iter().map(|p| p.step.step_seq).collect();
        let input_digests: Vec<Uuid> = placed.iter().map(|p| p.step.input_digest).collect();
        // A list of lists has no form in `unnest`: each hook list goes as an array text.
        let hooks: Vec<Option<String>> = placed
            .iter()
            .map(|p| p.step.hooks.stored_ids().map(|ids| array_text_of(&ids)))
            .collect();
        let task_run_ids: Vec<Option<Uuid>> = placed
            .iter()
            .map(|p| match &p.place {
                BatchPlace::Starts(_) => Some(p.step.task_run_id),
                BatchPlace::Refused(_) => None,
            })
            .collect();
        let ranks: Vec<Option<i32>> = placed
            .iter()
            .map(|p| match &p.place {
                BatchPlace::Starts(_) => None,
                BatchPlace::Refused(refusal) => Some(refusal.ended_rank),
            })
            .collect();
        let sql = insert_steps_sql(&self.leaves.steps_leaf);
        let run = self.wake_up.location();
        execute_leaf_in(
            tx,
            self.log,
            "durable_batch_insert_steps",
            &sql,
            &[
                ParameterType::Uuid,
                ParameterType::Int2,
                ParameterType::Timestamptz,
                ParameterType::Int4,
                ParameterType::Bytea,
                ParameterType::Int2,
                ParameterType::Int2,
                ParameterType::Int4Array,
                ParameterType::UuidArray,
                ParameterType::UuidArray,
                ParameterType::Int4Array,
                ParameterType::TextArray,
                ParameterType::Int8,
            ],
            &[
                &run.workflow_run_id,
                &run.retention_class_id,
                &now,
                &self.cursor.segment(),
                &meta.encode(),
                &started,
                &failed,
                &step_seqs,
                &task_run_ids,
                &input_digests,
                &ranks,
                &hooks,
                &self.wake_up.claimed_span_id("start the steps of a group"),
            ],
            deadline,
        )
        .await
        .map_err(BrokerError::from)
    }

    /// Writes the outcomes and the change events of the refused steps, and starts their
    /// hooks. Gives the id of each error code. Runs no statement when none is refused.
    async fn write_refusals_in(
        &self,
        tx: &mut Transaction<'_>,
        now: DateTime<Utc>,
        refused: &[(&NewBatchStep, &RefusedAtStart)],
        hook_plan: Option<&StepHookPlan>,
        deadline: WorkDeadline,
    ) -> Result<BTreeMap<&'static str, i32>, BrokerError> {
        let mut code_ids = BTreeMap::new();
        if refused.is_empty() {
            return Ok(code_ids);
        }
        for code in refused
            .iter()
            .map(|(_, refusal)| refusal.code)
            .collect::<BTreeSet<_>>()
        {
            let id = lookup_engine_error_code_id_in(tx, self.log, code, deadline).await?;
            let _new = code_ids.insert(code, id);
        }
        let step_seqs: Vec<i32> = refused.iter().map(|(step, _)| step.step_seq).collect();
        let ids: Vec<i32> = refused
            .iter()
            .map(|(_, refusal)| code_ids[refusal.code])
            .collect();
        let envelopes: Vec<&[u8]> = refused
            .iter()
            .map(|(_, refusal)| refusal.envelope.as_slice())
            .collect();
        self.insert_refused_outcomes_in(tx, now, (&step_seqs, &ids, &envelopes), deadline)
            .await?;
        let kind = DurableStepKind::QueuedTask;
        if step_change_has_own_event(kind, None, DurableStepState::Failed) {
            let changes: Vec<StepStateChange> = step_seqs
                .iter()
                .map(|step_seq| StepStateChange {
                    step_seq: *step_seq,
                    step_kind: kind.to_db_code(),
                    state_after: DurableStepState::Failed.to_db_code(),
                })
                .collect();
            let generation = self
                .wake_up
                .claimed_generation("record a step change event");
            let scope = self
                .leaves
                .step_event_scope_of(self.wake_up.location(), generation);
            record_step_changes_in(tx, self.log, scope, &changes, now, deadline).await?;
        }
        if let Some(plan) = hook_plan {
            let refusals: BTreeMap<i32, RefusedStart<'_>> = refused
                .iter()
                .map(|(step, refusal)| {
                    let start = RefusedStart {
                        input: match &step.input {
                            Ok(input) => RefusedStepInput::Stored(input.as_slice()),
                            Err(_) => RefusedStepInput::NotStored,
                        },
                        error: &refusal.envelope,
                    };
                    (step.step_seq, start)
                })
                .collect();
            let steps = EndedSteps {
                ended: &step_seqs,
                refused: &refusals,
            };
            let _reports = plan
                .start_for_ended_and_refused_in(tx, self.log, steps, now, deadline)
                .await?;
        }
        Ok(code_ids)
    }

    async fn insert_refused_outcomes_in(
        &self,
        tx: &mut Transaction<'_>,
        now: DateTime<Utc>,
        (step_seqs, code_ids, envelopes): (&Vec<i32>, &Vec<i32>, &Vec<&[u8]>),
        deadline: WorkDeadline,
    ) -> Result<(), BrokerError> {
        let sql = format!(
            "INSERT INTO perennial.{} ( \
                 workflow_run_id, recorded_at, signal_seq, step_seq, \
                 error_code_id, outcome_kind, retention_class_id, envelope \
             ) \
             SELECT $1, $3, NULL, u.step_seq, u.error_code_id, 2::smallint, $2, u.envelope \
             FROM unnest($4::int4[], $5::int4[], $6::bytea[]) \
                  AS u(step_seq, error_code_id, envelope) \
             ORDER BY u.step_seq",
            self.leaves.outcomes_leaf
        );
        let run = self.wake_up.location();
        execute_unnamed_in(
            tx,
            self.log,
            "durable_batch_insert_refused_outcomes",
            &sql,
            &[
                ParameterType::Uuid,
                ParameterType::Int2,
                ParameterType::Timestamptz,
                ParameterType::Int4Array,
                ParameterType::Int4Array,
                ParameterType::ByteaArray,
            ],
            &[
                &run.workflow_run_id,
                &run.retention_class_id,
                &now,
                step_seqs,
                code_ids,
                envelopes,
            ],
            deadline,
        )
        .await
        .map_err(BrokerError::from)
    }

    /// Counts the open and the failed steps of the group in the run row.
    async fn count_group_in(
        &self,
        tx: &mut Transaction<'_>,
        started: i32,
        refused: i32,
        deadline: WorkDeadline,
    ) -> Result<(), BrokerError> {
        let sql = format!(
            "UPDATE perennial.{} \
             SET open_steps = open_steps + $3, failed_steps = failed_steps + $4, \
                 next_ended_rank = greatest(next_ended_rank, $5) + $4 \
             WHERE id = $1 AND retention_class_id = $2",
            self.leaves.run_leaf
        );
        let run = self.wake_up.location();
        execute_leaf_in(
            tx,
            self.log,
            "durable_batch_count_steps",
            &sql,
            &[
                ParameterType::Uuid,
                ParameterType::Int2,
                ParameterType::Int4,
                ParameterType::Int4,
                ParameterType::Int4,
            ],
            &[
                &run.workflow_run_id,
                &run.retention_class_id,
                &started,
                &refused,
                &self.next_ended_rank,
            ],
            deadline,
        )
        .await
        .map_err(BrokerError::from)
    }

    /// The rows of a step as a read of the record gives them. Pure.
    fn record_of(
        &self,
        placed: &PlacedStep<'_>,
        meta: &DurableStepMetadata,
        now: DateTime<Utc>,
        code_ids: &BTreeMap<&'static str, i32>,
    ) -> (RecordedStepRow, Option<RecordedStepOutcomeRow>) {
        let step_seq = placed.step.step_seq;
        let (state, task_run_id, ended_at, ended_rank, outcome) = match &placed.place {
            BatchPlace::Starts(_) => {
                let task_run_id = Some(placed.step.task_run_id);
                (DurableStepState::Started, task_run_id, None, None, None)
            }
            BatchPlace::Refused(refusal) => {
                let outcome = RecordedStepOutcomeRow {
                    step_seq,
                    outcome_kind: 2,
                    error_code_id: code_ids.get(refusal.code).copied(),
                    error_code: Some(refusal.code.to_owned()),
                    envelope: Some(refusal.envelope.clone().into()),
                    signal: None,
                };
                let rank = Some(refusal.ended_rank);
                (
                    DurableStepState::Failed,
                    None,
                    Some(now),
                    rank,
                    Some(outcome),
                )
            }
        };
        let row = RecordedStepRow {
            step_seq,
            kind: DurableStepKind::QueuedTask,
            state,
            segment: self.cursor.segment(),
            task_run_id,
            child_workflow_run_id: None,
            input_digest: Some(placed.step.input_digest),
            due_at: None,
            started_at: Some(now),
            ended_at,
            ended_rank,
            wait_member_step_seqs: None,
            remaining_members: None,
            inline_attempt_claimed_at: None,
            inline_attempt_began_at: None,
            inline_attempt_claim_generation: None,
            metadata: Some(meta.clone()),
        };
        (row, outcome)
    }
}

/// `ids` as the text of an SQL array of integers. Pure.
fn array_text_of(ids: &[i32]) -> String {
    let texts: Vec<String> = ids.iter().map(i32::to_string).collect();
    format!("{{{}}}", texts.join(","))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_hook_list_is_the_text_of_an_array() {
        assert_eq!(array_text_of(&[7]), "{7}");
        assert_eq!(array_text_of(&[7, 12]), "{7,12}");
    }
}
