// The writes that a worker makes under a claim, made by a scenario with claim facts that it read before.
//
// A worker that lost its claim (it froze and another worker replaced it) can still send such a write. When it runs again
// its own liveness ends it within about 100 ms, so a scenario cannot rely on a late write of the worker itself. Each
// function here calls the SQL function that the worker calls for the same write, with every value that the worker sends:
//
// - `endAttempt`: the end of a queued attempt (`core/store/src/broker/terminalization.rs`). Its claim fence is in the function.
// - `endWakeUp`: the end of a wake-up (`core/durable/src/durable/wake_up.rs`). Its claim fence is in the function.
// - `releaseAttempt`: the release of a claim that reached no child process (`core/store/src/broker/claims.rs`). Its claim fence
//   is in the function. A worker sends it for each claim that it holds at its stop, and for a claim that it held for more
//   than 180 s (`MAX_CLAIM_RENEW_AGE_MICROS` of core/model/src/core/defaults.rs).
//
// The begin of an attempt is not here: it is a statement of the core, not an SQL function, so only a worker can send it.
// - `endInlineAttempt`: the end of an inline step attempt. The worker checks the claim of its wake-up first, in the same
//   transaction (`core/durable/src/durable/inline_step.rs`; `claim_fence_tests.rs` beside it observes that check).
//   Here the second guard answers: recovery recorded an end of this attempt already.

import assert from "node:assert/strict";

import { Client } from "pg";

import { taskRunIdToUuid, workflowRunIdToUuid } from "../../../perennial/src/engine/ids.ts";

import type { AnyTaskRunRef, AnyWorkflowRunRef } from "./invariants.ts";

const BODY_ENDED = 19;
/** `SeatEndCode::BodyEnded`: the body of the attempt returned. */

const SUSPENDED = 1;
/** `SeatEndCode::Suspended`: the wake-up ended because the run waits. */

const CLAIM_STATES = { 2: "CLAIMED", 3: "BEGUN" } as const;
/** The state of a queue row that a worker holds: claimed and not begun, or begun. */

export type ClaimState = (typeof CLAIM_STATES)[keyof typeof CLAIM_STATES];

/** The answers of Perennial to a write under a claim. LOST_CLAIM: another claim holds the row, and the write changed
 * nothing. */
const WRITE_ANSWERS = [
  "APPLIED",
  "ALREADY_APPLIED",
  "RELEASED",
  "STOP_REQUESTED",
  "SUSPENDED",
  "LOST_CLAIM",
  "SOURCE_STATE_CONFLICT",
  "TASK_ABSENT",
  "WAKE_UP_ABSENT",
  "RUN_ABSENT",
  "ALREADY_ENDED",
  "QUARANTINED",
  "DEFECT",
] as const;

export type WriteAnswer = (typeof WRITE_ANSWERS)[number];

/** The claim of a queued attempt: the facts that its worker sends with each write of the attempt. */
export interface AttemptClaim {
  readonly taskRunId: string;
  readonly retentionClassId: number;
  readonly state: ClaimState;
  readonly workerId: number;
  readonly claimGeneration: string;
  readonly attempt: number;
}

/** An inline step attempt that runs now: the facts that its worker sends with the end of the attempt. The two times are
 * the text of the database, because a `Date` holds no microseconds. */
export interface InlineAttempt {
  readonly taskRunId: string;
  readonly workflowRunId: string;
  readonly retentionClassId: number;
  readonly taskNameId: number;
  readonly workerId: number;
  readonly claimGeneration: string;
  readonly attempt: number;
  readonly claimedAt: string;
  readonly beganAt: string;
}

/** The claim of a begun wake-up: the facts that its worker sends with the end of the wake-up. */
export interface WakeUpClaim {
  readonly workflowRunId: string;
  readonly retentionClassId: number;
  readonly workerId: number;
  readonly claimGeneration: string;
}

/** The claim that holds the attempt of `run` now; a run whose attempt no worker holds fails. */
export async function attemptClaim(url: string, run: AnyTaskRunRef): Promise<AttemptClaim> {
  const claim = await findAttemptClaim(url, run);

  if (claim === undefined) {
    throw new Error(`no worker holds the attempt of ${run.id.toText()}`);
  }

  return claim;
}

/** The claim that holds the attempt of `run` now, or `undefined` while no worker holds it. */
export async function findAttemptClaim(url: string, run: AnyTaskRunRef): Promise<AttemptClaim | undefined> {
  const taskRunId = taskRunIdToUuid(run.id);

  const [row] = await rowsOf<{
    readonly retention_class_id: number;
    readonly state: keyof typeof CLAIM_STATES;
    readonly worker_id: number;
    readonly claim_generation: string;
    readonly attempt: number;
  }>(
    url,
    "SELECT retention_class_id, state, worker_id, claim_generation::text AS claim_generation, attempt"
      + " FROM perennial.perennial_attempt_queue WHERE task_run_id = $1::uuid AND state IN (2, 3)",
    [taskRunId],
  );

  return row === undefined
    ? undefined
    : {
        taskRunId,
        retentionClassId: row.retention_class_id,
        state: CLAIM_STATES[row.state],
        workerId: row.worker_id,
        claimGeneration: row.claim_generation,
        attempt: row.attempt,
      };
}

/** The claim that holds the begun wake-up of `run` now. */
export async function wakeUpClaim(url: string, run: AnyWorkflowRunRef): Promise<WakeUpClaim> {
  const workflowRunId = workflowRunIdToUuid(run.id);

  const row = await oneRow<{
    readonly retention_class_id: number;
    readonly worker_id: number;
    readonly claim_generation: string;
  }>(
    url,
    "SELECT r.retention_class_id, q.worker_id, q.claim_generation::text AS claim_generation"
      + " FROM perennial.perennial_wake_up_queue q JOIN perennial.perennial_workflow_runs r ON r.id = q.workflow_run_id"
      + " WHERE q.workflow_run_id = $1::uuid AND q.state = 2 AND r.wake_up_state = 2",
    [workflowRunId],
    `the claim of the wake-up of ${run.id.toText()}`,
  );

  return {
    workflowRunId,
    retentionClassId: row.retention_class_id,
    workerId: row.worker_id,
    claimGeneration: row.claim_generation,
  };
}

/** Attempt `attempt` of the inline step that the wake-up of `wakeUp` runs now. */
export async function inlineAttempt(url: string, wakeUp: WakeUpClaim, attempt: number): Promise<InlineAttempt> {
  const row = await oneRow<{
    readonly task_run_id: string;
    readonly task_name_id: number;
    readonly claimed_at: string;
    readonly began_at: string;
  }>(
    url,
    "SELECT s.task_run_id, t.task_name_id, s.inline_attempt_claimed_at::text AS claimed_at,"
      + " s.inline_attempt_began_at::text AS began_at"
      + " FROM perennial.perennial_workflow_run_steps s JOIN perennial.perennial_task_runs t ON t.id = s.task_run_id"
      + " WHERE s.workflow_run_id = $1::uuid AND s.inline_attempt_claim_generation = $2::bigint",
    [wakeUp.workflowRunId, wakeUp.claimGeneration],
    `the inline step that wake-up ${wakeUp.claimGeneration} of ${wakeUp.workflowRunId} runs`,
  );

  return {
    taskRunId: row.task_run_id,
    workflowRunId: wakeUp.workflowRunId,
    retentionClassId: wakeUp.retentionClassId,
    taskNameId: row.task_name_id,
    workerId: wakeUp.workerId,
    claimGeneration: wakeUp.claimGeneration,
    attempt,
    claimedAt: row.claimed_at,
    beganAt: row.began_at,
  };
}

const END_OF_ATTEMPT =
  "SELECT write_status AS answer FROM perennial.perennial_end_task_run_batch(p_task_run_ids => ARRAY[$1::uuid],"
  + " p_retention_class_ids => ARRAY[$2::smallint], p_ended_bys => ARRAY[1::smallint],"
  + " p_outcomes => ARRAY[1::smallint], p_worker_ids => ARRAY[$3::integer],"
  + " p_claim_generations => ARRAY[$4::bigint], p_attempts => ARRAY[$5::smallint],"
  + " p_ended_hows => ARRAY[$6::smallint]";

/** The end of a queued attempt whose body returned with success, sent under `claim`. */
export async function endAttempt(url: string, claim: AttemptClaim): Promise<WriteAnswer> {
  return await answerOf(url, `${END_OF_ATTEMPT})`, [
    claim.taskRunId,
    claim.retentionClassId,
    claim.workerId,
    claim.claimGeneration,
    claim.attempt,
    BODY_ENDED,
  ]);
}

/** The end of an inline step attempt whose body returned with success, sent with the facts of `attempt`. */
export async function endInlineAttempt(url: string, attempt: InlineAttempt): Promise<WriteAnswer> {
  return await answerOf(
    url,
    `${END_OF_ATTEMPT}, p_lookup_key_digests => ARRAY[false], p_direct_invocations => ARRAY[2::smallint],`
      + " p_direct_claimed_ats => ARRAY[$7::timestamptz], p_direct_began_ats => ARRAY[$8::timestamptz],"
      + " p_direct_task_name_ids => ARRAY[$9::integer], p_direct_workflow_run_ids => ARRAY[$10::uuid])",
    [
      attempt.taskRunId,
      attempt.retentionClassId,
      attempt.workerId,
      attempt.claimGeneration,
      attempt.attempt,
      BODY_ENDED,
      attempt.claimedAt,
      attempt.beganAt,
      attempt.taskNameId,
      attempt.workflowRunId,
    ],
  );
}

/** The end of a wake-up whose run waits, sent under `claim`. */
export async function endWakeUp(url: string, claim: WakeUpClaim): Promise<WriteAnswer> {
  return await answerOf(
    url,
    "SELECT perennial.perennial_release_wake_up($1::uuid, $2::smallint, $3::integer, $4::bigint, $5::smallint) AS answer",
    [claim.workflowRunId, claim.retentionClassId, claim.workerId, claim.claimGeneration, SUSPENDED],
  );
}

/** A queue row as one read of it gives it. The times are the text of the database, because a `Date` holds no
 * microseconds. */
export interface QueueRow {
  readonly state: number;
  readonly workerId: number | null;
  readonly claimGeneration: string;
  readonly claimedAt: string | null;
  readonly begunAt: string | null;
  readonly dueAt: string | null;
  readonly attempt: number;
  readonly claims: number;
}

/** The answer of a release, and the queue row before and after it. */
export interface SeenRelease {
  readonly answer: WriteAnswer;
  readonly before: QueueRow;
  readonly after: QueueRow;
}

/** The SQL function with which a worker gives back a claim that reached no child process. A core that has no
 * `perennial_release_unreached_attempt` uses `perennial_release_attempt`. */
export async function releaseFunction(url: string): Promise<"perennial_release_unreached_attempt" | "perennial_release_attempt"> {
  const { has_newer: hasNewer } = await oneRow<{ readonly has_newer: boolean }>(
    url,
    "SELECT to_regproc('perennial.perennial_release_unreached_attempt') IS NOT NULL AS has_newer",
    [],
    "the release function",
  );

  return hasNewer ? "perennial_release_unreached_attempt" : "perennial_release_attempt";
}

/** The release of a claim that reached no child process, with no delay, sent under `claim`. One transaction holds the
 * queue row from the first read to the second one, so no other write comes between them. */
export async function releaseAttempt(url: string, claim: AttemptClaim): Promise<SeenRelease> {
  const sqlFunction = await releaseFunction(url);
  const client = new Client({ connectionString: url });

  await client.connect();

  try {
    await client.query("BEGIN");
    const before = await heldQueueRow(client, claim.taskRunId);

    const answered = await client.query<{ readonly answer: string }>(
      `SELECT perennial.${sqlFunction}($1::uuid, $2::integer, $3::bigint, NULL) AS answer`,
      [claim.taskRunId, claim.workerId, claim.claimGeneration],
    );

    const after = await heldQueueRow(client, claim.taskRunId);

    await client.query("COMMIT");

    return { answer: writeAnswer(answered.rows[0]?.answer), before, after };
  } finally {
    await client.end();
  }
}

/** The queue row of `taskRunId`, locked until the transaction of `client` ends. */
async function heldQueueRow(client: Client, taskRunId: string): Promise<QueueRow> {
  const found = await client.query<QueueRow>(
    'SELECT state, worker_id AS "workerId", claim_generation::text AS "claimGeneration", claimed_at::text AS "claimedAt",'
      + ' begun_at::text AS "begunAt", due_at::text AS "dueAt", attempt, claims'
      + " FROM perennial.perennial_attempt_queue WHERE task_run_id = $1::uuid FOR UPDATE",
    [taskRunId],
  );

  const [row] = found.rows;

  if (row === undefined) {
    throw new Error(`the queue holds no row of ${taskRunId}`);
  }

  return row;
}

function writeAnswer(answer: string | undefined): WriteAnswer {
  const known = WRITE_ANSWERS.find((candidate) => candidate === answer);

  if (known === undefined) {
    throw new Error(`the write answered ${JSON.stringify(answer)}, which this scenario does not know`);
  }

  return known;
}

async function answerOf(url: string, statement: string, values: readonly unknown[]): Promise<WriteAnswer> {
  const { answer } = await oneRow<{ readonly answer: string }>(url, statement, values, "the answer of the write");

  return writeAnswer(answer);
}

async function oneRow<Row extends object>(
  url: string,
  statement: string,
  values: readonly unknown[],
  what: string,
): Promise<Row> {
  const rows = await rowsOf<Row>(url, statement, values);
  const [row] = rows;

  assert.equal(rows.length, 1, `${what}: ${String(rows.length)} rows, expected 1`);

  if (row === undefined) {
    throw new Error(`${what}: no row`);
  }

  return row;
}

/** The rows of `statement`; each caller names the columns and their types beside its statement. */
async function rowsOf<Row extends object>(url: string, statement: string, values: readonly unknown[]): Promise<Row[]> {
  const client = new Client({ connectionString: url });

  await client.connect();

  try {
    return (await client.query<Row>(statement, [...values])).rows;
  } finally {
    await client.end();
  }
}
