// Scenario MIX-01: claims intake across the two seat kinds the TypeScript scenario port supports.
//
// Python runs `score_claim` on a shared thread seat, in its own shared thread child group. The TypeScript scenario port
// runs no thread seat and only one shared async child group. `score_claim` runs on an isolated seat here, so it stays out
// of the shared async child that `record` and `blocker` occupy: the blocked-loop event kills that child and must
// spare the step of the other seat kind. The run tree still uses both seat kinds (isolated tasks and shared async
// wake-ups, record and blocker).

import {
  Definitions,
  Retry,
  defineDurableFunction,
  defineTask,
  h,
  implement,
  ok,
  type Attempt,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
  type RetryableBuiltInCode,
  type TaskDefinition,
} from "../../../../horsies/src/index.ts";

import * as ledger from "../ledger.ts";
import {
  GATED_BODY_TIMEOUT,
  LOSS_CODES,
  RETENTION,
  RETRY_DELAY,
  WORKFLOW_DEADLINE,
  factsOf,
  type WorkerProfileOptions,
} from "./common.ts";

export const SCAN_GATE = "scan";
export const SCORE_GATE = "score";
export const RECORD_GATE = "record";
export const DOCUMENTS_PER_CLAIM = 3;
export const SCORE_OF_CLAIM = 87;
export const ISOLATED_PROCESSES = 2;
export const SEATS_PER_SHARED_PROCESS = 4;

const BLOCK_RETRY_ON: readonly RetryableBuiltInCode[] = Object.freeze([
  "TASK_BLOCKED_EVENT_LOOP",
  ...LOSS_CODES,
]);

export interface Claim {
  readonly claimId: string;
  readonly holdRecord: boolean;
}

export interface ScanIn {
  readonly claimId: string;
}

export interface Scanned {
  readonly claimId: string;
  readonly documents: number;
}

export interface ScoreIn {
  readonly claimId: string;
}

export interface Scored {
  readonly claimId: string;
  readonly score: number;
}

export interface RecordIn {
  readonly claimId: string;
  readonly scanned: Scanned;
  readonly scored: Scored;
  readonly hold: boolean;
}

export interface Recorded {
  readonly claimId: string;
  readonly documents: number;
  readonly score: number;
}

export interface BlockIn {
  readonly claimId: string;
  readonly seconds: number;
}

export interface Blocked {
  readonly claimId: string;
}

export interface Program {
  readonly definitions: DefinitionsType;
  readonly intake: DurableFunctionDefinition<Claim, Recorded, never>;
  readonly scanDocuments: TaskDefinition<ScanIn, Scanned, never>;
  readonly scoreClaim: TaskDefinition<ScoreIn, Scored, never>;
  readonly record: TaskDefinition<RecordIn, Recorded, never>;
  readonly blocker: TaskDefinition<BlockIn, Blocked, never>;
}

const ScannedSchema = h.object({ claimId: h.string(), documents: h.int() });
const ScoredSchema = h.object({ claimId: h.string(), score: h.int() });

function blockEventLoop(seconds: number): void {
  const signal = new Int32Array(new SharedArrayBuffer(4));

  Atomics.wait(signal, 0, 0, seconds * 1000);
}

let cached: Program | undefined;

export function program(): Program {
  if (cached !== undefined) {
    return cached;
  }

  const scanRetry = Retry.fixed({ maxAttempts: 2, delay: RETRY_DELAY, on: LOSS_CODES });
  const scoreRetry = Retry.fixed({ maxAttempts: 2, delay: RETRY_DELAY, on: LOSS_CODES });
  const recordRetry = Retry.fixed({ maxAttempts: 2, delay: RETRY_DELAY, on: LOSS_CODES });
  const blockRetry = Retry.fixed({ maxAttempts: 2, delay: RETRY_DELAY, on: BLOCK_RETRY_ON });

  const scanDocuments = defineTask({
    name: "mix01_scan_documents",
    input: h.object({ claimId: h.string() }),
    output: ScannedSchema,
    execution: "ISOLATED",
    timeout: GATED_BODY_TIMEOUT,
    retry: scanRetry,
    retention: RETENTION,
  });

  const scoreClaim = defineTask({
    name: "mix01_score_claim",
    input: h.object({ claimId: h.string() }),
    output: ScoredSchema,
    execution: "ISOLATED",
    timeout: GATED_BODY_TIMEOUT,
    retry: scoreRetry,
    retention: RETENTION,
  });

  const record = defineTask({
    name: "mix01_record",
    input: h.object({
      claimId: h.string(),
      scanned: ScannedSchema,
      scored: ScoredSchema,
      hold: h.bool(),
    }),
    output: h.object({ claimId: h.string(), documents: h.int(), score: h.int() }),
    execution: "SHARED_ASYNC",
    timeout: GATED_BODY_TIMEOUT,
    retry: recordRetry,
    retention: RETENTION,
  });

  const blocker = defineTask({
    name: "mix01_blocker",
    input: h.object({ claimId: h.string(), seconds: h.float() }),
    output: h.object({ claimId: h.string() }),
    execution: "SHARED_ASYNC",
    timeout: GATED_BODY_TIMEOUT,
    retry: blockRetry,
    retention: RETENTION,
  });

  const scanBody = implement(scanDocuments, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("scan", value.claimId, facts);
    const closed = await ledger.waitGate(SCAN_GATE);

    if (closed !== undefined) {
      throw new Error(`scan ${value.claimId}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("scan", value.claimId, facts);

    return ok({ claimId: value.claimId, documents: DOCUMENTS_PER_CLAIM });
  });

  const scoreBody = implement(scoreClaim, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("score", value.claimId, facts);
    const closed = await ledger.waitGate(SCORE_GATE);

    if (closed !== undefined) {
      throw new Error(`score ${value.claimId}: the gate ${closed.gate} was never opened`);
    }

    await ledger.applyEffect("score", value.claimId, facts);

    return ok({ claimId: value.claimId, score: SCORE_OF_CLAIM });
  });

  const recordBody = implement(record, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("record", value.claimId, facts);

    if (value.hold) {
      const closed = await ledger.waitGate(RECORD_GATE);

      if (closed !== undefined) {
        throw new Error(`record ${value.claimId}: the gate ${closed.gate} was never opened`);
      }
    }

    await ledger.applyEffect("record", value.claimId, facts);

    return ok({
      claimId: value.claimId,
      documents: value.scanned.documents,
      score: value.scored.score,
    });
  });

  const blockerBody = implement(blocker, async (attempt: Attempt, value) => {
    const facts = factsOf(attempt);

    await ledger.recordStart("block", value.claimId, facts);

    if (attempt.number === 1) {
      blockEventLoop(value.seconds);
    }

    await ledger.applyEffect("block", value.claimId, facts);

    return ok({ claimId: value.claimId });
  });

  const intake = defineDurableFunction({
    name: "mix01_intake",
    version: 1,
    input: h.object({ claimId: h.string(), holdRecord: h.bool() }),
    output: h.object({ claimId: h.string(), documents: h.int(), score: h.int() }),
    execution: "SHARED_ASYNC",
    deadline: WORKFLOW_DEADLINE,
    retention: RETENTION,
  });

  const intakeBody = implement(intake, async (ctx, claim) => {
    const scan = await ctx.startStep(scanDocuments, { claimId: claim.claimId });
    const score = await ctx.startStep(scoreClaim, { claimId: claim.claimId });
    const [scanned, scored] = await ctx.waitAll([scan, score]);

    if (scanned.kind === "NOT_COMPLETED") {
      return scanned;
    }

    if (scanned.kind !== "COMPLETED") {
      throw new Error(`intake ${claim.claimId}: scan ended ${JSON.stringify(scanned)}`);
    }

    if (scored.kind === "NOT_COMPLETED") {
      return scored;
    }

    if (scored.kind !== "COMPLETED") {
      throw new Error(`intake ${claim.claimId}: score ended ${JSON.stringify(scored)}`);
    }

    const recorded = await ctx.runStep(record, {
      claimId: claim.claimId,
      scanned: scanned.value,
      scored: scored.value,
      hold: claim.holdRecord,
    });

    if (recorded.kind === "COMPLETED") {
      return ok(recorded.value);
    }

    if (recorded.kind === "NOT_COMPLETED") {
      return recorded;
    }

    throw new Error(`intake ${claim.claimId}: record ended ${JSON.stringify(recorded)}`);
  });

  cached = {
    definitions: Definitions({
      tasks: [scanBody, scoreBody, recordBody, blockerBody],
      workflows: [intakeBody],
    }),
    intake,
    scanDocuments,
    scoreClaim,
    record,
    blocker,
  };

  return cached;
}

export function workerProfile(_mode: "isolated" | "shared_async"): WorkerProfileOptions {
  return { isolated: ISOLATED_PROCESSES, sharedSeats: SEATS_PER_SHARED_PROCESS };
}

export function workerName(_mode: "isolated" | "shared_async"): string {
  return "mix01";
}
