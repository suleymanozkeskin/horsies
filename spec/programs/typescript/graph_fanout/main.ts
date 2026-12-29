// Caller entry point for graph_fanout: start process_batch, wait up to 60 s, print summary or failure.

import { Definitions, Duration, Perennial, type Database, type EndJoinNotMet, type Reason, type Worker } from "perennial-engine";
import type { WorkflowRunEndReason } from "perennial-engine/sets";

import { exitProcess, printLine, readSetting } from "./clients";
import type { BatchInput } from "./domain";
import { processFileBody, summarizeBody } from "./tasks";
import { processBatch, processBatchBody } from "./workflow";

export const DEFINITIONS = Definitions({
  tasks: [processFileBody, summarizeBody],
  workflows: [processBatchBody],
});

const DATABASE: Database = { url: readSetting("DATABASE_URL") };

export const WORKER: Worker = {
  name: "batch-worker",
  sharedAsync: {
    count: 1,
    seatsPerProcess: 16,
    maxDrainTime: Duration.seconds(30),
  },
  workflows: { wakeUpCrashLimit: 3 },
};

export function buildApp(): Perennial {
  const created = Perennial.create(DEFINITIONS, { database: DATABASE, worker: WORKER });
  if (created.kind !== "OK") {
    return exitProcess(`invalid config: ${JSON.stringify(created.error.problems)}`);
  }
  return created.value;
}

interface ExitOutcome {
  readonly ok: boolean;
  readonly message: string;
}

function refusal(what: string, reason: Reason): ExitOutcome {
  return { ok: false, message: `${what} (${reason.code}, retry=${reason.retry}): ${reason.detail}` };
}

/** Says how a graph run ended with no output. */
function endMessage(reason: WorkflowRunEndReason | EndJoinNotMet): string {
  switch (reason.kind) {
    case "BUILT_IN_FAILURE":
      return `batch failed (${reason.code}): ${reason.detail}`;
    case "CANCELLED":
      return `batch cancelled (${reason.code})`;
    case "DEADLINE_PASSED":
      return `batch deadline passed (${reason.code})`;
    case "FAILED_OUTCOME_RETURNED":
      return `batch failed: the body returned a failed outcome (${reason.code})`;
    case "END_JOIN_NOT_MET":
      return `batch end join not met: ${reason.notCompleted.join(", ")}`;
    default:
      return reason satisfies never;
  }
}

async function runBatch(app: Perennial, input: BatchInput): Promise<ExitOutcome> {
  // The start has no key, so a lost reply is repaired by `app.repeat`, once.
  const first = await app.start(processBatch, input);
  const started = first.kind === "MAYBE_STARTED" ? await app.repeat(first) : first;
  let run;
  switch (started.kind) {
    case "STARTED":
      run = started.run;
      break;
    case "NOT_STARTED":
      return refusal("batch start refused", started.reason);
    case "MAYBE_STARTED":
      return refusal(`batch start not confirmed; run ${started.run.id.toText()} may exist`, started.reason);
    default:
      return started satisfies never;
  }

  const outcome = await app.wait(run, { maxWait: Duration.seconds(60) });
  switch (outcome.kind) {
    case "COMPLETED": {
      const s = outcome.value;
      return {
        ok: true,
        message:
          `batch summary: good=${s.goodFiles} corrupt=${s.corruptFiles} ` +
          `unfinished=${s.unfinishedFiles} totalBytes=${s.totalBytes}`,
      };
    }
    case "NOT_COMPLETED":
      return { ok: false, message: endMessage(outcome.reason) };
    case "STILL_OPEN":
      return { ok: false, message: `wait timed out after 60s: run ${run.id.toText()} is ${outcome.state}` };
    case "NOT_READ":
      return refusal("batch wait refused", outcome.reason);
    default:
      return outcome satisfies never;
  }
}

export async function main(fileNames: readonly string[]): Promise<void> {
  const app = buildApp();
  let outcome: ExitOutcome;
  try {
    outcome = await runBatch(app, { fileNames });
  } finally {
    await app.close();
  }
  if (outcome.ok) {
    printLine(outcome.message);
    return;
  }
  exitProcess(outcome.message);
}
