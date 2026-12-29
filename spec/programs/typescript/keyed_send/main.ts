// Keyed send, single lost-reply repair, and bounded 30 s wait for generate_report.

import { Definitions, Duration, Perennial, Once, type Database, type Reason, type Worker } from "perennial-engine";
import type { TaskRunEndReason } from "perennial-engine/sets";

import { exitProcess, printLine, readSetting } from "./clients";
import type { ReportInput } from "./domain";
import { generateReport, generateReportBody } from "./tasks";

export const DEFINITIONS = Definitions({
  tasks: [generateReportBody],
});

const DATABASE: Database = { url: readSetting("DATABASE_URL") };

export const WORKER: Worker = {
  name: "keyed-send-worker",
  sharedAsync: {
    count: 1,
    seatsPerProcess: 8,
    maxDrainTime: Duration.seconds(30),
  },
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

/** Says how a task run ended with no output. */
function endMessage(reason: TaskRunEndReason): string {
  switch (reason.kind) {
    case "BUILT_IN_FAILURE":
      return `report failed (${reason.code}): ${reason.detail}`;
    case "CANCELLED":
      return `report cancelled (${reason.code})`;
    case "DEADLINE_PASSED":
      return `report deadline passed (${reason.code})`;
    case "FAILED_OUTCOME_RETURNED":
      return `report failed: the body returned a failed outcome (${reason.code})`;
    default:
      return reason satisfies never;
  }
}

/** One keyed send. The key is the same in every call, so the same call again is safe after a lost reply. */
function sendReport(app: Perennial, input: ReportInput) {
  const key = Once(`report-${input.reportId}`, { keep: Duration.days(1) });
  return app.sendKeyed(generateReport, input, { key });
}

async function sendReportAndWait(app: Perennial, input: ReportInput): Promise<ExitOutcome> {
  let sent = await sendReport(app, input);
  // A lost reply is repaired once, by the same call again. Its result is matched like the first one.
  if (sent.kind === "MAYBE_KEYED_SENT") {
    sent = await sendReport(app, input);
  }

  let run;
  switch (sent.kind) {
    case "SENT":
      run = sent.run;
      break;
    case "ALREADY_SENT":
      printLine(`replayed existing report run: ${sent.run.id.toText()}`);
      run = sent.run;
      break;
    case "KEY_CONFLICT":
      return { ok: false, message: `key conflict: report-${input.reportId} already names run ${sent.run.id.toText()}` };
    case "NOT_SENT":
      return refusal("send refused", sent.reason);
    case "MAYBE_KEYED_SENT":
      return refusal(`send reply lost again; run ${sent.run.id.toText()} may exist`, sent.reason);
    default:
      return sent satisfies never;
  }

  const outcome = await app.wait(run, { maxWait: Duration.seconds(30) });
  switch (outcome.kind) {
    case "COMPLETED":
      return { ok: true, message: `report ready: ${outcome.value.downloadUrl}` };
    case "SOURCE_UNAVAILABLE":
      return { ok: false, message: `report failed: source unavailable (code=${outcome.code})` };
    case "NOT_COMPLETED":
      return { ok: false, message: endMessage(outcome.reason) };
    case "STILL_OPEN":
      return { ok: false, message: `wait timed out after 30s: run ${run.id.toText()} is ${outcome.state}` };
    case "NOT_READ":
      return refusal("wait refused", outcome.reason);
    default:
      return outcome satisfies never;
  }
}

export async function main(input: ReportInput): Promise<void> {
  const app = buildApp();
  let outcome: ExitOutcome;
  try {
    outcome = await sendReportAndWait(app, input);
  } finally {
    await app.close();
  }
  if (outcome.ok) {
    printLine(outcome.message);
    return;
  }
  exitProcess(outcome.message);
}
