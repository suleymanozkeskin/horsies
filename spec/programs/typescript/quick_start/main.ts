// Entry point for quick_start: create the app, send send_welcome_email once, wait up to 10 s, print outcome.

import { Definitions, Duration, Perennial, type Database, type Reason, type Worker } from "perennial-engine";
import type { TaskRunEndReason } from "perennial-engine/sets";

import { exitProcess, printLine, readSetting } from "./clients";
import type { WelcomeEmailInput } from "./domain";
import { sendWelcomeEmail, sendWelcomeEmailBody } from "./tasks";

export const DEFINITIONS = Definitions({
  tasks: [sendWelcomeEmailBody],
});

const DATABASE: Database = { url: readSetting("DATABASE_URL") };

export const WORKER: Worker = {
  name: "quick-start-worker",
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
      return `task failed (${reason.code}): ${reason.detail}`;
    case "CANCELLED":
      return `task cancelled (${reason.code})`;
    case "DEADLINE_PASSED":
      return `task deadline passed (${reason.code})`;
    case "FAILED_OUTCOME_RETURNED":
      return `task failed: the body returned a failed outcome (${reason.code})`;
    default:
      return reason satisfies never;
  }
}

async function sendAndWait(app: Perennial, input: WelcomeEmailInput): Promise<ExitOutcome> {
  const sent = await app.send(sendWelcomeEmail, input);
  let run;
  switch (sent.kind) {
    case "SENT":
      run = sent.run;
      break;
    case "NOT_SENT":
      return refusal("send refused", sent.reason);
    case "MAYBE_SENT":
      // The send has no key, so only `app.repeat` could repair it; this program reports it.
      return refusal(`send reply lost; run ${sent.run.id.toText()} may exist`, sent.reason);
    default:
      return sent satisfies never;
  }

  const result = await app.wait(run, { maxWait: Duration.seconds(10) });
  switch (result.kind) {
    case "COMPLETED":
      return { ok: true, message: `welcome email sent: messageId=${result.value.messageId}` };
    case "NOT_COMPLETED":
      return { ok: false, message: endMessage(result.reason) };
    case "STILL_OPEN":
      return { ok: false, message: `wait timed out after 10s; run ${run.id.toText()} is ${result.state}` };
    case "NOT_READ":
      return refusal("wait refused", result.reason);
    default:
      return result satisfies never;
  }
}

export async function main(input: WelcomeEmailInput): Promise<void> {
  const app = buildApp();
  let outcome: ExitOutcome;
  try {
    outcome = await sendAndWait(app, input);
  } finally {
    await app.close();
  }
  if (outcome.ok) {
    printLine(outcome.message);
    return;
  }
  exitProcess(outcome.message);
}
