// Operator repair tool: inspect quarantined runs of one workflow name (all versions), unblock or migrate.

import {
  Definitions,
  Duration,
  DurableRunRef,
  Perennial,
  Retention,
  RunFilter,
  type Database,
  type PageCursor,
  type Reason,
  type RunSummary,
  defineTask,
  h,
} from "perennial-engine";

import { exitProcess, printLine, readSetting } from "./clients";
import {
  MAX_RUNS_TO_READ,
  MOVE_VERSION_OPERATOR_REASON,
  TARGET_WORKFLOW_VERSION,
  UNBLOCK_OPERATOR_REASON,
  type RunActionRecord,
} from "./domain";
import { moveRunToVersion, unblockRun } from "./repair";

// The notice that the worker sends after a repair. This tool runs no body, so it lists the definition alone: an app with no
// `worker` takes a definition in place of its implementation.
const RepairNotice = defineTask({
  name: "operator_repair_notice",
  input: h.string(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retention: Retention.days(7),
});

const DEFINITIONS = Definitions({ tasks: [RepairNotice] });
const DATABASE: Database = { url: readSetting("DATABASE_URL") };

export function buildOperatorApp(): Perennial {
  const created = Perennial.create(DEFINITIONS, { database: DATABASE });
  if (created.kind !== "OK") {
    return exitProcess(`invalid operator config: ${JSON.stringify(created.error.problems)}`);
  }
  return created.value;
}

type ListOutcome =
  | { readonly ok: true; readonly runs: readonly RunSummary[] }
  | { readonly ok: false; readonly message: string };

function refusal(what: string, reason: Reason): string {
  return `${what} (${reason.code}, retry=${reason.retry}): ${reason.detail}`;
}

async function listQuarantinedForWorkflow(app: Perennial, workflowName: string): Promise<ListOutcome> {
  const snapshot = await app.ops.databaseTime();
  switch (snapshot.kind) {
    case "FOUND":
      break;
    case "NOT_READ":
      return { ok: false, message: refusal("failed to read database time", snapshot.reason) };
    default:
      return snapshot satisfies never;
  }

  // `before` fixes the list at one moment, so the pages do not shift while the tool reads them.
  const filter = RunFilter.quarantinedWorkflowRuns({ workflow: workflowName, before: snapshot.value });
  const matched: RunSummary[] = [];
  let cursor: PageCursor | undefined = undefined;

  while (matched.length < MAX_RUNS_TO_READ) {
    const page = await app.ops.listRuns(filter, { pageSize: MAX_RUNS_TO_READ, after: cursor });
    switch (page.kind) {
      case "FOUND":
        matched.push(...page.value.items.slice(0, MAX_RUNS_TO_READ - matched.length));
        cursor = page.value.nextPage;
        break;
      case "NOT_READ":
        return { ok: false, message: refusal("failed to list quarantined runs", page.reason) };
      default:
        return page satisfies never;
    }
    if (cursor === undefined) {
      break;
    }
  }

  return { ok: true, runs: matched };
}

async function repairWorkflowRuns(app: Perennial, workflowName: string): Promise<string | null> {
  const listed = await listQuarantinedForWorkflow(app, workflowName);
  if (!listed.ok) {
    return listed.message;
  }

  const actions: RunActionRecord[] = [];

  for (const summary of listed.runs) {
    const rawId = summary.runId.toText();
    if (summary.kind === "TASK") {
      printLine(`run=${rawId} state=${summary.state.kind} skipped: not a workflow run`);
      actions.push({ runId: rawId, action: "left alone (not a workflow run id)" });
      continue;
    }
    const state = summary.state;
    if (state.kind !== "QUARANTINED" && state.kind !== "QUARANTINED_WHILE_PAUSED") {
      printLine(`run=${rawId} state=${state.kind} quarantine=none (leaving alone)`);
      actions.push({ runId: rawId, action: "left alone (no active quarantine)" });
      continue;
    }
    const quarantine = state.quarantine;

    printLine(`run=${rawId} state=${state.kind} quarantineId=${quarantine.id.toText()} reason=${quarantine.reason}`);

    // Both repairs concern a durable function: only its body raises, and only it replays a step input. The row names
    // the form of its run, so a graph run is left alone.
    if (summary.form === "GRAPH") {
      printLine(`leaving run ${rawId} alone (a graph run)`);
      actions.push({ runId: rawId, action: "left alone (a graph run)" });
      continue;
    }
    const ref = DurableRunRef.ofId(summary.runId);
    let action: string;
    switch (quarantine.reason) {
      case "WORKFLOW_CODE_RAISED":
        action = await unblockRun(app, ref, quarantine.id, UNBLOCK_OPERATOR_REASON);
        break;
      case "STEP_INPUT_CHANGED":
        action = await moveRunToVersion(app, ref, TARGET_WORKFLOW_VERSION, MOVE_VERSION_OPERATOR_REASON);
        break;
      case "JOURNAL_MISMATCH":
      case "WAKE_UP_CRASH_LIMIT_REACHED":
      case "STEP_NOT_IN_DEFINITIONS":
      case "SENT_RUN_NOT_IN_DEFINITIONS":
      case "OBSERVED_RUN_NOT_IN_DEFINITIONS":
      case "SEGMENT_FULL":
      case "RECORD_UNREADABLE":
      case "GRAPH_BUILD_REFUSED":
      case "WAKE_UP_END_NOT_RECORDED":
      case "END_HOOK_TARGET_NOT_IN_DEFINITIONS":
      case "NEW_SEGMENT_VERSION_NOT_REGISTERED":
      case "DURABLE_SUSPEND_SWALLOWED":
      case "STEP_START_DEPLOYMENT_PROBLEM":
      case "DATABASE_STATEMENT_REFUSED":
      case "NEW_SEGMENT_DROPS_BUFFERED_SIGNAL":
      case "NEW_SEGMENT_CHANGES_RUN_LIMIT":
      case "RETURN_TYPE_MISMATCH":
      case "RETURN_NOT_A_TASK_RESULT":
      case "RETURN_VALUE_NOT_STORABLE":
      case "RETURN_TEXT_NOT_JSON":
      case "RESULT_DOES_NOT_READ_BACK":
      case "RESULT_REFUSED_BY_VALUE_CODEC":
        printLine(`leaving run ${rawId} alone (reason=${quarantine.reason})`);
        action = `left alone (reason=${quarantine.reason})`;
        break;
      default:
        return quarantine.reason satisfies never;
    }

    actions.push({ runId: rawId, action });
  }

  for (const record of actions) {
    printLine(`${record.runId}: ${record.action}`);
  }

  return null;
}

export async function main(workflowName: string): Promise<void> {
  const app = buildOperatorApp();
  let errorMessage: string | null;
  try {
    errorMessage = await repairWorkflowRuns(app, workflowName);
  } finally {
    await app.close();
  }
  if (errorMessage !== null) {
    exitProcess(errorMessage);
  }
}
