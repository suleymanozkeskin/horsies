import {
  Definitions,
  Duration,
  Perennial,
  Once,
  PROCESS_LOSS_CODES,
  Queue,
  Retention,
  Retry,
  RunDeadline,
  RunLimit,
  WorkflowRunId,
  check,
  defineDurableFunction,
  defineError,
  defineTask,
  err,
  h,
  implement,
  ok,
} from "perennial-engine";
import type {
  CallerConnection,
  KeyedStartItem,
  PageCursor,
  Reason,
  TaskResult,
  TaskRunState,
  WorkflowResult,
  WorkflowRunState,
  RunRefOf,
} from "perennial-engine";
import type { KeyedBatchStartOutcome, StepEndReason, WorkflowRunEndReason } from "perennial-engine/sets";
import type { AdAnalyticsClient } from "./clients.js";

/** The state of a run as text: its state code (the kind of a paused or ended run), and the end of an ended run. */
function stateText(status: TaskRunState | WorkflowRunState): string {
  switch (status.kind) {
    case "OPEN":
    case "QUARANTINED":
      return status.code;
    case "PAUSED":
    case "QUARANTINED_WHILE_PAUSED":
      return status.kind;
    case "ENDED":
      return `ENDED (${status.end})`;
    default:
      return status satisfies never;
  }
}
import {
  assertNever,
  campaignIdempotencyKey,
  chunkArray,
  validateCampaignBatch,
  type CampaignReportRequest,
  type DeferredBatchOutcome,
  type LimitDashboardOutcome,
  type LimitEntryView,
  type ReportWaitOutcome,
  type StartBatchOutcome,
} from "./domain.js";

const MAX_ENGINE_BATCH_SIZE = 1_000;
// A keyed batch whose reply was lost is called again with the same keys; the keys make that safe.
const SAME_CALL_ATTEMPTS = 3;

export const reportQueue = Queue("ad_reports", { priority: 40 });

export const advertiserReportLimit = RunLimit("advertiser_open_reports", {
  initialMaxOpen: 3,
  whenFull: "WAIT",
});

export const CampaignNotFound = defineError(
  "CAMPAIGN_NOT_FOUND",
  h.object({ campaignId: h.string() }),
);

export const AnalyticsUnavailable = defineError(
  "ANALYTICS_UNAVAILABLE",
  h.object({ detail: h.string() }),
);

type CampaignError = h.infer<typeof CampaignNotFound> | h.infer<typeof AnalyticsUnavailable>;

const campaignInputSchema = h.object({
  batchId: h.string(),
  campaignId: h.string(),
  advertiserId: h.string(),
  windowDays: h.int(),
});

const campaignReportSchema = h.object({
  campaignId: h.string(),
  advertiserId: h.string(),
  impressions: h.int(),
  spendCents: h.int(),
  reportUrl: h.string(),
});
type CampaignReport = h.infer<typeof campaignReportSchema>;

const analyticsRetry = Retry.exponential({
  maxAttempts: 5,
  base: Duration.seconds(5),
  maxDelay: Duration.minutes(2),
  jitterPct: 20,
  on: [AnalyticsUnavailable, "TASK_TIMEOUT", ...PROCESS_LOSS_CODES],
});

export const buildCampaignReportTask = defineTask({
  name: "build_campaign_report",
  input: campaignInputSchema,
  output: campaignReportSchema,
  errors: [CampaignNotFound, AnalyticsUnavailable],
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(15),
  timeout: Duration.minutes(2),
  queue: reportQueue,
  retry: analyticsRetry,
  retention: Retention.days(30),
});

export const campaignReportWorkflow = defineDurableFunction({
  name: "campaign_report",
  version: 1,
  input: campaignInputSchema,
  output: campaignReportSchema,
  errors: [CampaignNotFound, AnalyticsUnavailable],
  execution: "SHARED_ASYNC",
  // Bounds how long a run may wait for an advertiser run-limit place and finish.
  deadline: RunDeadline.after(Duration.hours(4)),
  queue: reportQueue,
  retention: Retention.days(30),
  runLimit: advertiserReportLimit.perKey({ field: "advertiserId" }),
  otherTargets: [buildCampaignReportTask],
});

type CampaignRun = RunRefOf<typeof campaignReportWorkflow>;

/** The text of a step or run end that gave no value and no declared error. */
function describeStepEnd(reason: StepEndReason | WorkflowRunEndReason): string {
  switch (reason.kind) {
    case "BUILT_IN_FAILURE":
      return `${reason.code}: ${reason.detail}`;
    case "CANCELLED":
      return `CANCELLED:${reason.code}`;
    case "DEADLINE_PASSED":
      return `DEADLINE_PASSED:${reason.code}`;
    case "FAILED_OUTCOME_RETURNED":
      return `FAILED_OUTCOME_RETURNED:${reason.code}`;
    default:
      return reason satisfies never;
  }
}

export function buildCampaignDefinitions(analytics: AdAnalyticsClient): Definitions {
  const taskImpl = implement(
    buildCampaignReportTask,
    async (attempt, input): Promise<TaskResult<CampaignReport, CampaignError>> => {
      const res = await analytics.generateCampaignReport(
        input.campaignId,
        input.advertiserId,
        input.windowDays,
        attempt.operationKey,
      );
      switch (res.kind) {
        case "READY":
          return ok(res.report);
        case "CAMPAIGN_NOT_FOUND":
          return err(CampaignNotFound({ campaignId: res.campaignId }));
        case "ANALYTICS_UNAVAILABLE":
          return err(AnalyticsUnavailable({ detail: res.detail }));
        default:
          return assertNever(res);
      }
    },
  );

  const workflowImpl = implement(
    campaignReportWorkflow,
    async (ctx, input): Promise<WorkflowResult<CampaignReport, CampaignError>> => {
      const step = await ctx.runStep(buildCampaignReportTask, input);
      switch (step.kind) {
        case "COMPLETED":
          return ok(step.value);
        case "CAMPAIGN_NOT_FOUND":
          return err(CampaignNotFound({ campaignId: step.campaignId }));
        case "ANALYTICS_UNAVAILABLE":
          return err(AnalyticsUnavailable({ detail: step.detail }));
        case "NOT_COMPLETED":
          return err(AnalyticsUnavailable({ detail: describeStepEnd(step.reason) }));
        default:
          return assertNever(step);
      }
    },
  );

  return Definitions({
    tasks: [taskImpl],
    workflows: [workflowImpl],
  });
}

export function createCampaignApp(databaseUrl: string, analytics: AdAnalyticsClient): Perennial {
  const defs = buildCampaignDefinitions(analytics);
  const checked = check(defs);
  if (checked.kind !== "OK") {
    throw new Error(`Invalid campaign config: ${checked.error.problems[0].code}`);
  }

  const created = Perennial.create(defs, {
    database: { url: databaseUrl },
    worker: {
      name: "ad-campaign-worker",
      sharedAsync: { count: 4, seatsPerProcess: 16, maxDrainTime: Duration.seconds(30) },
      workflows: { wakeUpCrashLimit: 3 },
    },
  });
  if (created.kind !== "OK") {
    throw new Error(`Invalid worker config: ${created.error.problems[0].code}`);
  }
  return created.value;
}

function formatReason(reason: Reason): string {
  return `${reason.kind}:${reason.code} (${reason.retry}) - ${reason.detail}`;
}

function toBatchItems(
  requests: readonly CampaignReportRequest[],
): readonly KeyedStartItem<CampaignReportRequest>[] {
  return requests.map((req) => ({
    input: req,
    key: Once(campaignIdempotencyKey(req), { keep: Duration.days(7) }),
  }));
}

function rejectedItem(requests: readonly CampaignReportRequest[], index: number, reason: Reason): {
  readonly kind: "ITEM_REJECTED";
  readonly index: number;
  readonly campaignId: string;
  readonly reason: string;
} {
  const bad = requests[index];
  return {
    kind: "ITEM_REJECTED",
    index,
    campaignId: bad !== undefined ? bad.campaignId : `index:${index}`,
    reason: formatReason(reason),
  };
}

/** Starts the batch; a lost reply is answered by the same keyed call again, at most `SAME_CALL_ATTEMPTS` times. */
async function startKeyedBatchUntilKnown(
  app: Perennial,
  requests: readonly CampaignReportRequest[],
): Promise<KeyedBatchStartOutcome<CampaignRun>> {
  const items = toBatchItems(requests);
  let outcome = await app.startBatchKeyed(campaignReportWorkflow, items);
  for (let attempt = 1; attempt < SAME_CALL_ATTEMPTS && outcome.kind === "MAYBE_KEYED_BATCH_STARTED"; attempt += 1) {
    outcome = await app.startBatchKeyed(campaignReportWorkflow, items);
  }
  return outcome;
}

/**
 * Starts up to 1,000 campaign reports in a single atomic engine batch call. A lost reply is answered by the same
 * keyed call again. For >1,000 campaigns (such as 5,000), `app.startBatchKeyed` caps at 1,000 items; use
 * `startCampaignsInTransaction` to hold all chunks in one DB transaction.
 */
export async function startCampaignBatch(
  app: Perennial,
  requests: readonly CampaignReportRequest[],
): Promise<StartBatchOutcome> {
  const precheck = validateCampaignBatch(requests);
  switch (precheck.kind) {
    case "INVALID_CAMPAIGN":
      return {
        kind: "ITEM_REJECTED",
        index: precheck.index,
        campaignId: precheck.campaignId,
        reason: precheck.reason,
      };
    case "DUPLICATE_KEY":
      return {
        kind: "ITEM_REJECTED",
        index: precheck.index,
        campaignId: precheck.campaignId,
        reason: "Duplicate idempotency key in batch",
      };
    case "VALID":
      break;
    default:
      return assertNever(precheck);
  }

  const res = await startKeyedBatchUntilKnown(app, requests);
  switch (res.kind) {
    case "KEYED_BATCH_STARTED": {
      const runIds = res.answers.map((a) => a.run.id.toText());
      const replayedCount = res.answers.filter((a) => a.kind === "ALREADY_STARTED").length;
      return { kind: "STARTED", runIds, replayedCount };
    }
    case "NOT_STARTED":
      if (res.reason.kind === "BATCH_ITEM_REFUSED") {
        return rejectedItem(requests, res.reason.item, res.reason.cause);
      }
      return { kind: "REFUSED", reason: formatReason(res.reason) };
    case "MAYBE_KEYED_BATCH_STARTED":
      return { kind: "REFUSED", reason: formatReason(res.reason) };
    default:
      return assertNever(res);
  }
}

/**
 * Holds 5,000 campaigns by chunking into 1,000-item `tx.afterCommit.startBatchKeyed` calls inside one caller transaction.
 * Pre-validates inputs and keys across all items upfront. Perennial sends BEGIN and COMMIT: a refused chunk leaves the
 * transaction able only to roll back, so no chunk is stored.
 */
export async function startCampaignsInTransaction(
  app: Perennial,
  connection: CallerConnection,
  requests: readonly CampaignReportRequest[],
): Promise<DeferredBatchOutcome> {
  const precheck = validateCampaignBatch(requests);
  switch (precheck.kind) {
    case "INVALID_CAMPAIGN":
      return {
        kind: "ITEM_REJECTED",
        index: precheck.index,
        campaignId: precheck.campaignId,
        reason: precheck.reason,
      };
    case "DUPLICATE_KEY":
      return {
        kind: "ITEM_REJECTED",
        index: precheck.index,
        campaignId: precheck.campaignId,
        reason: "Duplicate idempotency key across batch",
      };
    case "VALID":
      break;
    default:
      return assertNever(precheck);
  }

  const transaction = await app.inTransaction(connection, async (tx): Promise<DeferredBatchOutcome> => {
    const chunks = chunkArray(requests, MAX_ENGINE_BATCH_SIZE);
    const deferredTokens: string[] = [];

    for (let chunkIndex = 0; chunkIndex < chunks.length; chunkIndex += 1) {
      const chunk = chunks[chunkIndex];
      if (chunk === undefined) {
        continue;
      }
      const res = await tx.afterCommit.startBatchKeyed(campaignReportWorkflow, toBatchItems(chunk));
      switch (res.kind) {
        case "START_BATCH_HELD":
          deferredTokens.push(res.call.toText());
          break;
        case "NOT_STARTED":
          if (res.reason.kind === "BATCH_ITEM_REFUSED") {
            return rejectedItem(requests, chunkIndex * MAX_ENGINE_BATCH_SIZE + res.reason.item, res.reason.cause);
          }
          return { kind: "REFUSED", reason: formatReason(res.reason) };
        default:
          return assertNever(res);
      }
    }

    return { kind: "DEFERRED_IN_TX", deferredTokens, totalCampaigns: requests.length };
  });

  switch (transaction.kind) {
    case "COMMITTED":
    case "ROLLED_BACK":
      return transaction.value;
    case "NOT_COMMITTED":
      return { kind: "REFUSED", reason: formatReason(transaction.reason) };
    case "MAYBE_COMMITTED": {
      const runIds = transaction.reason.runIds.map((id) => id.toText()).join(",");
      return { kind: "REFUSED", reason: `${formatReason(transaction.reason)} (run ids: ${runIds})` };
    }
    default:
      return assertNever(transaction);
  }
}

type LimitPlaceRole = "HOLDS_PLACE" | "WAITS_FOR_PLACE";
type RoleEntriesOutcome =
  | { readonly kind: "ENTRIES"; readonly entries: readonly LimitEntryView[] }
  | { readonly kind: "ERROR"; readonly reason: string };

/** The runs of one advertiser that hold, or wait for, a place of the run limit. */
async function readEntriesOfRole(
  app: Perennial,
  advertiserId: string,
  role: LimitPlaceRole,
): Promise<RoleEntriesOutcome> {
  const entries: LimitEntryView[] = [];
  let cursor: PageCursor | undefined = undefined;

  for (;;) {
    const pageRes = await app.limits.listRuns(
      advertiserReportLimit.name,
      cursor !== undefined
        ? { pageSize: 100, key: advertiserId, role, after: cursor }
        : { pageSize: 100, key: advertiserId, role },
    );
    switch (pageRes.kind) {
      case "FOUND":
        for (const summary of pageRes.value.items) {
          entries.push({
            runId: summary.runId.toText(),
            state: stateText(summary.state),
            sentAt: summary.sentAt,
            approximateSlot: role === "HOLDS_PLACE" ? "HOLDER" : "WAITER",
          });
        }
        cursor = pageRes.value.nextPage;
        break;
      case "NOT_READ":
        return { kind: "ERROR", reason: formatReason(pageRes.reason) };
      default:
        return assertNever(pageRes);
    }
    if (cursor === undefined) {
      break;
    }
  }
  return { kind: "ENTRIES", entries };
}

export async function loadAdvertiserLimitDashboard(
  app: Perennial,
  advertiserId: string,
): Promise<LimitDashboardOutcome> {
  const limitStateRes = await app.limits.state(advertiserReportLimit.name);
  let maxOpen: number;
  let whenFull: string;
  switch (limitStateRes.kind) {
    case "FOUND":
      maxOpen = limitStateRes.value.maxOpen;
      whenFull = limitStateRes.value.whenFull;
      break;
    case "NOT_READ":
      return { kind: "ERROR", reason: formatReason(limitStateRes.reason) };
    default:
      return assertNever(limitStateRes);
  }

  // The list takes a role, so holders and waiters are read exactly, with no guess from arrival order.
  const holders = await readEntriesOfRole(app, advertiserId, "HOLDS_PLACE");
  if (holders.kind === "ERROR") {
    return { kind: "ERROR", reason: holders.reason };
  }
  const waiters = await readEntriesOfRole(app, advertiserId, "WAITS_FOR_PLACE");
  if (waiters.kind === "ERROR") {
    return { kind: "ERROR", reason: waiters.reason };
  }

  return {
    kind: "DASHBOARD",
    advertiserId,
    maxOpen,
    whenFull,
    entries: [...holders.entries, ...waiters.entries],
  };
}

export async function waitForCampaignReport(
  app: Perennial,
  rawRunId: string,
  maxWait: Duration,
): Promise<ReportWaitOutcome> {
  const parsed = WorkflowRunId.parse(rawRunId);
  if (parsed.kind !== "OK") {
    return { kind: "FAILED", reason: formatReason(parsed.error) };
  }

  const ref = campaignReportWorkflow.ref(parsed.value);
  const waited = await app.wait(ref, { maxWait });
  switch (waited.kind) {
    case "COMPLETED":
      return { kind: "COMPLETED", report: waited.value };
    case "STILL_OPEN":
      return { kind: "TIMED_OUT", state: waited.state };
    case "NOT_COMPLETED":
      return waited.reason.kind === "DEADLINE_PASSED"
        ? { kind: "EXPIRED_WAITING", cause: waited.reason.code }
        : { kind: "FAILED", reason: describeStepEnd(waited.reason) };
    case "CAMPAIGN_NOT_FOUND":
      return { kind: "FAILED", reason: `CAMPAIGN_NOT_FOUND:${waited.campaignId}` };
    case "ANALYTICS_UNAVAILABLE":
      return { kind: "FAILED", reason: `ANALYTICS_UNAVAILABLE:${waited.detail}` };
    case "NOT_READ":
      return { kind: "FAILED", reason: formatReason(waited.reason) };
    default:
      return assertNever(waited);
  }
}
