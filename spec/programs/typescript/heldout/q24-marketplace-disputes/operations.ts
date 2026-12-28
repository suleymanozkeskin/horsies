import {
  Duration,
  FeedPosition,
  Perennial,
  TaskRunRef,
  WorkflowRunId,
} from "perennial-engine";
import type {
  AttemptFacts,
  Found,
  NotRead,
  Page,
  PageCursor,
  Reason,
  StepFacts,
  StepSkipped,
  TaskRunId,
  TaskRunState,
  WorkflowRunState,
} from "perennial-engine";
import type { DurableStepsReadReason } from "perennial-engine/sets";
import { disputeEndAuditHook, marketplaceDisputeWorkflow } from "./disputes.js";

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
  type DisputeLinksOutcome,
  type EndRequestOutcome,
  type HookRunView,
  type IncidentScanOutcome,
  type IncidentSuspectReport,
} from "./domain.js";

// A command or a read whose reply was lost is called again; the same command again is safe.
const SAME_CALL_ATTEMPTS = 3;

function formatReason(reason: Reason): string {
  return `${reason.kind}:${reason.code} (${reason.retry}) - ${reason.detail}`;
}

/** Calls again while the answer is `maybeKind` (the reply was lost), at most `SAME_CALL_ATTEMPTS` times in all. */
async function callUntilKnown<T extends { readonly kind: string }>(
  maybeKind: "MAYBE_APPLIED" | "MAYBE_ACKNOWLEDGED",
  call: () => Promise<T>,
): Promise<T> {
  let outcome = await call();
  for (let attempt = 1; attempt < SAME_CALL_ATTEMPTS && outcome.kind === maybeKind; attempt += 1) {
    outcome = await call();
  }
  return outcome;
}

export async function requestDisputeEnd(
  app: Perennial,
  rawDisputeRunId: string,
  reason: string,
  window: Duration,
): Promise<EndRequestOutcome> {
  const parsed = WorkflowRunId.parse(rawDisputeRunId);
  if (parsed.kind !== "OK") {
    return { kind: "REFUSED", reason: formatReason(parsed.error) };
  }

  const ref = marketplaceDisputeWorkflow.ref(parsed.value);
  const res = await callUntilKnown("MAYBE_APPLIED", () => app.requestEnd(ref, { reason, window }));
  switch (res.kind) {
    case "END_REQUEST_RECORDED":
      return { kind: "RECORDED", windowEndsAt: res.windowEndsAt, earlierRequestKept: false };
    case "EARLIER_END_REQUEST_KEPT":
      return { kind: "RECORDED", windowEndsAt: res.windowEndsAt, earlierRequestKept: true };
    case "NOT_APPLIED":
      return res.reason.kind === "RUN_ALREADY_ENDED"
        ? { kind: "ALREADY_ENDED", end: res.reason.end }
        : { kind: "REFUSED", reason: formatReason(res.reason) };
    case "MAYBE_APPLIED":
      return { kind: "REFUSED", reason: formatReason(res.reason) };
    default:
      return assertNever(res);
  }
}

/** The run that a step started, when it has one: the child of a kept step, the run of an open or ended step that has
 * one. A skipped step ran nothing. */
function startedRunOf(step: Exclude<StepFacts, StepSkipped>): TaskRunId | WorkflowRunId | undefined {
  switch (step.state) {
    case "KEPT_RUNNING":
      return step.child;
    case "ENDED":
    case "PENDING":
    case "READY":
    case "STARTED":
      return step.run.kind === "RUN" ? step.run.runId : undefined;
    default:
      return step satisfies never;
  }
}

export async function inspectDisputeSurveyAndControlHooks(
  app: Perennial,
  rawDisputeRunId: string,
  cancelHookReason?: string,
): Promise<DisputeLinksOutcome> {
  const parsed = WorkflowRunId.parse(rawDisputeRunId);
  if (parsed.kind !== "OK") {
    return { kind: "ERROR", reason: formatReason(parsed.error) };
  }

  const ref = marketplaceDisputeWorkflow.ref(parsed.value);
  const stateRes = await app.state(ref);
  let disputeState: string;
  switch (stateRes.kind) {
    case "FOUND":
      disputeState = stateText(stateRes.value.state);
      break;
    case "NOT_READ":
      return { kind: "ERROR", reason: formatReason(stateRes.reason) };
    default:
      return assertNever(stateRes);
  }

  const surveyRunIds: string[] = [];
  let cursor: PageCursor | undefined = undefined;
  for (;;) {
    const stepsRes: Found<Page<StepFacts>> | NotRead<DurableStepsReadReason> = await app.steps(
      ref,
      cursor !== undefined ? { pageSize: 100, after: cursor } : { pageSize: 100 },
    );
    switch (stepsRes.kind) {
      case "FOUND":
        for (const step of stepsRes.value.items) {
          if (step.kind !== "START" || step.state === "SKIPPED") {
            continue;
          }
          const startedRun = startedRunOf(step);
          if (startedRun !== undefined) {
            surveyRunIds.push(startedRun.toText());
          }
        }
        cursor = stepsRes.value.nextPage;
        break;
      case "NOT_READ":
        return { kind: "ERROR", reason: formatReason(stepsRes.reason) };
      default:
        return assertNever(stepsRes);
    }
    if (cursor === undefined) {
      break;
    }
  }

  const endHookRuns: HookRunView[] = [];
  const hooksRes = await app.endHooks(ref);
  switch (hooksRes.kind) {
    case "FOUND":
      for (const hookRunId of hooksRes.value.runs) {
        if (hookRunId.kind !== "TASK_RUN_ID") {
          continue;
        }
        const hookRef = disputeEndAuditHook.ref(hookRunId);
        const hookStateRes = await app.state(hookRef);
        const hookState = hookStateRes.kind === "FOUND" ? stateText(hookStateRes.value.state) : hookStateRes.reason.code;
        let cancelledByOperator = false;
        if (cancelHookReason !== undefined && hookStateRes.kind === "FOUND" && hookStateRes.value.state.kind === "OPEN") {
          const cancelled = await callUntilKnown("MAYBE_APPLIED", () =>
            app.cancel(hookRef, { scope: "STOP_IF_RUNNING", reason: cancelHookReason }),
          );
          cancelledByOperator = cancelled.kind === "APPLIED";
        }
        endHookRuns.push({
          runId: hookRunId.toText(),
          state: hookState,
          cancelledByOperator,
        });
      }
      break;
    case "SUBJECT_NOT_ENDED":
      break;
    case "NOT_READ":
      return { kind: "ERROR", reason: formatReason(hooksRes.reason) };
    default:
      return assertNever(hooksRes);
  }

  return {
    kind: "LINKS",
    disputeRunId: ref.id.toText(),
    disputeState,
    surveyRunIds,
    endHookRuns,
  };
}

function classifySuspectAttempts(attempts: readonly AttemptFacts[]): {
  readonly role: "CULPRIT" | "NEIGHBOUR_VICTIM" | "UNKNOWN";
  readonly detail: string;
} {
  for (const att of attempts) {
    if (att.kind === "OPEN" || att.kind === "RELEASED_AT_DRAIN") {
      // An open attempt has no end yet. A drain release is an orderly give-back, not a crash: neither names a culprit.
      continue;
    }
    const end = att.end;
    if (end.kind !== "ATTEMPT_ENDED_BY_ENGINE") {
      continue;
    }
    if (
      end.code === "TASK_BLOCKED_EVENT_LOOP" ||
      end.code === "TASK_STUCK" ||
      end.code === "ATTEMPT_CRASHED_ITS_CHILD_PROCESS"
    ) {
      return { role: "CULPRIT", detail: `attempt #${att.number}: ${end.code}` };
    }
    if (
      end.code === "NEIGHBOUR_BLOCKED_LOOP" ||
      end.code === "NEIGHBOUR_STUCK" ||
      end.code === "ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS"
    ) {
      return { role: "NEIGHBOUR_VICTIM", detail: `attempt #${att.number}: ${end.code}` };
    }
  }
  return { role: "UNKNOWN", detail: "no matching attempt crash code yet" };
}

export async function diagnoseSharedProcessIncidents(
  app: Perennial,
  readerName: string,
  rawAfterPosition: string,
): Promise<IncidentScanOutcome> {
  const parsedPos = FeedPosition.parse(rawAfterPosition);
  if (parsedPos.kind !== "OK") {
    return { kind: "ERROR", reason: formatReason(parsedPos.error) };
  }

  const readRes = await callUntilKnown("MAYBE_ACKNOWLEDGED", () =>
    app.feed.acknowledgeAndRead(readerName, {
      acknowledgeTo: parsedPos.value,
      maxWait: Duration.seconds(5),
    }),
  );
  switch (readRes.kind) {
    case "FEED_WINDOW": {
      const findings: IncidentSuspectReport[] = [];
      for (const entry of readRes.events) {
        if (entry.event.kind !== "CHILD_PROCESS_INCIDENT_EVENT") {
          continue;
        }
        const suspects = entry.event.suspects;
        // The suspect list is gone when retention dropped the incident record.
        if ("kind" in suspects) {
          continue;
        }
        for (const group of suspects) {
          for (const suspect of group.runs) {
            if (suspect.kind !== "TASK_RUN_ID") {
              continue;
            }
            const taskRef = TaskRunRef.ofId(suspect);
            const [stateRes, attemptsRes] = await Promise.all([
              app.state(taskRef),
              app.attempts(taskRef),
            ]);
            const taskName = stateRes.kind === "FOUND" ? stateRes.value.taskName : "unknown";
            const classification = attemptsRes.kind === "FOUND"
              ? classifySuspectAttempts(attemptsRes.value)
              : { role: "UNKNOWN" as const, detail: attemptsRes.reason.code };
            findings.push({
              runId: suspect.toText(),
              taskName,
              role: classification.role,
              detail: classification.detail,
            });
          }
        }
      }
      return {
        kind: "SCANNED",
        lastPosition: readRes.lastPosition.toText(),
        findings,
      };
    }
    case "FEED_EMPTY":
      return { kind: "NO_NEW_EVENTS", position: readRes.position.toText() };
    case "NOT_READ":
      return readRes.reason.kind === "FEED_GAP"
        ? { kind: "FEED_GAP", lowestPosition: readRes.reason.lowestPosition.toText() }
        : { kind: "ERROR", reason: formatReason(readRes.reason) };
    case "MAYBE_ACKNOWLEDGED":
      return { kind: "ERROR", reason: formatReason(readRes.reason) };
    default:
      return assertNever(readRes);
  }
}
