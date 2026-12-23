// What every scenario program shares: the seat modes the TypeScript client supports, the worker profile, and the
// ledger facts of an attempt.

import {
  Cap,
  Definitions,
  Duration,
  PROCESS_LOSS_CODES,
  Retention,
  type Definitions as DefinitionsType,
  type ExecutionKind,
  type JoinMember,
  type JoinMembers,
  type RetryableBuiltInCode,
  type Worker,
} from "../../../../horsies/src/index.ts";
import { parseWithAcorn } from "../../../../horsies/src/check/acorn_parser.ts";
import { scanBody } from "../../../../horsies/src/check/body_scan.ts";
import type { SourceSite } from "../../../../horsies/src/engine/caller_site.ts";
import { readSourceFile } from "../../../../horsies/src/engine/source_text.ts";
import {
  matchCall,
  targetCandidates,
  unresolvedTargetReason,
  type SeenCallSites,
} from "../../../../horsies/src/engine/wait_targets.ts";

import type { AttemptFacts } from "../ledger.ts";
import * as ledger from "../ledger.ts";

/** The seat modes that ported scenarios with workflow wake-ups run: isolated child processes and shared async seats. */
export type PortedMode = "isolated" | "shared_async";

/** The seat modes of the scenario port: isolated child processes, shared async seats and shared thread seats. */
export type Mode = PortedMode | "shared_thread";

/** The modes that the ported scenarios whose programs have workflow wake-ups run. The TypeScript client refuses
 * SHARED_THREAD wake-ups (`EXECUTION_MODE_NOT_SUPPORTED_BY_CLIENT`); scenarios that need them stay listed, not ported. */
export const MODES: readonly PortedMode[] = ["isolated", "shared_async"];

/** Every seat mode of the port. A scenario whose Python test lists `shared_thread` and whose program has no workflow
 * wake-up on a thread seat runs on all three modes. */
export const ALL_MODES: readonly Mode[] = ["isolated", "shared_async", "shared_thread"];

export function executionOf(mode: Mode): ExecutionKind {
  switch (mode) {
    case "isolated":
      return "ISOLATED";
    case "shared_async":
      return "SHARED_ASYNC";
    case "shared_thread":
      return "SHARED_THREAD";
  }
}

/** The execution of a task declared on a shared seat (an inline step is never isolated). */
export function sharedExecutionOf(mode: Mode): ExecutionKind {
  return mode === "shared_thread" ? "SHARED_THREAD" : "SHARED_ASYNC";
}

/** The process-loss codes that a step retries when the scenario retries a loss: the whole crash family, as the Python
 * scenario `LOSS_CODES` and `horsies check` require of a policy that retries a crash. */
export const LOSS_CODES: readonly RetryableBuiltInCode[] = Object.freeze([
  ...PROCESS_LOSS_CODES,
  "ATTEMPT_CRASHED_ITS_CHILD_PROCESS",
]);

/** The members of a join that a program builds from a list (`JoinMembers` holds at least one member). Each list of a
 * scenario program has at least one member, so an empty list is a defect of the program. */
export function membersOf(members: readonly JoinMember[]): JoinMembers {
  const [first, ...rest] = members;

  if (first === undefined) {
    throw new Error("a join of the scenario program has no member");
  }

  return [first, ...rest];
}

export const RETRY_DELAY = Duration.seconds(1);

export const BODY_TIMEOUT = Duration.seconds(60);

export const GATED_BODY_TIMEOUT = Duration.milliseconds(ledger.GATE_BOUND_MS + 60_000);

export const WORKFLOW_DEADLINE = Duration.minutes(15);

export const MAX_DRAIN_TIME = Duration.seconds(5);

export const WAKE_UP_CRASH_LIMIT = 3;

// The liveness of every scenario worker: short, so that a killed worker is recovered soon after.
// The core's death span is self_stop_after + beat_interval + child_kill_wait + liveness_margin
// (core/src/worker/liveness.rs WorkerLivenessTiming::death_span). The profile sets self_stop_after 3 s,
// beat_interval 1 s and liveness_margin 1 s; the core's CHILD_KILL_WAIT is 5 s. The death span is 10 s
// from the last beat to the declaration.
export const CLAIM_LEASE_SECONDS = 3;
export const BEAT_INTERVAL_SECONDS = 1;
export const SELF_STOP_AFTER_SECONDS = 3;
export const LIVENESS_MARGIN_SECONDS = 1;
export const CHILD_KILL_WAIT_SECONDS = 5;
export const CLAIM_LEASE = Duration.seconds(CLAIM_LEASE_SECONDS);
export const BEAT_INTERVAL = Duration.seconds(BEAT_INTERVAL_SECONDS);
export const SELF_STOP_AFTER = Duration.seconds(SELF_STOP_AFTER_SECONDS);
export const LIVENESS_MARGIN = Duration.seconds(LIVENESS_MARGIN_SECONDS);

export const DEATH_SPAN_MS =
  (SELF_STOP_AFTER_SECONDS + BEAT_INTERVAL_SECONDS + CHILD_KILL_WAIT_SECONDS + LIVENESS_MARGIN_SECONDS) * 1_000;

/** The span between the declaration of the death of a worker and the end of its attempts
 * (WorkerLivenessTiming::settle_span, 6 s): a worker that still runs has it to learn of its death and to end its child
 * processes. */
export const SETTLE_SPAN_MS = (BEAT_INTERVAL_SECONDS + CHILD_KILL_WAIT_SECONDS) * 1_000;

export const SHUTDOWN_WAIT_LIMIT = Duration.seconds(10);

export const RETENTION = Retention.days(7);

export const SCHEDULER_CHECK_INTERVAL = Duration.seconds(1);
/** How often the scheduler of a schedule scenario polls due fire times (the Python `helpers_g.py`
 * `SCHEDULER_CHECK_INTERVAL`): below the 1 s interval of the shortest schedule. */

export interface WorkerProfileOptions {
  readonly isolated?: number | undefined;
  readonly sharedSeats: number;
  /** Seats of the shared thread child process, when the profile has one (the Python `mixed_worker` always does). */
  readonly sharedThread?: number | undefined;
  readonly databaseStepConnections?: number;
  readonly storedValueLimitBytes?: number;
  readonly clusterCap?: number | undefined;
  readonly shutdownWaitLimit?: Duration | undefined;
  readonly prefetchBuffer?: number | undefined;
  readonly claimLease?: Duration | undefined;
  readonly selfStopAfter?: Duration | undefined;
}

export function mixedWorker(name: string, options: WorkerProfileOptions): Worker {
  const cluster =
    options.storedValueLimitBytes === undefined && options.clusterCap === undefined
      ? {}
      : {
          cluster: {
            ...(options.storedValueLimitBytes === undefined
              ? {}
              : { storedValueLimitBytes: options.storedValueLimitBytes }),
            ...(options.clusterCap === undefined ? {} : { clusterCap: Cap.atMost(options.clusterCap) }),
          },
        };

  return {
    name,
    ...(options.isolated === undefined ? {} : { isolated: { count: options.isolated } }),
    sharedAsync: {
      count: 1,
      seatsPerProcess: options.sharedSeats,
      maxDrainTime: MAX_DRAIN_TIME,
      ...(options.databaseStepConnections === undefined
        ? {}
        : { databaseStepConnections: options.databaseStepConnections }),
    },
    ...(options.sharedThread === undefined
      ? {}
      : {
          sharedThread: {
            count: 1,
            seatsPerProcess: options.sharedThread,
            maxDrainTime: MAX_DRAIN_TIME,
          },
        }),
    workflows: { wakeUpCrashLimit: WAKE_UP_CRASH_LIMIT },
    ...(options.prefetchBuffer === undefined ? {} : { prefetchBuffer: options.prefetchBuffer }),
    ...cluster,
    claimLease: options.claimLease ?? CLAIM_LEASE,
    beatInterval: BEAT_INTERVAL,
    selfStopAfter: options.selfStopAfter ?? SELF_STOP_AFTER,
    livenessMargin: LIVENESS_MARGIN,
    shutdownWaitLimit: options.shutdownWaitLimit ?? SHUTDOWN_WAIT_LIMIT,
  };
}

export function factsOf(attempt: {
  readonly operationKey: string;
  readonly number: number;
  readonly fencingToken: number;
}): AttemptFacts {
  return {
    operationKey: attempt.operationKey,
    attempt: attempt.number,
    fencingToken: attempt.fencingToken,
  };
}

const STEP_METHODS: ReadonlySet<string> = new Set(["runStep", "startStep", "runInlineStep", "runDatabaseStep"]);
const CHILD_METHODS: ReadonlySet<string> = new Set(["runChild", "startChild"]);

/**
 * The definitions of a scenario program, with the `waitsOn` of a durable function whose body has an unnameable step or
 * child call, passes its context on, or cannot be read extended to the definitions of that kind, the wait edges that
 * these programs had before an unnameable call was refused. A body whose call sites all name their targets keeps its
 * declared `waitsOn`. Pure for the returned definitions: each extended wait target list is changed once.
 */
export function scenarioDefinitions(input: Parameters<typeof Definitions>[0]): DefinitionsType {
  const definitions = Definitions(input);

  type NamedDefinition = {
    readonly kind: string;
    readonly name: string;
    readonly _site?: SourceSite | undefined;
  };

  type MutableDurable = {
    readonly _waitsOn: { readonly kind: string; readonly name: string }[];
  };

  const internal = definitions as unknown as {
    readonly _tasks: readonly { readonly _definition: NamedDefinition }[];
    readonly _workflows: readonly {
      readonly _kind: "DURABLE_FUNCTION" | "GRAPH";
      readonly _definition: MutableDurable & NamedDefinition;
      readonly _durableBody?: ((ctx: unknown, input: unknown) => Promise<unknown>) | undefined;
    }[];
  };

  const taskTargets = internal._tasks.map((task) => task._definition);
  const workflowTargets = internal._workflows.map((workflow) => workflow._definition);

  const candidates = targetCandidates({ tasks: taskTargets, workflows: workflowTargets }, readSourceFile);

  for (const workflow of internal._workflows) {
    if (workflow._kind !== "DURABLE_FUNCTION") {
      continue;
    }

    const bodySource = workflow._durableBody?.toString() ?? "";
    const outcome = scanBody({ source: bodySource, bodyKind: "DURABLE_BODY" }, parseWithAcorn);

    const sites: SeenCallSites = outcome.kind === "SCANNED"
      ? {
          kind: "SCANNED",
          calls: [...outcome.facts.stepCalls, ...outcome.facts.inlineStepCalls],
          contextUse: outcome.facts.contextUse,
        }
      : { kind: "NOT_SCANNED" };

    if (unresolvedTargetReason(sites, candidates) === undefined) {
      continue;
    }

    const addAllTasks = sites.kind === "NOT_SCANNED"
      || sites.contextUse === "PASSED_ON"
      || sites.calls.some((call) => STEP_METHODS.has(call.method) && matchCall(candidates.tasks, call).length === 0);

    const addAllWorkflows = sites.kind === "NOT_SCANNED"
      || sites.contextUse === "PASSED_ON"
      || sites.calls.some((call) => CHILD_METHODS.has(call.method) && matchCall(candidates.workflows, call).length === 0);

    const waits = workflow._definition._waitsOn;

    const extra = [
      ...(addAllTasks ? taskTargets : []),
      ...(addAllWorkflows
        ? workflowTargets.filter((definition) => definition.name !== workflow._definition.name)
        : []),
    ];

    for (const { kind, name } of extra) {
      if (!waits.some((target) => target.kind === kind && target.name === name)) {
        // The two facts that a wait target has. The definition itself would hold itself in its list, and then no text of
        // a run ref could be made.
        waits.push({ kind, name });
      }
    }
  }

  return definitions;
}
