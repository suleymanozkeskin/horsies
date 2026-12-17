// Serialization of Definitions, ClientConfig, Database, and CodeManifest into
// the exact JSON DTOs parsed by the native Rust bridge (`parse_config.rs`,
// `parse_definitions.rs`, `app_code.rs`).

import { CLIENT_DEFAULTS } from "../_catalog/defaults.ts";
import { walkChildNesting } from "../check/child_nesting.ts";
import type { ChildStarts, NestedGraphRun } from "../check/child_nesting.ts";
import { buildGraphBlueprintJson, GraphBuildMistake, staticInputJsonOf } from "./graph.ts";
import { scanBody } from "../check/body_scan.ts";
import type { ParseProgram } from "../check/body_scan.ts";
import { problemsOfScan, toHostProblemDtos } from "../check/host_problems.ts";
import type { BodyCheckProblem } from "../check/host_problems.ts";
import { encodeSchemaBytes, fromWireJsonValue } from "./schema.ts";
import { UTF8_DECODER } from "./ids.ts";
import { durationToMicros } from "./units.ts";
import type {
  CapInternal,
  DatabaseStepTaskDefinitionInternal,
  DefinitionsInternal,
  DurableFunctionDefinitionInternal,
  EndHookInternal,
  GraphDefinitionInternal,
  QueueInternal,
  RetentionInternal,
  RetryInternal,
  RunLimitInternal,
  ScheduleInternal,
  SignalDefinitionInternal,
  TaskDefinitionInternal,
  TaskImplementationInternal,
  WorkflowImplementationInternal,
} from "./definitions.ts";
import type {
  AnyErrorDefinition,
  AppDatabase,
  Cluster,
  Database,
  Definitions,
  Duration,
  Scheduler,
  Telemetry,
  ValueCodec,
  Worker,
} from "./types.ts";

const US_PER_SECOND = 1_000_000;
const SECONDS_PER_DAY = 86_400;

export interface SerializedDefinitions {
  readonly bundleJson: string;
  readonly codeManifestJson: string;
  readonly registeredTaskNames: readonly string[];
  readonly registeredDbStepNames: readonly string[];
  readonly registeredDurableKeys: readonly string[];
  readonly registeredGraphKeys: readonly string[];
}

function durationOrDefaultUs(value: Duration | undefined, defaultSeconds: number): number {
  return value !== undefined ? durationToMicros(value) : defaultSeconds * US_PER_SECOND;
}

function durationDaysOrDefault(value: Duration | undefined, defaultSeconds: number): number {
  const secs = value !== undefined ? Math.trunc(durationToMicros(value) / US_PER_SECOND) : defaultSeconds;

  return Math.max(1, Math.trunc(secs / SECONDS_PER_DAY));
}

function serializeRetentionKind(ret: RetentionInternal): { readonly kind: string; readonly days: number | null } {
  return ret._kind === "FOREVER"
    ? { kind: "FOREVER", days: null }
    : { kind: "PERIOD", days: ret._days ?? 1 };
}

function serializeRunLimitBinding(
  limit: RunLimitInternal | undefined,
): { readonly limit_name: string; readonly scope: string } | null {
  if (limit === undefined) {
    return null;
  }

  return { limit_name: limit.name, scope: limit._scope };
}

function retryCodeStrings(retry: RetryInternal<AnyErrorDefinition>): {
  readonly strings: string[];
  readonly checks: readonly { readonly kind: string; readonly code: string }[];
} {
  const strings: string[] = [];
  const checks: { readonly kind: string; readonly code: string }[] = [];

  for (const item of retry._on) {
    if (typeof item === "string") {
      strings.push(item);
      checks.push({ kind: "BUILT_IN", code: item });
    } else {
      strings.push(item.code);
      checks.push({ kind: "DECLARED", code: item.code });
    }
  }

  return { strings, checks };
}

function serializeRetry(retry: RetryInternal<AnyErrorDefinition> | undefined): unknown {
  if (retry === undefined || retry._kind === "NONE") {
    return null;
  }

  const { strings } = retryCodeStrings(retry);

  if (retry._kind === "FIXED") {
    return {
      kind: "FIXED",
      max_retries: retry._maxRetries,
      jitter_pct: retry._jitterPct,
      retry_for: strings,
      intervals_us: (retry._intervals ?? []).map(durationToMicros),
      base_us: null,
      max_delay_us: null,
    };
  }

  return {
    kind: "EXPONENTIAL",
    max_retries: retry._maxRetries,
    jitter_pct: retry._jitterPct,
    retry_for: strings,
    intervals_us: null,
    base_us: retry._base !== undefined ? durationToMicros(retry._base) : 1_000_000,
    max_delay_us: retry._maxDelay !== undefined ? durationToMicros(retry._maxDelay) : null,
  };
}

function serializeHookTarget(hook: EndHookInternal<unknown>): unknown {
  if (hook._kind === "TASK") {
    return {
      kind: "TASK",
      task_name: hook._taskName ?? "",
      deadline_us: hook._deadline !== undefined ? durationToMicros(hook._deadline) : null,
    };
  }

  return {
    kind: "WORKFLOW_VERSION",
    workflow_name: hook._workflowName ?? "",
    version: hook._workflowVersion ?? 1,
  };
}

function serializeWaitTarget(target: { readonly kind: string; readonly name: string }): unknown {
  return target.kind === "TASK" ||
    target.kind === "DATABASE_STEP_TASK" ||
    target.kind === "DATABASE_STEP"
    ? { kind: "TASK", name: target.name }
    : { kind: "WORKFLOW", name: target.name };
}

function serializeClusterSettings(cluster: Cluster | undefined): unknown {
  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const cap = cluster?.clusterCap as unknown as CapInternal | undefined;

  return {
    stored_value_limit: cluster?.storedValueLimitBytes ?? CLIENT_DEFAULTS.cluster.storedValueLimitBytes,
    cluster_cap:
      cap !== undefined && cap._limit !== null
        ? { limit: cap._limit, stripes: cap._stripes ?? null }
        : null,
    worker_snapshot_days: durationDaysOrDefault(
      cluster?.workerSnapshots,
      CLIENT_DEFAULTS.cluster.workerSnapshotsSeconds,
    ),
    incident_record_days: durationDaysOrDefault(
      cluster?.incidentRecords,
      CLIENT_DEFAULTS.cluster.incidentRecordsSeconds,
    ),
    request_record_days: durationDaysOrDefault(
      cluster?.repeatRecords,
      CLIENT_DEFAULTS.cluster.repeatRecordsSeconds,
    ),
    batches_at_once: cluster?.batchesAtOnce ?? CLIENT_DEFAULTS.cluster.batchesAtOnce,
    lock_entries_for_other_apps:
      cluster?.lockEntriesForOtherApps ?? CLIENT_DEFAULTS.cluster.lockEntriesForOtherApps,
  };
}

/** Serialize a `Definitions` bundle into `DefinitionsBundleDto` + `CodeManifestDto`. */
export function serializeDefinitions(
  definitions: Definitions,
  options?: {
    readonly cluster?: Cluster | undefined;
    readonly valueCodec?: ValueCodec | undefined;
    /** Parses body source for the scan of durable bodies and graph builders; absent: no body is scanned. */
    readonly parseProgram?: ParseProgram | undefined;
  },
): SerializedDefinitions {
  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const defs = definitions as unknown as DefinitionsInternal;
  const retentionMap = new Map<string, { readonly family: string; readonly kind: string; readonly days: number | null }>();
  const errorCodes = new Set<string>();
  const runLimitMap = new Map<string, unknown>();
  const queueMap = new Map<string, QueueInternal>();
  const tasksDto: unknown[] = [];
  const taskChecksDto: unknown[] = [];

  const workflowsMap = new Map<
    string,
    {
      readonly name: string;
      readonly form: string;
      readonly signals: Map<string, number>;
      readonly published: Set<string>;
    }
  >();

  const workflowVersionsDto: unknown[] = [];
  const blueprintsDto: unknown[] = [];
  const bodyScansDto: unknown[] = [];
  const hostProblemsDto: unknown[] = [];
  const codeSchedulesDto: unknown[] = [];

  const registeredTaskNames: string[] = [];
  const registeredDbStepNames: string[] = [];
  const registeredDurableKeys: string[] = [];
  const registeredGraphKeys: string[] = [];

  const durableManifestEntries: {
    readonly name: string;
    readonly version: number;
    readonly max_steps_per_segment: number;
  }[] = [];

  const graphManifestEntries: { readonly name: string; readonly version: number }[] = [];
  const valueTypeOwners: unknown[] = [];

  const addRetention = (family: "TASK" | "WORKFLOW", ret: RetentionInternal): void => {
    const rk = serializeRetentionKind(ret);
    const key = `${family}:${rk.kind}:${rk.days ?? ""}`;

    if (!retentionMap.has(key)) {
      retentionMap.set(key, { family, kind: rk.kind, days: rk.days });
    }
  };

  const addRunLimit = (limit: RunLimitInternal | undefined): void => {
    if (limit === undefined || runLimitMap.has(limit.name)) {
      return;
    }

    runLimitMap.set(limit.name, {
      name: limit.name,
      initial_max_open: limit._initialMaxOpen,
      place_reuse_after_us:
        limit._placeReuseAfter !== undefined ? durationToMicros(limit._placeReuseAfter) : null,
      when_full: limit._whenFull,
      key_field: limit._keyField ?? null,
      scope: limit._scope,
    });
  };

  const addQueue = (queue: QueueInternal): void => {
    if (!queueMap.has(queue.name)) {
      queueMap.set(queue.name, queue);
    }
  };

  const allTaskTargets: {
    readonly name: string;
    readonly norm: string;
    readonly runLimitName?: string | undefined;
    readonly runLimitScope?: string | undefined;
    readonly isDbStep: boolean;
  }[] = defs._tasks.map((t) => {
    const limit =
      t._kind === "TASK"
        ? (/* SAFETY: public branded handle was constructed by this package with its internal metadata. */ t._definition as TaskDefinitionInternal<unknown, unknown, unknown>)._runLimit
        : undefined;

    return {
      name: t._definition.name,
      norm: normalizeIdentifier(t._definition.name),
      runLimitName: limit?.name,
      runLimitScope: limit?._scope,
      isDbStep: t._kind === "DATABASE_STEP",
    };
  });

  const allWorkflowTargets: {
    readonly name: string;
    readonly norm: string;
    readonly runLimitName?: string | undefined;
    readonly runLimitScope?: string | undefined;
  }[] = defs._workflows.map((w) => {
    const limit = w._definition._runLimit;

    return {
      name: w._definition.name,
      norm: normalizeIdentifier(w._definition.name),
      runLimitName: limit?.name,
      runLimitScope: limit?._scope,
    };
  });

  for (const impl of defs._tasks) {
    processTaskImpl(impl);
  }

  for (const impl of defs._workflows) {
    processWorkflowImpl(impl);
  }

  hostProblemsDto.push(...toHostProblemDtos(childNestingProblems(defs._workflows)));

  for (const sched of defs._schedules) {
    processSchedule(sched);
  }

  function processTaskImpl(impl: TaskImplementationInternal): void {
    if (impl._kind === "TASK") {
      // SAFETY: public branded handle was constructed by this package with its internal metadata.
      const def = impl._definition as TaskDefinitionInternal<unknown, unknown, unknown>;

      registeredTaskNames.push(def.name);
      addQueue(def._execution._queue);
      addRetention("TASK", def._retention ?? defs._defaultRetention);
      addRunLimit(def._runLimit);

      const declaredErrors = (def._signature.errors ?? []).map((e) => e.code);

      for (const code of declaredErrors) {
        errorCodes.add(code);
      }

      const cancelGraceMicros =
        def._execution._mode === "ISOLATED"
          ? def._execution._onStopRequest === "KILL_AFTER_GRACE" &&
            def._execution._grace !== undefined
            ? durationToMicros(def._execution._grace)
            : null
          : def._execution._mode === "SHARED_ASYNC" && def._execution._grace !== undefined
            ? durationToMicros(def._execution._grace)
            : null;

      tasksDto.push({
        name: def.name,
        kind: "QUEUED",
        queue_name: def._execution._queue.name,
        execution_mode: def._execution._mode,
        run_limit: serializeRunLimitBinding(def._runLimit),
        timeout_micros: durationToMicros(def._timeout),
        cancel_grace_micros: cancelGraceMicros,
        retry: serializeRetry(def._retry),
        published_value_names: def._published.map((p) => p.name),
      });

      const retryCheck = def._retry._kind === "NONE" ? null : retryCodeStrings(def._retry).checks;

      taskChecksDto.push({
        task_name: def.name,
        timeout_us: durationToMicros(def._timeout),
        declared_error_codes: declaredErrors,
        retry_codes: retryCheck,
      });

      valueTypeOwners.push(
        { kind: "TASK_OUTCOME", owner_key: `task_outcome:${def.name}`, name: def.name },
        { kind: "TASK_INPUT", owner_key: `task_input:${def.name}`, name: def.name },
      );

      return;
    }

    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const def = impl._definition as DatabaseStepTaskDefinitionInternal<unknown, unknown, unknown>;

    registeredDbStepNames.push(def.name);

    const declaredErrors = (def._signature.errors ?? []).map((e) => e.code);

    for (const code of declaredErrors) {
      errorCodes.add(code);
    }

    tasksDto.push({
      name: def.name,
      kind: "DATABASE_STEP",
      queue_name: null,
      execution_mode: null,
      run_limit: null,
      timeout_micros: durationToMicros(def._timeout),
      cancel_grace_micros: null,
      retry: serializeRetry(def._retry),
      published_value_names: [],
    });

    const retryCheck =
      def._retry === undefined || def._retry._kind === "NONE"
        ? null
        : retryCodeStrings(def._retry).checks;

    taskChecksDto.push({
      task_name: def.name,
      timeout_us: durationToMicros(def._timeout),
      declared_error_codes: declaredErrors,
      retry_codes: retryCheck,
    });
  }

  interface WaitTargetDto {
    readonly kind: "TASK" | "WORKFLOW";
    readonly name: string;
  }

  function normalizeIdentifier(name: string): string {
    return name.replace(/[^a-z0-9]/gi, "").toLowerCase();
  }

  function dedupeTargets(targets: readonly WaitTargetDto[]): WaitTargetDto[] {
    const seen = new Set<string>();
    const out: WaitTargetDto[] = [];

    for (const target of targets) {
      const key = `${target.kind}:${target.name}`;

      if (!seen.has(key)) {
        seen.add(key);
        out.push(target);
      }
    }

    return out;
  }

  function extractNormalizedIdentifiers(source: string): Set<string> {
    const ids = new Set<string>();
    const re = /[A-Za-z_$][A-Za-z0-9_$]*/g;
    let match: RegExpExecArray | null = re.exec(source);

    while (match !== null) {
      ids.add(normalizeIdentifier(match[0]));
      match = re.exec(source);
    }

    return ids;
  }

  function hasPotentialRunLimitConflict(
    ownerLimit: RunLimitInternal | undefined,
    targetLimitName: string | undefined,
    targetLimitScope: string | undefined,
  ): boolean {
    if (ownerLimit === undefined || targetLimitName === undefined) {
      return false;
    }

    if (ownerLimit.name !== targetLimitName) {
      return false;
    }

    return ownerLimit._scope !== "CREATING_RUN" && targetLimitScope !== "CREATING_RUN";
  }

  function processWorkflowImpl(impl: WorkflowImplementationInternal): void {
    const def = impl._definition;

    addQueue(def._execution._queue);
    addRetention("WORKFLOW", def._retention ?? defs._defaultRetention);
    addRunLimit(def._runLimit);

    let wfAgg = workflowsMap.get(def.name);

    if (wfAgg === undefined) {
      wfAgg = {
        name: def.name,
        form: impl._kind,
        signals: new Map(),
        published: new Set(),
      };
      workflowsMap.set(def.name, wfAgg);
    }

    for (const sig of def._signals) {
      // SAFETY: runtime check and wire contract guarantee this narrowed type.
      const s = sig as unknown as SignalDefinitionInternal<string, unknown, unknown>;

      wfAgg.signals.set(s.name, s._bufferLimit);
    }

    for (const pub of def._published) {
      wfAgg.published.add(pub.name);
    }

    if (impl._kind === "DURABLE_FUNCTION") {
      // SAFETY: public branded handle was constructed by this package with its internal metadata.
      const durDef = def as DurableFunctionDefinitionInternal<unknown, unknown, unknown>;

      for (const errDef of durDef._signature.errors ?? []) {
        errorCodes.add(errDef.code);
      }

      registeredDurableKeys.push(`${durDef.name}@${durDef.version}`);
      durableManifestEntries.push({
        name: durDef.name,
        version: durDef.version,
        max_steps_per_segment: durDef._maxStepsPerSegment,
      });

      const bodySource = impl._durableBody !== undefined ? impl._durableBody.toString() : "";

      if (options?.parseProgram !== undefined && impl._durableBody !== undefined) {
        hostProblemsDto.push(
          ...toHostProblemDtos(
            problemsOfScan(
              scanBody({ source: bodySource, bodyKind: "DURABLE_BODY" }, options.parseProgram),
              { kind: "WORKFLOW_VERSION", name: durDef.name, version: durDef.version },
            ),
          ),
        );
      }

      const bodyIds = extractNormalizedIdentifiers(bodySource);
      const explicitWaits = durDef._waitsOn.map((t) => /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ serializeWaitTarget(t) as WaitTargetDto);
      const scannedStepTargets: WaitTargetDto[] = [];
      const scannedInlineTasks: string[] = [];
      const eligibleTargets: WaitTargetDto[] = [...explicitWaits];

      for (const t of allTaskTargets) {
        const mentioned = bodyIds.has(t.norm);

        if (mentioned) {
          scannedStepTargets.push({ kind: "TASK", name: t.name });

          if (t.isDbStep) {
            scannedInlineTasks.push(t.name);
          }

          eligibleTargets.push({ kind: "TASK", name: t.name });
        } else if (!hasPotentialRunLimitConflict(durDef._runLimit, t.runLimitName, t.runLimitScope)) {
          eligibleTargets.push({ kind: "TASK", name: t.name });
        }
      }

      for (const w of allWorkflowTargets) {
        const mentioned = bodyIds.has(w.norm) && w.name !== durDef.name;

        if (mentioned) {
          scannedStepTargets.push({ kind: "WORKFLOW", name: w.name });
          eligibleTargets.push({ kind: "WORKFLOW", name: w.name });
        } else if (
          w.name !== durDef.name &&
          !hasPotentialRunLimitConflict(durDef._runLimit, w.runLimitName, w.runLimitScope)
        ) {
          eligibleTargets.push({ kind: "WORKFLOW", name: w.name });
        }
      }

      const stepDefs = dedupeTargets(eligibleTargets);

      workflowVersionsDto.push({
        workflow_name: durDef.name,
        version: durDef.version,
        form: "DURABLE_FUNCTION",
        wake_up_queue: durDef._execution._queue.name,
        wake_up_priority: durDef._execution._queue._priority,
        execution_mode: durDef._execution._mode,
        run_limit: serializeRunLimitBinding(durDef._runLimit),
        run_deadline_us: durDef._deadline !== null ? durationToMicros(durDef._deadline) : null,
        max_steps_per_segment: durDef._maxStepsPerSegment,
        observed_definitions: stepDefs,
        sent_definitions: stepDefs,
        run_hooks: durDef._endHooks.map(serializeHookTarget),
        step_definitions: stepDefs,
        signals: durDef._signals.map((s) => s.name),
      });

      bodyScansDto.push({
        workflow_name: durDef.name,
        version: durDef.version,
        body_kind: "ASYNC",
        step_calls: dedupeTargets(scannedStepTargets),
        observed_calls: [],
        sent_calls: [],
        inline_step_tasks: [...new Set(scannedInlineTasks)],
      });
    } else {
      // SAFETY: public branded handle was constructed by this package with its internal metadata.
      const graphDef = def as GraphDefinitionInternal<unknown, unknown>;

      registeredGraphKeys.push(`${graphDef.name}@${graphDef.version}`);
      graphManifestEntries.push({
        name: graphDef.name,
        version: graphDef.version,
      });

      const graphStepTargets: WaitTargetDto[] = graphDef._waitsOn.map((t) => /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ serializeWaitTarget(t) as WaitTargetDto);

      if (options?.parseProgram !== undefined && impl._graphBody !== undefined) {
        hostProblemsDto.push(
          ...toHostProblemDtos(
            problemsOfScan(
              scanBody({ source: impl._graphBody.build.toString(), bodyKind: "GRAPH_BUILDER" }, options.parseProgram),
              { kind: "WORKFLOW_VERSION", name: graphDef.name, version: graphDef.version },
            ),
          ),
        );
      }

      if (impl._graphBody !== undefined) {
        for (const [checkInputIndex, checkInput] of impl._graphBody.checkInputs.entries()) {
          const checkInputSubject = {
            kind: "CHECK_INPUT",
            name: graphDef.name,
            version: graphDef.version,
            index: checkInputIndex,
          } as const;

          let checkInputBytes: Uint8Array;

          try {
            checkInputBytes = encodeSchemaBytes(graphDef._signature.input, checkInput);
          } catch (err) {
            hostProblemsDto.push(
              ...toHostProblemDtos([
                {
                  code: "GRAPH_CHECK_INPUT_DOES_NOT_ENCODE",
                  subject: checkInputSubject,
                  detail: err instanceof Error ? err.message : String(err),
                },
              ]),
            );
            continue;
          }

          try {
            const blueprintJson = buildGraphBlueprintJson(
              impl._graphBody,
              checkInput,
              { kind: "SENT_BY_CALLER" },
              { kind: "SENT_BY_CALLER" },
            );

            try {
              // SAFETY: runtime check and wire contract guarantee this narrowed type.
              const parsedBp = JSON.parse(blueprintJson) as {
                readonly nodes?: readonly {
                  readonly body?: {
                    readonly TASK?: { readonly task_name?: string };
                    readonly CHILD_WORKFLOW?: { readonly workflow_name?: string };
                  };
                }[];
              };

              for (const node of parsedBp.nodes ?? []) {
                if (typeof node.body?.TASK?.task_name === "string") {
                  graphStepTargets.push({ kind: "TASK", name: node.body.TASK.task_name });
                }

                if (typeof node.body?.CHILD_WORKFLOW?.workflow_name === "string") {
                  graphStepTargets.push({ kind: "WORKFLOW", name: node.body.CHILD_WORKFLOW.workflow_name });
                }
              }
            } catch {
              // Malformed blueprint JSON will be caught by core check.
            }

            blueprintsDto.push({
              workflow_name: graphDef.name,
              version: graphDef.version,
              check_input_utf8: UTF8_DECODER.decode(checkInputBytes),
              blueprint_json: blueprintJson,
            });
          } catch (err) {
            hostProblemsDto.push(
              ...toHostProblemDtos([
                {
                  code: err instanceof GraphBuildMistake ? err.code : "GRAPH_BUILDER_RAISED_ON_CHECK_INPUT",
                  subject: checkInputSubject,
                  detail: err instanceof Error ? err.message : String(err),
                },
              ]),
            );
          }
        }
      }

      workflowVersionsDto.push({
        workflow_name: graphDef.name,
        version: graphDef.version,
        form: "GRAPH",
        wake_up_queue: graphDef._execution._queue.name,
        wake_up_priority: graphDef._execution._queue._priority,
        execution_mode: graphDef._execution._mode,
        run_limit: serializeRunLimitBinding(graphDef._runLimit),
        run_deadline_us: graphDef._deadline !== null ? durationToMicros(graphDef._deadline) : null,
        max_steps_per_segment: null,
        observed_definitions: [],
        sent_definitions: [],
        run_hooks: graphDef._endHooks.map(serializeHookTarget),
        step_definitions: dedupeTargets(graphStepTargets),
        signals: graphDef._signals.map((s) => s.name),
      });
    }

    valueTypeOwners.push(
      {
        kind: "WORKFLOW_OUTCOME",
        owner_key: `workflow_outcome:${def.name}@${def.version}`,
        name: def.name,
        version: def.version,
      },
      {
        kind: "WORKFLOW_INPUT",
        owner_key: `workflow_input:${def.name}@${def.version}`,
        name: def.name,
        version: def.version,
      },
    );
  }

  function processSchedule(sched: ScheduleInternal): void {
    const target = sched._target;
    const inputBytes = encodeSchemaBytes(target._signature.input, sched._input);
    const inputUtf8 = UTF8_DECODER.decode(inputBytes);
    const retention = sched._retention ?? target._retention ?? defs._defaultRetention;

    addRetention(target.kind === "TASK" ? "TASK" : "WORKFLOW", retention);

    const targetDto =
      target.kind === "TASK"
        ? {
            kind: "TASK",
            task_name: target.name,
            priority: sched._priority ?? null,
            deadline_after_us:
              sched._deadlineAfter !== undefined ? durationToMicros(sched._deadlineAfter) : null,
            retention: serializeRetentionKind(retention),
          }
        : {
            kind: "WORKFLOW",
            workflow_name: target.name,
            version: target.version,
            retention: serializeRetentionKind(retention),
          };

    codeSchedulesDto.push({
      name: sched.name,
      target: targetDto,
      pattern_json: sched._pattern._patternText ?? sched._pattern._patternJson,
      time_zone: sched._timeZone,
      catch_up: sched._catchUp,
      input_utf8: inputUtf8,
    });
  }

  const workflowsDto = [...workflowsMap.values()].map((wf) => ({
    name: wf.name,
    form: wf.form,
    signals: [...wf.signals.entries()].map(([name, buffer_limit]) => ({ name, buffer_limit })),
    published_value_names: [...wf.published],
  }));

  const queuesDto = [...queueMap.values()].map((q) => ({
    name: q.name,
    priority: q._priority,
    permit_limit: q._cap._limit,
    stripe_count: q._cap._stripes ?? null,
  }));

  const bundleDto = {
    definitions: {
      retention_classes: [...retentionMap.values()],
      error_codes: [...errorCodes],
      run_limits: [...runLimitMap.values()],
      tasks: tasksDto,
      workflows: workflowsDto,
      workflow_versions: workflowVersionsDto,
      code_schedules: codeSchedulesDto,
      cluster_settings: serializeClusterSettings(options?.cluster),
    },
    queues: queuesDto,
    task_checks: taskChecksDto,
    body_scans: bodyScansDto,
    blueprints: blueprintsDto,
    host_problems: hostProblemsDto,
  };

  const codeManifestDto = {
    tasks: registeredTaskNames,
    database_steps: registeredDbStepNames,
    durable_workflows: durableManifestEntries,
    graph_workflows: graphManifestEntries,
    value_types: valueTypeOwners,
    child_start_hooks: [],
    has_value_codec: options?.valueCodec !== undefined,
  };

  return {
    bundleJson: JSON.stringify(bundleDto),
    codeManifestJson: JSON.stringify(codeManifestDto),
    registeredTaskNames,
    registeredDbStepNames,
    registeredDurableKeys,
    registeredGraphKeys,
  };
}

/** Serialize `Database` settings into `DatabaseDto` JSON. */
export function serializeDatabaseConfig(database: Database): Record<string, unknown> {
  return {
    url: database.url,
    pooler_session_url: database.poolerSessionUrl ?? null,
    pool_size: database.poolSize ?? CLIENT_DEFAULTS.database.poolSize,
    acquire_timeout_us: durationOrDefaultUs(
      database.acquireTimeout,
      CLIENT_DEFAULTS.database.acquireTimeoutSeconds,
    ),
    recycle_after_us: durationOrDefaultUs(
      database.recycleAfter,
      CLIENT_DEFAULTS.database.recycleAfterSeconds,
    ),
    tcp_user_timeout_us: durationOrDefaultUs(
      database.tcpUserTimeout,
      CLIENT_DEFAULTS.database.tcpUserTimeoutSeconds,
    ),
  };
}

/** Serialize `Horsies.create` configuration into `ClientConfigDto` JSON. */
export function serializeClientConfig(
  config: {
    readonly database: Database;
    readonly worker?: Worker | undefined;
    readonly scheduler?: Scheduler | undefined;
    readonly appDatabases?: readonly AppDatabase[] | undefined;
    readonly telemetry?: Telemetry | undefined;
    readonly refuseSendsAndStarts?: boolean | undefined;
  },
  definitions: Definitions,
): string {
  const appDatabases: Record<string, unknown> = {};

  if (config.appDatabases !== undefined) {
    for (const entry of config.appDatabases) {
      const wake =
        entry.relayWake.kind === "LISTEN_ON_DATABASE_URL"
          ? { kind: "LISTEN_ON_DATABASE_URL" }
          : entry.relayWake.kind === "LISTEN_ON_SESSION_URL"
            ? { kind: "LISTEN_ON_SESSION_URL", session_url: entry.relayWake.url }
            : { kind: "POLL", every_micros: durationToMicros(entry.relayWake.every) };

      appDatabases[entry.name] = {
        kind: "SEPARATE",
        url: entry.url,
        schema: entry.schema ?? "public",
        relay_wake: wake,
      };
    }
  }

  let workerDto: unknown = null;

  if (config.worker !== undefined) {
    const w = config.worker;
    // SAFETY: runtime check and wire contract guarantee this narrowed type.
    const defs = definitions as unknown as DefinitionsInternal;
    const queueSet = new Map<string, QueueInternal>();

    for (const t of defs._tasks) {
      if (t._kind === "TASK") {
        const qi = (/* SAFETY: public branded handle was constructed by this package with its internal metadata. */ t._definition as TaskDefinitionInternal<unknown, unknown, unknown>)._execution
          ._queue;

        queueSet.set(qi.name, qi);
      }
    }

    for (const wf of defs._workflows) {
      const qi = wf._definition._execution._queue;

      queueSet.set(qi.name, qi);
    }

    const serializeShared = (
      s: Worker["sharedAsync"] | Worker["sharedThread"],
    ): Record<string, unknown> | null => {
      if (s === undefined) {
        return null;
      }

      return {
        count: s.count,
        seats_per_process: s.seatsPerProcess,
        max_drain_time_us: durationToMicros(s.maxDrainTime),
        database_step_connections: s.databaseStepConnections ?? null,
        recycle_after_count: s.recycleAfterCount ?? null,
        recycle_above_memory_bytes: s.recycleAboveMemoryBytes ?? null,
      };
    };

    const childStartTimeoutUs =
      w.childProcessStart !== undefined ? durationToMicros(w.childProcessStart.maxDuration) : null;

    workerDto = {
      name: w.name,
      queues: [...queueSet.values()].map((q) => ({
        name: q.name,
        priority: q._priority,
        cap: q._cap._limit,
      })),
      launch: {
        command: {
          program: process.execPath,
          args: process.argv.slice(1),
        },
        preload: null,
        log_level: "INFO",
      },
      isolated:
        w.isolated !== undefined
          ? {
              count: w.isolated.count,
              recycle_after_count: w.isolated.recycleAfterCount ?? null,
              recycle_above_memory_bytes: w.isolated.recycleAboveMemoryBytes ?? null,
            }
          : null,
      shared_async: serializeShared(w.sharedAsync),
      shared_thread: serializeShared(w.sharedThread),
      workflows:
        w.workflows !== undefined
          ? {
              wake_up_crash_limit: w.workflows.wakeUpCrashLimit,
              wake_up_time_limit_us: durationOrDefaultUs(
                w.workflows.wakeUpTimeLimit,
                CLIENT_DEFAULTS.workflowPolicy.wakeUpTimeLimitSeconds,
              ),
              wake_up_time_slice_us: durationOrDefaultUs(
                w.workflows.wakeUpTimeSlice,
                CLIENT_DEFAULTS.workflowPolicy.wakeUpTimeSliceSeconds,
              ),
              linger_us: durationOrDefaultUs(
                w.workflows.linger,
                CLIENT_DEFAULTS.workflowPolicy.lingerSeconds,
              ),
            }
          : null,
      prefetch_buffer: w.prefetchBuffer ?? 0,
      child_process_start_timeout_us: childStartTimeoutUs,
      claim_lease_us: durationOrDefaultUs(
        w.claimLease,
        CLIENT_DEFAULTS.worker.claimLeaseSeconds,
      ),
      beat_interval_us: durationOrDefaultUs(
        w.beatInterval,
        CLIENT_DEFAULTS.worker.beatIntervalSeconds,
      ),
      self_stop_after_us: durationOrDefaultUs(
        w.selfStopAfter,
        CLIENT_DEFAULTS.worker.selfStopAfterSeconds,
      ),
      liveness_margin_us: durationOrDefaultUs(
        w.livenessMargin,
        CLIENT_DEFAULTS.worker.livenessMarginSeconds,
      ),
      shutdown_wait_limit_us: durationOrDefaultUs(
        w.shutdownWaitLimit,
        CLIENT_DEFAULTS.worker.shutdownWaitLimitSeconds,
      ),
      parent_cpu: w.parentCpu ?? "SHARED",
    };
  }

  const schedulerDto =
    config.scheduler !== undefined
      ? {
          check_interval_us: durationOrDefaultUs(
            config.scheduler.checkInterval,
            CLIENT_DEFAULTS.scheduler.checkIntervalSeconds,
          ),
        }
      : null;

  const telemetryDto = {
    logs: config.telemetry?.logs ?? "TEXT",
    metrics_port: config.telemetry?.metricsPort ?? null,
    otlp_trace: config.telemetry?.otlpTraceEndpoint ?? null,
  };

  return JSON.stringify({
    database: serializeDatabaseConfig(config.database),
    app_databases: appDatabases,
    worker: workerDto,
    scheduler: schedulerDto,
    telemetry: telemetryDto,
    sends_and_starts_allowed: !(config.refuseSendsAndStarts ?? false),
  });
}

/** The graph version that an implementation is, or `undefined` for a durable function. */
function graphOf(impl: WorkflowImplementationInternal): GraphDefinitionInternal<unknown, unknown> | undefined {
  // SAFETY: `_graphBody` is set only by the implementation of a graph; its definition is the graph definition.
  return impl._graphBody === undefined ? undefined : (impl._definition as GraphDefinitionInternal<unknown, unknown>);
}

/** The child graphs that the builder of `run` starts with no wait and no bound input. Effects: runs the builder. */
function childStartsOfRun(run: NestedGraphRun, impls: readonly WorkflowImplementationInternal[]): ChildStarts {
  const impl = impls.find((candidate) => candidate._definition.name === run.workflowName && candidate._definition.version === run.version);
  const graph = impl === undefined ? undefined : graphOf(impl);

  if (impl === undefined || graph === undefined || impl._graphBody === undefined) {
    return "NOT_FOLLOWED";
  }

  try {
    const blueprint = buildGraphBlueprintJson(
      impl._graphBody,
      fromWireJsonValue(graph._signature.input, JSON.parse(run.inputJson)),
      { kind: "SENT_BY_CALLER" },
      { kind: "SENT_BY_CALLER" },
    );

    // SAFETY: the blueprint is the JSON text that `buildGraphBlueprintJson` wrote.
    const parsed = JSON.parse(blueprint) as {
      readonly nodes: readonly {
        readonly waits_for: unknown;
        readonly body: {
          readonly CHILD_WORKFLOW?: {
            readonly workflow_name: string;
            readonly version: number;
            readonly static_input_json: string | null;
            readonly input_bindings: readonly unknown[];
          };
        };
      }[];
    };

    const starts: NestedGraphRun[] = [];

    for (const node of parsed.nodes) {
      const child = node.body.CHILD_WORKFLOW;

      if (child !== undefined && node.waits_for === null && child.input_bindings.length === 0 && child.static_input_json !== null) {
        starts.push({ workflowName: child.workflow_name, version: child.version, inputJson: child.static_input_json });
      }
    }

    return starts;
  } catch {
    // The builder run of the check input reports its own failure.
    return "NOT_FOLLOWED";
  }
}

/** `CHILD_NESTING_CANNOT_END` for each check input of each graph whose child starts never reach an end. */
function childNestingProblems(impls: readonly WorkflowImplementationInternal[]): readonly BodyCheckProblem[] {
  const problems: BodyCheckProblem[] = [];

  for (const impl of impls) {
    const graph = graphOf(impl);

    if (graph === undefined || impl._graphBody === undefined) {
      continue;
    }

    for (const [index, checkInput] of impl._graphBody.checkInputs.entries()) {
      const walked = walkChildNesting(
        { workflowName: graph.name, version: graph.version, inputJson: staticInputJsonOf(checkInput) },
        (run) => childStartsOfRun(run, impls),
      );

      if (walked.kind === "CANNOT_END") {
        problems.push({
          code: "CHILD_NESTING_CANNOT_END",
          subject: { kind: "CHECK_INPUT", name: graph.name, version: graph.version, index },
          detail: `unbounded child graph nesting at ${walked.at.workflowName} version ${walked.at.version}`,
        });
      }
    }
  }

  return problems;
}
