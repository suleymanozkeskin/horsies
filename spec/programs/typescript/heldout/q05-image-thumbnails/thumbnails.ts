import {
  AllOf,
  Definitions,
  Duration,
  Perennial,
  Once,
  PROCESS_LOSS_CODES,
  Queue,
  Retention,
  Retry,
  RunDeadline,
  WorkflowRunId,
  check,
  defineError,
  defineGraph,
  defineTask,
  err,
  h,
  implement,
  ok,
  outcomesOf,
} from "perennial-engine";
import type { NodeSkipped, Reason, TaskResult } from "perennial-engine";
import type { NodeEndReason } from "perennial-engine/sets";
import type { ImageProcessor, ManifestStore } from "./clients.js";
import {
  THUMBNAIL_SIZES,
  assertNever,
  thumbnailNodeId,
  type SizeStepReport,
  type StepDiagnosticOutcome,
  type ThumbnailEntry,
  type UploadRequest,
  type UploadWaitOutcome,
} from "./domain.js";

export const mediaQueue = Queue("media", { priority: 30 });

export const ImageCorrupt = defineError(
  "IMAGE_CORRUPT",
  h.object({ reason: h.string() }),
);

export const StorageUnavailable = defineError(
  "STORAGE_UNAVAILABLE",
  h.object({ detail: h.string() }),
);

type MakeThumbError = h.infer<typeof ImageCorrupt> | h.infer<typeof StorageUnavailable>;

const sizeSchema = h.enumOf(THUMBNAIL_SIZES);

const makeThumbInputSchema = h.object({
  uploadId: h.string(),
  sourceKey: h.string(),
  size: sizeSchema,
});

const makeThumbOutputSchema = h.object({
  size: sizeSchema,
  objectKey: h.string(),
  widthPx: h.int(),
  heightPx: h.int(),
});

type MakeThumbOutput = h.infer<typeof makeThumbOutputSchema>;

const makeThumbRetry = Retry.exponential({
  maxAttempts: 4,
  base: Duration.seconds(2),
  maxDelay: Duration.seconds(30),
  jitterPct: 20,
  on: [StorageUnavailable, "TASK_TIMEOUT", ...PROCESS_LOSS_CODES],
});

export const makeThumbnail = defineTask({
  name: "make_thumbnail",
  input: makeThumbInputSchema,
  output: makeThumbOutputSchema,
  errors: [ImageCorrupt, StorageUnavailable],
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(15),
  timeout: Duration.seconds(30),
  queue: mediaQueue,
  retry: makeThumbRetry,
  retention: Retention.days(30),
});

const thumbEntrySchema = h.object({
  size: sizeSchema,
  status: h.enumOf(["READY", "MISSING"]),
  objectKey: h.optional(h.string()),
  failureReason: h.optional(h.string()),
});

const manifestSchema = h.object({
  uploadId: h.string(),
  entries: h.array(thumbEntrySchema),
});

type Manifest = h.infer<typeof manifestSchema>;

const writeManifestInputSchema = h.object({
  uploadId: h.string(),
  sizes: h.array(sizeSchema),
  outcomes: h.array(h.nodeOutcome(makeThumbnail)),
});

const manifestRetry = Retry.exponential({
  maxAttempts: 4,
  base: Duration.seconds(1),
  maxDelay: Duration.seconds(20),
  jitterPct: 10,
  on: ["TASK_TIMEOUT", ...PROCESS_LOSS_CODES],
});

export const writeThumbnailManifest = defineTask({
  name: "write_thumbnail_manifest",
  input: writeManifestInputSchema,
  output: manifestSchema,
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(15),
  timeout: Duration.seconds(15),
  queue: mediaQueue,
  retry: manifestRetry,
  retention: Retention.days(30),
});

const uploadInputSchema = h.object({
  uploadId: h.string(),
  sourceKey: h.string(),
});

export const generateThumbnails = defineGraph({
  name: "generate_thumbnails",
  version: 1,
  input: uploadInputSchema,
  output: manifestSchema,
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(10)),
  queue: mediaQueue,
  retention: Retention.days(30),
});

export function buildThumbnailDefinitions(
  processor: ImageProcessor,
  store: ManifestStore,
): Definitions {
  const makeThumbImpl = implement(
    makeThumbnail,
    async (attempt, input): Promise<TaskResult<MakeThumbOutput, MakeThumbError>> => {
      const res = await processor.resize(input.sourceKey, input.size, attempt.operationKey);
      switch (res.kind) {
        case "RESIZED":
          return ok({
            size: input.size,
            objectKey: res.objectKey,
            widthPx: res.widthPx,
            heightPx: res.heightPx,
          });
        case "CORRUPT_FILE":
          return err(ImageCorrupt({ reason: res.reason }));
        case "STORAGE_UNAVAILABLE":
          return err(StorageUnavailable({ detail: res.detail }));
        default:
          return assertNever(res);
      }
    },
  );

  const writeManifestImpl = implement(
    writeThumbnailManifest,
    async (attempt, input): Promise<TaskResult<Manifest>> => {
      const entries: ThumbnailEntry[] = [];
      for (let i = 0; i < input.sizes.length; i += 1) {
        const size = input.sizes[i];
        const outcome = input.outcomes[i];
        if (size === undefined || outcome === undefined) {
          continue;
        }
        switch (outcome.kind) {
          case "COMPLETED":
            entries.push({
              size,
              status: "READY",
              objectKey: outcome.value.objectKey,
              failureReason: undefined,
            });
            break;
          case "IMAGE_CORRUPT":
            entries.push({
              size,
              status: "MISSING",
              objectKey: undefined,
              failureReason: `IMAGE_CORRUPT: ${outcome.reason}`,
            });
            break;
          case "STORAGE_UNAVAILABLE":
            entries.push({
              size,
              status: "MISSING",
              objectKey: undefined,
              failureReason: `STORAGE_UNAVAILABLE: ${outcome.detail}`,
            });
            break;
          case "NOT_COMPLETED":
            entries.push({
              size,
              status: "MISSING",
              objectKey: undefined,
              failureReason: notCompletedReason(outcome.reason),
            });
            break;
          case "NODE_NOT_ENDED":
            entries.push({ size, status: "MISSING", objectKey: undefined, failureReason: `NODE_NOT_ENDED: ${outcome.node}` });
            break;
          default:
            return assertNever(outcome);
        }
      }

      await store.saveManifest(input.uploadId, entries, attempt.operationKey);
      return ok({ uploadId: input.uploadId, entries });
    },
  );

  const graphImpl = implement(generateThumbnails, {
    checkInputs: [{ uploadId: "check-upload-1", sourceKey: "uploads/check.png" }],
    build(g, input) {
      const thumbNodes = THUMBNAIL_SIZES.map((size) =>
        g.task(thumbnailNodeId(size), makeThumbnail, {
          uploadId: input.uploadId,
          sourceKey: input.sourceKey,
          size,
        }),
      );

      const [firstThumb, ...otherThumbs] = thumbNodes;
      const allEnded =
        firstThumb === undefined ? undefined : AllOf([firstThumb.ended(), ...otherThumbs.map((n) => n.ended())]);
      const manifestNode = g.task(
        "write_manifest",
        writeThumbnailManifest,
        {
          uploadId: input.uploadId,
          sizes: THUMBNAIL_SIZES,
          outcomes: outcomesOf(thumbNodes),
        },
        { waitsFor: allEnded },
      );

      return g.end({
        output: manifestNode,
        completesWhen: AllOf([manifestNode]),
      });
    },
  });

  return Definitions({
    tasks: [makeThumbImpl, writeManifestImpl],
    workflows: [graphImpl],
  });
}

/** The manifest text of a node that ended with no value and no declared error. */
function notCompletedReason(reason: NodeEndReason | NodeSkipped): string {
  switch (reason.kind) {
    case "BUILT_IN_FAILURE":
      return `BUILT_IN_FAILURE:${reason.code} (${reason.detail})`;
    case "CANCELLED":
      return `CANCELLED:${reason.code}`;
    case "DEADLINE_PASSED":
      return `DEADLINE_PASSED:${reason.code}`;
    case "FAILED_OUTCOME_RETURNED":
      return `FAILED_OUTCOME_RETURNED:${reason.code}`;
    case "NODE_SKIPPED":
      return `NODE_SKIPPED:${reason.node}`;
    default:
      return assertNever(reason);
  }
}

export function createThumbnailApp(
  databaseUrl: string,
  processor: ImageProcessor,
  store: ManifestStore,
): Perennial {
  const defs = buildThumbnailDefinitions(processor, store);
  const checked = check(defs);
  switch (checked.kind) {
    case "OK":
      break;
    case "ERR":
      throw new Error(`Invalid thumbnail config: ${checked.error.problems[0].code}`);
    default:
      return assertNever(checked);
  }

  const created = Perennial.create(defs, {
    database: { url: databaseUrl },
    worker: {
      name: "thumbnail-worker",
      sharedAsync: { count: 2, seatsPerProcess: 8, maxDrainTime: Duration.seconds(30) },
      workflows: { wakeUpCrashLimit: 3 },
    },
  });
  switch (created.kind) {
    case "OK":
      return created.value;
    case "ERR":
      throw new Error(`Invalid worker config: ${created.error.problems[0].code}`);
    default:
      return assertNever(created);
  }
}

function formatReason(reason: Reason): string {
  return `${reason.kind}:${reason.code} (${reason.retry}) - ${reason.detail}`;
}

export async function processUploadAndWait(
  app: Perennial,
  upload: UploadRequest,
): Promise<UploadWaitOutcome> {
  const key = Once(`upload-thumbs:${upload.uploadId}`, { keep: Duration.days(7) });
  const started = await app.startKeyed(generateThumbnails, upload, { key });

  let runRef;
  switch (started.kind) {
    case "STARTED":
    case "ALREADY_STARTED":
      runRef = started.run;
      break;
    case "MAYBE_KEYED_STARTED": {
      // A keyed start is repaired by the same call again.
      const again = await app.startKeyed(generateThumbnails, upload, { key });
      switch (again.kind) {
        case "STARTED":
        case "ALREADY_STARTED":
          runRef = again.run;
          break;
        case "KEY_CONFLICT":
          return { kind: "FAILED", runId: "", reason: keyConflictReason(again.run.id.toText()) };
        case "NOT_STARTED":
        case "MAYBE_KEYED_STARTED":
          return { kind: "FAILED", runId: "", reason: formatReason(again.reason) };
        default:
          return assertNever(again);
      }
      break;
    }
    case "KEY_CONFLICT":
      return { kind: "FAILED", runId: "", reason: keyConflictReason(started.run.id.toText()) };
    case "NOT_STARTED":
      return { kind: "FAILED", runId: "", reason: formatReason(started.reason) };
    default:
      return assertNever(started);
  }

  const runId = runRef.id.toText();
  const waited = await app.wait(runRef, { maxWait: Duration.seconds(30) });
  switch (waited.kind) {
    case "COMPLETED":
      return { kind: "COMPLETED", runId, manifest: waited.value };
    case "STILL_OPEN":
      return { kind: "TIMED_OUT", runId, state: waited.state };
    case "NOT_COMPLETED":
      switch (waited.reason.kind) {
        case "BUILT_IN_FAILURE":
          return { kind: "FAILED", runId, reason: `${waited.reason.code}: ${waited.reason.detail}` };
        case "CANCELLED":
          return { kind: "FAILED", runId, reason: `CANCELLED:${waited.reason.code}` };
        case "DEADLINE_PASSED":
          return { kind: "FAILED", runId, reason: `DEADLINE_PASSED:${waited.reason.code}` };
        case "FAILED_OUTCOME_RETURNED":
          return { kind: "FAILED", runId, reason: `FAILED_OUTCOME_RETURNED:${waited.reason.code}` };
        case "END_JOIN_NOT_MET":
          return { kind: "FAILED", runId, reason: `END_JOIN_NOT_MET: ${waited.reason.notCompleted.join(", ")}` };
        default:
          return waited.reason satisfies never;
      }
    case "NOT_READ":
      return { kind: "FAILED", runId, reason: formatReason(waited.reason) };
    default:
      return assertNever(waited);
  }
}

function keyConflictReason(otherRunId: string): string {
  return `KEY_CONFLICT: the key names another request (run ${otherRunId})`;
}

export async function inspectThumbnailFailures(
  app: Perennial,
  rawRunId: string,
): Promise<StepDiagnosticOutcome> {
  const parsed = WorkflowRunId.parse(rawRunId);
  switch (parsed.kind) {
    case "OK":
      break;
    case "ERR":
      return { kind: "ERROR", reason: formatReason(parsed.error) };
    default:
      return assertNever(parsed);
  }

  const ref = generateThumbnails.ref(parsed.value);
  const reports: SizeStepReport[] = [];

  for (const size of THUMBNAIL_SIZES) {
    const nodeId = thumbnailNodeId(size);
    const stepRes = await app.step(ref, nodeId, makeThumbnail);
    switch (stepRes.kind) {
      case "FOUND": {
        const outcome = stepRes.value.outcome;
        if (outcome === undefined) {
          reports.push({ size, nodeId, status: "PENDING", detail: "step has not ended" });
          break;
        }
        switch (outcome.kind) {
          case "COMPLETED":
            reports.push({ size, nodeId, status: "COMPLETED", detail: outcome.value.objectKey });
            break;
          case "IMAGE_CORRUPT":
            reports.push({ size, nodeId, status: "FAILED", detail: `IMAGE_CORRUPT: ${outcome.reason}` });
            break;
          case "STORAGE_UNAVAILABLE":
            reports.push({ size, nodeId, status: "FAILED", detail: `STORAGE_UNAVAILABLE: ${outcome.detail}` });
            break;
          case "NOT_COMPLETED":
            switch (outcome.reason.kind) {
              case "BUILT_IN_FAILURE":
                reports.push({
                  size,
                  nodeId,
                  status: "FAILED",
                  detail: `${outcome.reason.code}: ${outcome.reason.detail}`,
                });
                break;
              case "CANCELLED":
                reports.push({ size, nodeId, status: "FAILED", detail: `CANCELLED:${outcome.reason.code}` });
                break;
              case "DEADLINE_PASSED":
                reports.push({ size, nodeId, status: "FAILED", detail: `DEADLINE_PASSED:${outcome.reason.code}` });
                break;
              case "FAILED_OUTCOME_RETURNED":
                reports.push({ size, nodeId, status: "FAILED", detail: `FAILED_OUTCOME_RETURNED:${outcome.reason.code}` });
                break;
              case "NODE_SKIPPED":
                reports.push({ size, nodeId, status: "FAILED", detail: "NODE_SKIPPED" });
                break;
              default:
                return outcome.reason satisfies never;
            }
            break;
          default:
            return assertNever(outcome);
        }
        break;
      }
      case "NOT_READ":
        switch (stepRes.reason.kind) {
          case "GRAPH_NOT_BUILT_YET":
            reports.push({ size, nodeId, status: "PENDING", detail: stepRes.reason.kind });
            break;
          case "STEP_NOT_IN_GRAPH":
          case "VALUE_ERASED":
          case "RUN_NOT_FOUND":
          case "RUN_DROPPED_BY_RETENTION":
          case "RUN_DROPPED_OUTSIDE_RETENTION":
          case "RUN_NOT_FOUND_MAY_STILL_COMMIT":
          case "RUN_OF_ANOTHER_DEFINITION":
          case "INVALID_CALL":
          case "DEPLOY_ERROR":
          case "TRANSIENT_ERROR":
            return { kind: "ERROR", reason: `${nodeId}: ${formatReason(stepRes.reason)}` };
          default:
            return assertNever(stepRes.reason);
        }
        break;
      default:
        return assertNever(stepRes);
    }
  }

  return { kind: "REPORT", runId: ref.id.toText(), sizes: reports };
}
