// Task attempt runtime (`Attempt`, `OutputWriter`) wired through `NativeCoreAttempt.runWire` and
// `_catalog/wire_ops.ts`. `attempt.app` is built by the app factory that `registerNoWaitAppFactory` receives.
//
// `publish` and `output.write` give no outcome. A failure of one is recorded in `progressFailures` of the attempt and
// the body goes on. Recording the failure in the core waits for the core package that adds the progress record.

import { decodeRefusalRecord } from "../_catalog/wire_common.ts";
import {
  decodePublishFromAttemptAnswer,
  decodeReadPublishedFromAttemptAnswer,
  decodeWriteOutputAnswer,
  encodePublishFromAttempt,
  encodeReadPublishedFromAttempt,
  encodeWriteOutput,
} from "../_catalog/wire_ops.ts";
import { makeOutcome } from "../api/outcomes.ts";
import type { LedgerSlot, OutcomeLedger } from "../api/outcomes.ts";
import { unwrapAsync, unwrapSync } from "./bridge.ts";
import type { NativeCoreAttempt } from "./bridge.ts";
import type { PublishedValueInternal } from "./definitions.ts";
import { makeTaskRunIdFromWire, makeWorkerId, taskRunIdToUuid } from "./ids.ts";
import { HorsiesDefect, makeValueUnreadable, refusalFromRecord } from "./results.ts";
import type { WireRefusal } from "./results.ts";
import {
  decodeSchemaBytes,
  encodeSchemaBytes,
  unwrapStoredValueBytes,
} from "./schema.ts";
import type {
  Attempt,
  NoStopRequest,
  Definitions,
  NoWaitApp,
  NotPublishedYet,
  NotRead,
  Origin,
  OutputWriter,
  Published,
  PublishedValue,
  RanOnTestRuntime,
  ReadPublishedFaults,
  StopCause,
  StopRequested,
  TaskRunId,
  ValueCodec,
  ValueErased,
  WorkerId,
} from "./types.ts";
import { microsToDate, parseOriginJson } from "./wire_convert.ts";

/** Builds the `attempt.app` of one attempt: the write calls and the commands over the attempt's own wire, with the
 * outcomes registered in the ledger of the body. The app module registers it. */
export type NoWaitAppFactory = (
  transport: NativeCoreAttempt,
  ledger: OutcomeLedger,
  context: { readonly definitions: Definitions; readonly valueCodec: ValueCodec | undefined },
) => NoWaitApp;

let noWaitAppFactory: NoWaitAppFactory | undefined;

/** Registers the factory of `attempt.app`. Called once, at load, by the module that owns the write calls. */
export function registerNoWaitAppFactory(factory: NoWaitAppFactory): void {
  noWaitAppFactory = factory;
}

/** A failure of `publish` or `output.write` that the body does not see. */
export interface ProgressFailure {
  readonly call: "PUBLISH" | "WRITE_OUTPUT";
  readonly reason: WireRefusal;
}

/** The wire codes of a progress call that no code of the body can cause: the call is a defect of the code. */
const PROGRESS_DEFECT_CODES: ReadonlySet<string> = new Set(["OUTPUT_AFTER_LIMIT", "INLINE_STEP_HAS_NO_OUTPUT"]);

/** What a progress call does with a refusal: it is a defect, a retention slot that does not exist yet, or recorded. */
type ProgressRefusalVerdict =
  | { readonly kind: "TRY_NEXT_RETENTION_CLASS" }
  | { readonly kind: "RECORDED"; readonly failure: ProgressFailure };

function judgeProgressRefusal(call: ProgressFailure["call"], refusal: WireRefusal): ProgressRefusalVerdict {
  if (refusal.kind === "DEFECT" && PROGRESS_DEFECT_CODES.has(refusal.wireCode)) {
    throw new HorsiesDefect(call === "PUBLISH" ? "attempt.publish" : "output.write", `${refusal.wireCode}: ${refusal.detail}`);
  }

  if (refusal.kind === "DEFECT" && refusal.wireCode === "ATTEMPT_LOST_CLAIM") {
    const detail = refusal.detail.toLowerCase();

    if (detail.includes("does not exist") || detail.includes("not found")) {
      return { kind: "TRY_NEXT_RETENTION_CLASS" };
    }
  }

  return { kind: "RECORDED", failure: { call, reason: refusal } };
}

const RETENTION_CLASS_CANDIDATES: readonly number[] = [1, 2, 3, 4, 5, 6, 7, 8];

function retentionCandidates(resolved: number): readonly number[] {
  return resolved >= 1 ? [resolved] : RETENTION_CLASS_CANDIDATES;
}

/** The fencing token of a claimed attempt. The bridge sets it for every attempt (`bridge/src/attempt.rs`); a missing one is a defect. */
export function requiredFencingToken(token: bigint | number | null | undefined): number {
  if (token === null || token === undefined) {
    throw new HorsiesDefect("attempt.metadata", "core fact missing: the metadata of an attempt has no fencing token");
  }

  return Number(token);
}

class AttemptOutputWriter implements OutputWriter {
  readonly #native: NativeCoreAttempt;
  readonly #taskRunUuid: string;
  readonly #failures: ProgressFailure[];
  #resolvedRetention: number;
  #nextSeq = 1;

  constructor(
    nativeAttempt: NativeCoreAttempt,
    taskRunUuid: string,
    retentionClassId: number,
    failures: ProgressFailure[],
  ) {
    this.#native = nativeAttempt;
    this.#taskRunUuid = taskRunUuid;
    this.#resolvedRetention = retentionClassId >= 1 ? retentionClassId : 0;
    this.#failures = failures;
  }

  async write(chunk: Uint8Array): Promise<void> {
    const seq = this.#nextSeq;

    for (const retentionClass of retentionCandidates(this.#resolvedRetention)) {
      const call = encodeWriteOutput({ run: { id: this.#taskRunUuid, retentionClass }, seq, chunk });
      const reply = await unwrapAsync("CoreAttempt.runWire", () => this.#native.runWire(call.meta, call.values));

      if (reply.answered) {
        decodeWriteOutputAnswer(reply.meta, reply.values);
        this.#resolvedRetention = retentionClass;
        this.#nextSeq += 1;

        return;
      }

      const verdict = judgeProgressRefusal("WRITE_OUTPUT", refusalFromRecord(decodeRefusalRecord(reply.meta)));

      if (verdict.kind === "RECORDED") {
        this.#failures.push(verdict.failure);

        return;
      }
    }
  }
}

function mapStopCause(raw: string): StopCause {
  switch (raw) {
    case "TIMEOUT":
      return "TIMEOUT_PASSED";
    case "CANCELLED":
      return "TASK_RUN_CANCEL";
    case "WORKER_SHUTDOWN":
      return "WORKER_DRAINING";
    case "TASK_RUN_CANCEL":
    case "TASK_RUN_CANCEL_BY_RUN":
    case "WORKFLOW_RUN_ENDING":
    case "STOPPED_BY_WORKFLOW_CODE":
    case "TIMEOUT_PASSED":
    case "WAKE_UP_TIME_LIMIT":
    case "WORKER_DRAINING":
    case "CLAIM_LOST":
      return raw;
    default:
      return "TASK_RUN_CANCEL";
  }
}

/** The worker of an attempt that the test runtime ran: no worker process claimed it. */
const RAN_ON_TEST_RUNTIME: RanOnTestRuntime = Object.freeze({ kind: "RAN_ON_TEST_RUNTIME" });

class TaskAttemptRuntime implements Attempt {
  readonly output: OutputWriter;
  readonly operationKey: string;
  readonly fencingToken: number;
  readonly app: NoWaitApp;
  readonly run: TaskRunId;
  readonly number: number;
  readonly worker: WorkerId | RanOnTestRuntime;
  readonly origin: Origin;
  readonly rootOrigin: Origin;
  /** The failures of `publish` and `output.write` of this attempt, in order. */
  readonly progressFailures: ProgressFailure[] = [];

  readonly #native: NativeCoreAttempt;
  readonly #taskRunUuid: string;
  readonly #valueCodec: ValueCodec | undefined;
  readonly #ledger: LedgerSlot;
  #resolvedRetention: number;

  constructor(
    nativeAttempt: NativeCoreAttempt,
    valueCodec: ValueCodec | undefined,
    ledger: OutcomeLedger,
    definitions: Definitions,
  ) {
    if (noWaitAppFactory === undefined) {
      throw new HorsiesDefect("attempt.app", "no factory of the attempt app is registered");
    }

    this.#native = nativeAttempt;
    this.#valueCodec = valueCodec;
    this.#ledger = ledger;
    const meta = unwrapSync("CoreAttempt.metadata", () => nativeAttempt.metadata());
    this.run = makeTaskRunIdFromWire(meta.taskRunId);
    this.#taskRunUuid = taskRunIdToUuid(this.run);
    this.operationKey = meta.operationKey;
    this.fencingToken = requiredFencingToken(meta.fencingToken);
    this.number = meta.attempt;
    this.worker = meta.workerId === null || meta.workerId === undefined ? RAN_ON_TEST_RUNTIME : makeWorkerId(meta.workerId);
    this.origin = parseOriginJson(meta.originJson);
    this.rootOrigin = parseOriginJson(meta.rootOriginJson);
    this.#resolvedRetention = meta.retentionClassId >= 1 ? meta.retentionClassId : 0;
    this.output = new AttemptOutputWriter(
      nativeAttempt,
      this.#taskRunUuid,
      meta.retentionClassId,
      this.progressFailures,
    );
    this.app = noWaitAppFactory(nativeAttempt, ledger, { definitions, valueCodec });
  }

  stopRequest(): StopRequested | NoStopRequest {
    const raw = unwrapSync("CoreAttempt.stopRequest", () => this.#native.stopRequest());

    if (raw === null || raw === undefined) {
      return makeOutcome("NO_STOP_REQUEST", {}, this.#ledger, "attempt.stopRequest");
    }

    return makeOutcome(
      "STOP_REQUESTED",
      { cause: mapStopCause(raw.cause), requestedAt: microsToDate(Number(raw.requestedAtUs)) },
      this.#ledger,
      "attempt.stopRequest",
    );
  }

  async publish<V>(published: PublishedValue<V>, value: NoInfer<V>): Promise<void> {
    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const pub = published as PublishedValueInternal<V>;
    const encoded = encodeSchemaBytes(pub._schema, value);

    if (!encoded.ok) {
      throw new HorsiesDefect("attempt.publish", `the value does not match the schema of ${pub.name}: ${encoded.error.message}`);
    }

    const encodedValue = encoded.value;

    for (const retentionClass of retentionCandidates(this.#resolvedRetention)) {
      const call = encodePublishFromAttempt({
        run: { id: this.#taskRunUuid, retentionClass },
        name: pub.name,
        value: encodedValue,
      });

      const reply = await unwrapAsync("CoreAttempt.runWire", () => this.#native.runWire(call.meta, call.values));

      if (reply.answered) {
        decodePublishFromAttemptAnswer(reply.meta, reply.values);
        this.#resolvedRetention = retentionClass;

        return;
      }

      const verdict = judgeProgressRefusal("PUBLISH", refusalFromRecord(decodeRefusalRecord(reply.meta)));

      if (verdict.kind === "RECORDED") {
        this.progressFailures.push(verdict.failure);

        return;
      }
    }
  }

  async readPublished<V>(
    published: PublishedValue<V>,
  ): Promise<Published<V> | NotPublishedYet | NotRead<ValueErased | ReadPublishedFaults>> {
    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const pub = published as PublishedValueInternal<V>;
    const retentionClass = this.#resolvedRetention >= 1 ? this.#resolvedRetention : 1;
    const subject = "attempt.readPublished";

    const call = encodeReadPublishedFromAttempt({
      run: { id: this.#taskRunUuid, retentionClass },
      name: pub.name,
    });

    const reply = await unwrapAsync("CoreAttempt.runWire", () => this.#native.runWire(call.meta, call.values));

    if (!reply.answered) {
      const refusal = refusalFromRecord(decodeRefusalRecord(reply.meta));

      if (refusal.kind === "DEFECT" || refusal.kind === "KEY_CONFLICT" || refusal.kind === "SCHEDULE_NAME_TAKEN") {
        throw new HorsiesDefect(subject, `the core refused the read with ${refusal.kind}: ${refusal.detail}`);
      }

      // SAFETY: the profile `read_published` of the core catalog allows only these reasons for this call.
      return makeOutcome("NOT_READ", { reason: refusal }, this.#ledger, subject) as NotRead<
        ValueErased | ReadPublishedFaults
      >;
    }

    const ans = decodeReadPublishedFromAttemptAnswer(reply.meta, reply.values);

    if (ans.kind === "not_published_yet") {
      return makeOutcome("NOT_PUBLISHED_YET", {}, this.#ledger, subject);
    }

    const unwrapped = unwrapStoredValueBytes(ans.value, this.#valueCodec, "PUBLISHED_VALUE", this.run);

    if (!unwrapped.ok) {
      const valueErased: ValueErased = {
        kind: "VALUE_ERASED",
        code: "VALUE_ERASED",
        retry: "NEVER",
        subject: { call: "READ_PUBLISHED" },
        detail: "published value erased by value codec",
      };

      return makeOutcome("NOT_READ", { reason: valueErased }, this.#ledger, subject);
    }

    const decoded = decodeSchemaBytes(pub._schema, unwrapped.bytes);

    if (!decoded.ok) {
      return makeOutcome("NOT_READ", { reason: makeValueUnreadable("READ_PUBLISHED", decoded.error) }, this.#ledger, subject);
    }

    return makeOutcome("PUBLISHED", { value: decoded.value }, this.#ledger, subject);
  }
}

/** Build a v10 `Attempt` backed by a native `CoreAttempt`. `ledger` registers the failed outcomes of the body. */
export function createAttempt(
  nativeAttempt: NativeCoreAttempt,
  options: {
    readonly valueCodec?: ValueCodec | undefined;
    readonly ledger: OutcomeLedger;
    readonly definitions: Definitions;
  },
): Attempt {
  return new TaskAttemptRuntime(nativeAttempt, options.valueCodec, options.ledger, options.definitions);
}
