// Task attempt runtime (`Attempt`, `OutputWriter`) wired through `NativeCoreAttempt.runWire` and
// `_catalog/wire_ops.ts`. `attempt.app` is built by the app factory that `registerNoWaitAppFactory` receives.
//
// `publish` and `output.write` give no outcome. The core records a write that it could not keep and answers success, so
// the body goes on. A refusal that comes back is an error of the body (a chunk or a value that the call does not take):
// it is thrown as a `PerennialDefect`.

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
import type { OutcomeLedger } from "../api/outcomes.ts";
import { unwrapAsync, unwrapAsyncAtOnce, unwrapSync } from "./bridge.ts";
import type { NativeCoreAttempt } from "./bridge.ts";
import type { PublishedValueInternal } from "./definitions.ts";
import { makeTaskRunIdFromWire, makeWorkerId, taskRunIdToUuid } from "./ids.ts";
import { PerennialDefect, isWireReason, makeValueUnreadable, refusalFromRecord } from "./results.ts";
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
  PublishedReadFaults,
  StopCause,
  StopRequested,
  TaskRunId,
  ValueCodec,
  ValueErased,
  WorkerId,
} from "./types.ts";
import { microsToInstant, parseOriginJson } from "./wire_convert.ts";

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

/** The code that the core gave for `refusal`. Pure. */
function codeOfRefusal(refusal: WireRefusal): string {
  if (refusal.kind === "DEFECT") {
    return refusal.wireCode;
  }

  return isWireReason(refusal) ? refusal.code : refusal.kind;
}

/** The defect of a progress write that the core refused. */
function refusedProgressWrite(subject: "attempt.publish" | "output.write", refusal: WireRefusal): PerennialDefect {
  return new PerennialDefect(subject, `the core refused the write (${codeOfRefusal(refusal)}): ${refusal.detail}`);
}

/**
 * The retention class of the claim of the attempt. A core attempt that names none is a defect: the client does not
 * try classes to find one.
 */
function requireRetentionClass(retentionClassId: number | null | undefined, subject: string): number {
  if (retentionClassId === null || retentionClassId === undefined || retentionClassId < 1) {
    throw new PerennialDefect(subject, "core fact missing: this attempt names no retention class of its claim");
  }

  return retentionClassId;
}

/** The fencing token of a claimed attempt. The bridge sets it for every attempt (`bridge/src/attempt.rs`); a missing one is a defect. */
export function requiredFencingToken(token: bigint | number | null | undefined): number {
  if (token === null || token === undefined) {
    throw new PerennialDefect("attempt.metadata", "core fact missing: the metadata of an attempt has no fencing token");
  }

  return Number(token);
}

class AttemptOutputWriter implements OutputWriter {
  readonly #native: NativeCoreAttempt;
  readonly #taskRunUuid: string;
  readonly #retentionClassId: number | null;
  /** The end of the write before. Each write waits for it: the database numbers the chunks of an attempt in the order
   * in which it stores them, so one write at a time keeps the order of the calls. */
  #writeBefore: Promise<void> = Promise.resolve();

  constructor(
    nativeAttempt: NativeCoreAttempt,
    taskRunUuid: string,
    retentionClassId: number | null,
  ) {
    this.#native = nativeAttempt;
    this.#taskRunUuid = taskRunUuid;
    this.#retentionClassId = retentionClassId;
  }

  async write(chunk: Uint8Array): Promise<void> {
    // The body may change its buffer while the write waits: the write keeps the bytes of the call. The method of
    // `Uint8Array` copies a `Buffer` too (its own `slice` shares its memory) and throws for a value that is no byte array.
    const bytes = Uint8Array.prototype.slice.call(chunk);
    const written = this.#writeBefore.then(() => this.#writeNext(bytes));

    // A defect of one write reaches the caller of that write; the next write still runs.
    this.#writeBefore = written.catch(() => undefined);

    return written;
  }

  /** Writes `chunk` as the next chunk of the attempt. Runs alone: `write` queues the calls. */
  async #writeNext(chunk: Uint8Array): Promise<void> {
    const retentionClass = requireRetentionClass(this.#retentionClassId, "output.write");
    const call = encodeWriteOutput({ run: { id: this.#taskRunUuid, retentionClass }, chunk });
    const reply = await unwrapAsync("CoreAttempt.runWire", () => this.#native.runWire(call.meta, call.values));

    if (reply.answered) {
      decodeWriteOutputAnswer(reply.meta, reply.values);

      return;
    }

    throw refusedProgressWrite("output.write", refusalFromRecord(decodeRefusalRecord(reply.meta)));
  }
}

/** The `StopCause` of the stop cause name that the bridge gives (`cancel_cause_name`: one name per cause of the core). */
function mapStopCause(raw: string): StopCause {
  switch (raw) {
    case "DEADLINE":
      return "TIMEOUT_PASSED";
    case "OPERATOR":
      return "TASK_RUN_CANCEL";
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
      throw new PerennialDefect("attempt.stopRequest", `core fact unknown: the stop cause ${raw} is not in the catalog`);
  }
}

/** The worker of an attempt that the test runtime ran: no worker process claimed it. */
const RAN_ON_TEST_RUNTIME: RanOnTestRuntime = Object.freeze({ kind: "RAN_ON_TEST_RUNTIME" });

/** The stop signal of one attempt. The core is asked for the stop only when the body first reads the signal: most bodies
 * never do. */
class StopSignalOfAttempt {
  readonly #native: NativeCoreAttempt;
  #controller: AbortController | undefined;
  /** `NOT_ASKED`: the body did not read the signal. `WAITS`: the core waits for a stop. `OVER`: a stop came, or the body
   * ended. */
  #wait: "NOT_ASKED" | "WAITS" | "OVER" = "NOT_ASKED";

  constructor(nativeAttempt: NativeCoreAttempt) {
    this.#native = nativeAttempt;
  }

  /** The signal, the same one at each read. The first read starts the wait for the stop request. */
  signal(): AbortSignal {
    if (this.#controller !== undefined) {
      return this.#controller.signal;
    }

    const controller = new AbortController();

    this.#controller = controller;

    if (isStopRequested(this.#native)) {
      this.#wait = "OVER";
      controller.abort();
    } else if (this.#wait === "NOT_ASKED") {
      this.#wait = "WAITS";
      // A failure of the wait is a defect of the bridge, and it surfaces as an unhandled rejection.
      void this.#abortAtStop(controller);
    }

    return controller.signal;
  }

  /** The body ended: the signal aborts no more, and the wait of the core ends. */
  bodyEnded(): void {
    const wasWaiting = this.#wait === "WAITS";

    this.#wait = "OVER";

    if (wasWaiting) {
      unwrapSync("CoreAttempt.endStopWait", () => this.#native.endStopWait());
    }
  }

  async #abortAtStop(controller: AbortController): Promise<void> {
    const end = await unwrapAsyncAtOnce("CoreAttempt.waitStopRequest", () => this.#native.waitStopRequest());

    if (this.#wait === "WAITS" && end === "STOP_REQUESTED") {
      this.#wait = "OVER";
      controller.abort();
    }
  }
}

/** Whether a stop request reached the attempt of `nativeAttempt`. */
function isStopRequested(nativeAttempt: NativeCoreAttempt): boolean {
  const request = unwrapSync("CoreAttempt.stopRequest", () => nativeAttempt.stopRequest());

  return request !== null && request !== undefined;
}

class TaskAttemptRuntime implements Attempt {
  readonly operationKey: string;
  readonly fencingToken: number;
  readonly number: number;

  readonly #native: NativeCoreAttempt;
  readonly #rawTaskRunId: string;
  readonly #workerId: number | null;
  readonly #valueCodec: ValueCodec | undefined;
  readonly #ledger: OutcomeLedger;
  readonly #definitions: Definitions;
  readonly #retentionClassId: number | null;
  readonly #originJson: string | null;
  readonly #rootOriginJson: string | null;
  readonly #stop: StopSignalOfAttempt;

  #runId: TaskRunId | undefined;
  #taskRunUuid: string | undefined;
  #worker: WorkerId | RanOnTestRuntime | undefined;
  #origin: Origin | undefined;
  #rootOrigin: Origin | undefined;
  #output: OutputWriter | undefined;
  #app: NoWaitApp | undefined;

  constructor(
    nativeAttempt: NativeCoreAttempt,
    valueCodec: ValueCodec | undefined,
    ledger: OutcomeLedger,
    definitions: Definitions,
    stop: StopSignalOfAttempt,
  ) {
    if (noWaitAppFactory === undefined) {
      throw new PerennialDefect("attempt.app", "no factory of the attempt app is registered");
    }

    this.#native = nativeAttempt;
    this.#valueCodec = valueCodec;
    this.#ledger = ledger;
    this.#definitions = definitions;
    this.#stop = stop;
    const meta = unwrapSync("CoreAttempt.metadata", () => nativeAttempt.metadata());
    this.#rawTaskRunId = meta.taskRunId;
    this.operationKey = meta.operationKey;
    this.fencingToken = requiredFencingToken(meta.fencingToken);
    this.number = meta.attempt;
    this.#workerId = meta.workerId ?? null;
    this.#originJson = typeof meta.originJson === "string" ? meta.originJson : null;
    this.#rootOriginJson = typeof meta.rootOriginJson === "string" ? meta.rootOriginJson : null;
    this.#retentionClassId = meta.retentionClassId ?? null;
  }

  /** The task run id as the core gave it, with no parse: the host reads it at each attempt. */
  get rawTaskRunId(): string {
    return this.#rawTaskRunId;
  }

  #resolvedTaskRunUuid(): string {
    if (this.#taskRunUuid === undefined) {
      this.#taskRunUuid = taskRunIdToUuid(this.runId);
    }

    return this.#taskRunUuid;
  }

  get runId(): TaskRunId {
    if (this.#runId === undefined) {
      this.#runId = makeTaskRunIdFromWire(this.#rawTaskRunId);
    }

    return this.#runId;
  }

  get worker(): WorkerId | RanOnTestRuntime {
    if (this.#worker === undefined) {
      this.#worker = this.#workerId === null ? RAN_ON_TEST_RUNTIME : makeWorkerId(this.#workerId);
    }

    return this.#worker;
  }

  get output(): OutputWriter {
    if (this.#output === undefined) {
      this.#output = new AttemptOutputWriter(this.#native, this.#resolvedTaskRunUuid(), this.#retentionClassId);
    }

    return this.#output;
  }

  get app(): NoWaitApp {
    if (this.#app === undefined) {
      if (noWaitAppFactory === undefined) {
        throw new PerennialDefect("attempt.app", "no factory of the attempt app is registered");
      }

      this.#app = noWaitAppFactory(this.#native, this.#ledger, {
        definitions: this.#definitions,
        valueCodec: this.#valueCodec,
      });
    }

    return this.#app;
  }

  get origin(): Origin {
    if (this.#origin === undefined) {
      if (this.#originJson === null) {
        throw new PerennialDefect("attempt.origin", "core fact missing: this attempt names no origin");
      }

      this.#origin = parseOriginJson(this.#originJson);
    }

    return this.#origin;
  }

  get rootOrigin(): Origin {
    if (this.#rootOrigin === undefined) {
      if (this.#rootOriginJson === null) {
        throw new PerennialDefect("attempt.rootOrigin", "core fact missing: this attempt names no root origin");
      }

      this.#rootOrigin = parseOriginJson(this.#rootOriginJson);
    }

    return this.#rootOrigin;
  }

  stopRequest(): StopRequested | NoStopRequest {
    const raw = unwrapSync("CoreAttempt.stopRequest", () => this.#native.stopRequest());

    if (raw === null || raw === undefined) {
      return makeOutcome("NO_STOP_REQUEST", {}, this.#ledger, "attempt.stopRequest");
    }

    if (raw.cause === null || raw.cause === undefined || raw.requestedAtUs === null || raw.requestedAtUs === undefined) {
      throw new PerennialDefect("attempt.stopRequest", "core fact missing: a stop request that names no cause or no time");
    }

    return makeOutcome(
      "STOP_REQUESTED",
      { cause: mapStopCause(raw.cause), requestedAt: microsToInstant(Number(raw.requestedAtUs)) },
      this.#ledger,
      "attempt.stopRequest",
    );
  }

  get stopSignal(): AbortSignal {
    return this.#stop.signal();
  }

  async publish<V>(published: PublishedValue<V>, value: NoInfer<V>): Promise<void> {
    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const pub = published as PublishedValueInternal<V>;
    const encoded = encodeSchemaBytes(pub._schema, value);

    if (!encoded.ok) {
      throw new PerennialDefect("attempt.publish", `the value does not match the schema of ${pub.name}: ${encoded.error.message}`);
    }

    const retentionClass = requireRetentionClass(this.#retentionClassId, "attempt.publish");
    const encodedValue = encoded.value;

    const call = encodePublishFromAttempt({
      run: { id: this.#resolvedTaskRunUuid(), retentionClass },
      name: pub.name,
      value: encodedValue,
    });

    const reply = await unwrapAsync("CoreAttempt.runWire", () => this.#native.runWire(call.meta, call.values));

    if (reply.answered) {
      decodePublishFromAttemptAnswer(reply.meta, reply.values);

      return;
    }

    throw refusedProgressWrite("attempt.publish", refusalFromRecord(decodeRefusalRecord(reply.meta)));
  }

  async readPublished<V>(
    published: PublishedValue<V>,
  ): Promise<Published<V> | NotPublishedYet | NotRead<ValueErased | PublishedReadFaults>> {
    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const pub = published as PublishedValueInternal<V>;
    const retentionClass = requireRetentionClass(this.#retentionClassId, "attempt.readPublished");
    const subject = "attempt.readPublished";

    const call = encodeReadPublishedFromAttempt({
      run: { id: this.#resolvedTaskRunUuid(), retentionClass },
      name: pub.name,
    });

    const reply = await unwrapAsync("CoreAttempt.runWire", () => this.#native.runWire(call.meta, call.values));

    if (!reply.answered) {
      const refusal = refusalFromRecord(decodeRefusalRecord(reply.meta));

      if (refusal.kind === "DEFECT" || refusal.kind === "KEY_CONFLICT" || refusal.kind === "SCHEDULE_NAME_TAKEN") {
        throw new PerennialDefect(subject, `the core refused the read with ${refusal.kind}: ${refusal.detail}`);
      }

      // SAFETY: the profile `read_published` of the core catalog allows only these reasons for this call.
      return makeOutcome("NOT_READ", { reason: refusal }, this.#ledger, subject) as NotRead<
        ValueErased | PublishedReadFaults
      >;
    }

    const ans = decodeReadPublishedFromAttemptAnswer(reply.meta, reply.values);

    if (ans.kind === "not_published_yet") {
      return makeOutcome("NOT_PUBLISHED_YET", {}, this.#ledger, subject);
    }

    const unwrapped = unwrapStoredValueBytes(ans.value, this.#valueCodec, "PUBLISHED_VALUE", this.runId);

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

/** An attempt for its body, and what its runner calls when that body ended. */
export interface AttemptOfBody {
  readonly attempt: Attempt;
  /** The raw `taskRunId` string from `CoreAttempt.metadata()`, avoiding a second metadata crossing. */
  readonly taskRunId: string;
  /** Ends the stop signal of the attempt. The runner calls it when the body ended, whatever way it ended. */
  readonly bodyEnded: () => void;
}

/** Build a v10 `Attempt` backed by a native `CoreAttempt`. `ledger` registers the failed outcomes of the body. */
export function createAttempt(
  nativeAttempt: NativeCoreAttempt,
  options: {
    readonly valueCodec?: ValueCodec | undefined;
    readonly ledger: OutcomeLedger;
    readonly definitions: Definitions;
  },
): AttemptOfBody {
  const stop = new StopSignalOfAttempt(nativeAttempt);
  const attempt = new TaskAttemptRuntime(nativeAttempt, options.valueCodec, options.ledger, options.definitions, stop);

  return {
    attempt,
    taskRunId: attempt.rawTaskRunId,
    bodyEnded: (): void => {
      stop.bodyEnded();
    },
  };
}
