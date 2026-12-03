// A fake of the addon calls of child mode: each answer that a test sets, and each call that the child made.

import type { ChildNative } from "../../../horsies/src/child/host.ts";
import type {
  BodyReturnedRecord,
  BodySettle,
  ChildArgumentsCheck,
  ChildHostPlan,
  ChildPost,
  ChildServeEnd,
  EndPathStepRecord,
  ResultAppend,
  ResultBytesAppend,
  RunCancelStateRecord,
  SpawnEnd,
  SpawnRegistration,
  StartHookCall,
} from "../../../horsies/src/native/child/addon.ts";
import type { HandlerChildPlan } from "../../../horsies/src/native/handler-child/addon.ts";
import type { AppConfigCheck, NativeTaskError, TaskErrorBuild, TaskErrorParts } from "../../../horsies/src/native/sends/addon.ts";
import type { PanicRule } from "../../../horsies/src/thrown-errors.ts";
import type { SchemaMode } from "../../../horsies/src/_catalog/manifest.ts";
import type { LogFormat } from "../../../horsies/src/config/process-settings.ts";
import { fakeSendRules } from "../app/support.ts";

/** The task error that the fake builds: the stored text names the parts. */
export class FakeTaskError implements NativeTaskError {
  readonly parts: TaskErrorParts;

  constructor(parts: TaskErrorParts) {
    this.parts = parts;
  }

  storedText(): { readonly kind: "value"; readonly value: string } {
    return { kind: "value", value: JSON.stringify(this.parts) };
  }
}

/** What the fake's serve got. */
export type ServeCall = {
  readonly plan: ChildHostPlan;
  readonly post: (post: ChildPost) => void;
  readonly hook: (callId: bigint, call: StartHookCall) => void;
};

/** A fake of the addon calls of child mode. */
export class FakeChildNative implements ChildNative {
  arguments: ChildArgumentsCheck = { kind: "child" };
  refusedCodes: ReadonlySet<string> = new Set();
  settle: BodySettle = "settled";
  /** Runs inside each `settleBodyValue`, with the stored text: a test moves its clock there. */
  onSettleValue: (json: string) => void = () => undefined;
  readonly calls: string[] = [];
  readonly values: [bigint, string][] = [];
  readonly errors: [bigint, TaskErrorParts][] = [];
  readonly builds: TaskErrorParts[] = [];
  readonly serves: ServeCall[] = [];
  readonly handlerPlans: HandlerChildPlan[] = [];
  /** The schema mode of each config check, in order. */
  readonly schemaModes: SchemaMode[] = [];
  #end: (end: ChildServeEnd) => void = () => undefined;

  /** End the serve with `code`. */
  endServe(code: number): void {
    this.#end({ code, exit: code === 0 ? "STOPPED" : "CHILD_HOOK_FAILED" });
  }

  childArguments(): ChildArgumentsCheck {
    this.calls.push("childArguments");

    return this.arguments;
  }

  fillHandlerChild(plan: HandlerChildPlan): void {
    this.calls.push("fillHandlerChild");
    this.handlerPlans.push(plan);
  }

  async serveChild(
    plan: ChildHostPlan,
    post: (post: ChildPost) => void,
    hook: (callId: bigint, call: StartHookCall) => void,
  ): Promise<ChildServeEnd> {
    this.calls.push("serveChild");
    this.serves.push({ plan, post, hook });

    return new Promise((resolve) => {
      this.#end = resolve;
    });
  }

  settleBodyValue(runKey: bigint, json: string): BodySettle {
    this.values.push([runKey, json]);
    this.onSettleValue(json);

    return this.settle;
  }

  settleBodyError(runKey: bigint, error: NativeTaskError): BodySettle {
    this.errors.push([runKey, error instanceof FakeTaskError ? error.parts : JSON.parse("null")]);

    return this.settle;
  }

  buildTaskError(parts: TaskErrorParts): TaskErrorBuild {
    this.builds.push(parts);

    return parts.code.kind === "custom" && this.refusedCodes.has(parts.code.code)
      ? { kind: "refused", cause: "the code breaks a rule" }
      : { kind: "built", error: new FakeTaskError(parts) };
  }

  /** The answer of the latch of each `bodyReturned`. */
  latch: BodyReturnedRecord = { kind: "latched" };
  /** The answer of each `endPathWork`. */
  step: EndPathStepRecord = { kind: "continue" };
  /** The work of each `endPathWork` call, in order. */
  readonly works: number[] = [];

  bodyReturned(): BodyReturnedRecord {
    this.calls.push("bodyReturned");

    return this.latch;
  }

  endPathWork(_runKey: bigint, work: number): EndPathStepRecord {
    this.calls.push("endPathWork");
    this.works.push(work);

    return this.step;
  }

  /** Runs at each `appendResultPiece` and `appendResultBytes`, with the text of the piece. */
  onAppend: (text: string) => void = () => undefined;
  /**
   * The answer of each `appendResultPiece` and `appendResultBytes` that a test forces. At `appended` the fake answers
   * as the core does: it keeps the piece in the run's blocks while their bytes stay within `blocksBound`, and answers
   * `overBound` (and drops the run's pieces) once a piece would pass it.
   */
  append: ResultAppend = "appended";
  /** The most bytes of the blocks of one run. */
  blocksBound = Number.POSITIVE_INFINITY;
  /** The run key and text of each `appendResultPiece` and `appendResultBytes` call, in order. */
  readonly appended: Array<[bigint, string]> = [];
  /** The run key of each `settleBodyBlocks` call, in order. */
  readonly blocksSettled: bigint[] = [];
  /** The run key of each `settleBodyBlocks` call of a run whose blocks passed the bound, in order. */
  readonly overBoundSettled: bigint[] = [];
  /** The pieces that the blocks of each run keep, and their bytes, while the run writes within the bound. */
  readonly #blocks = new Map<bigint, { readonly pieces: string[]; bytes: number }>();
  /** The runs whose blocks passed the bound. */
  readonly #overBound = new Set<bigint>();

  /** The bytes of each run's pieces, as the core keeps them: the text is checked as UTF-8 at the settle, as a whole. */
  readonly #bytesOf = new Map<bigint, Uint8Array[]>();
  /** One streaming decoder for each run: a piece that ends inside a character waits for the rest of it. */
  readonly #streams = new Map<bigint, TextDecoder>();

  appendResultBytes(runKey: bigint, piece: Uint8Array): ResultBytesAppend {
    this.calls.push("appendResultBytes");

    // As the addon does: keep a copy of the bytes. The streaming decoder only shows the text for the test's read:
    // a piece is never decoded alone, so a split character joins intact.
    this.#bytesOf.set(runKey, [...(this.#bytesOf.get(runKey) ?? []), Uint8Array.from(piece)]);

    const stream = this.#streams.get(runKey) ?? new TextDecoder("utf-8", { ignoreBOM: true });

    this.#streams.set(runKey, stream);

    const text = stream.decode(piece, { stream: true });

    return this.#appendText(runKey, text, piece.byteLength);
  }

  appendResultPiece(runKey: bigint, text: string): ResultAppend {
    this.calls.push("appendResultPiece");

    return this.#appendText(runKey, text, Buffer.byteLength(text, "utf8"));
  }

  /** Record one piece, `text` of `pieceBytes` bytes, and answer for it as the core does (see `append`). */
  #appendText(runKey: bigint, text: string, pieceBytes: number): ResultAppend {
    this.appended.push([runKey, text]);
    this.onAppend(text);

    if (this.append !== "appended") {
      if (this.append === "overBound") {
        this.#overBound.add(runKey);
        this.#blocks.delete(runKey);
      }

      return this.append;
    }

    if (this.#overBound.has(runKey)) {
      return "overBound";
    }

    const blocks = this.#blocks.get(runKey) ?? { pieces: [], bytes: 0 };
    const bytes = blocks.bytes + pieceBytes;

    if (bytes > this.blocksBound) {
      this.#overBound.add(runKey);
      this.#blocks.delete(runKey);

      return "overBound";
    }

    blocks.pieces.push(text);
    blocks.bytes = bytes;
    this.#blocks.set(runKey, blocks);

    return "appended";
  }

  /**
   * The core's blocks of the run, as its text: the kept pieces of the run, joined. The settle records it as the text of
   * a value, as `settleBodyValue` does, so a test reads the text of a run in one place. A run whose blocks passed the
   * bound records no text: the core ends it with its own error (`overBoundSettled`).
   */
  settleBodyBlocks(runKey: bigint): BodySettle {
    this.blocksSettled.push(runKey);

    const blocks = this.#blocks.get(runKey);

    this.#blocks.delete(runKey);

    if (this.#overBound.delete(runKey)) {
      this.overBoundSettled.push(runKey);

      return this.settle;
    }

    // The core checks the UTF-8 of the whole text at the settle: a piece that ends inside a character and no rest
    // of it is refused here.
    new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(Buffer.concat(this.#bytesOf.get(runKey) ?? []));

    const text = (blocks?.pieces ?? []).join("");

    this.values.push([runKey, text]);
    this.onSettleValue(text);

    return this.settle;
  }

  runCancelStateOf(): RunCancelStateRecord {
    return { kind: "notRequested" };
  }

  registerSpawn(): SpawnRegistration {
    return { kind: "registered", workKey: 90n };
  }

  endSpawn(): SpawnEnd {
    return "ended";
  }

  loopTurned(): void {
    this.calls.push("loopTurned");
  }

  loopHold(taskId: string): void {
    this.calls.push(`loopHold ${taskId}`);
  }

  loopRelease(): void {
    this.calls.push("loopRelease");
  }

  endPathEnter(): void {
    this.calls.push("endPathEnter");
  }

  endPathLeave(): void {
    this.calls.push("endPathLeave");
  }

  userCodeEnter(): void {
    this.calls.push("userCodeEnter");
  }

  userCodeLeave(): void {
    this.calls.push("userCodeLeave");
  }

  setPanicRule(rule: PanicRule): void {
    this.calls.push(`setPanicRule ${rule}`);
  }

  applyLogFormat(format: LogFormat): void {
    this.calls.push(`applyLogFormat ${format.kind}`);
  }

  checkAppConfig(_appConfigJson: string, schemaMode: SchemaMode): AppConfigCheck {
    this.schemaModes.push(schemaMode);

    return {
      kind: "accepted",
      rules: fakeSendRules(),
      manifestJson: '{"manifest":"of the app"}',
      installCoverage: { historyHorizonDays: 30, heartbeatHorizonHours: 24, declaredPeriodDays: [] },
    };
  }
}

/** Wait until the queued Promise jobs and the timers of 0 ms ran. */
export async function settled(): Promise<void> {
  for (let turn = 0; turn < 5; turn += 1) {
    await new Promise<void>((resolve) => {
      setTimeout(resolve, 0);
    });
  }
}
