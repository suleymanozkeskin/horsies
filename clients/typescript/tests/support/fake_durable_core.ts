// A core context that a test scripts: it answers each call of a durable context with the next wire answer that the test
// gives, and keeps the metadata of each call. The answers have the wire form of the core (`core/durable/src/durable/wire_context`),
// so the generated decoder reads them.

import { WireEncoder } from "../../perennial/src/_catalog/wire_common.ts";
import type { WireJson, WireSlot } from "../../perennial/src/_catalog/wire_common.ts";
import type { NativeCoreDurableContext, NativeWireReply } from "../../perennial/src/engine/bridge.ts";
import { createWorkflowContext } from "../../perennial/src/engine/context.ts";
import type { WorkflowContextWithLedger } from "../../perennial/src/engine/context.ts";

export type WireFields = Readonly<Record<string, unknown>>;

/** One scripted answer of the core. `slot` puts the bytes of a text into the value area of the reply. */
export type ScriptedAnswer = (slot: (text: string) => WireSlot) => WireJson;

export interface ScriptedContext {
  readonly ctx: WorkflowContextWithLedger;
  /** The metadata of the calls that the context made, in order. */
  readonly calls: readonly WireFields[];
}

const ORIGIN_JSON = JSON.stringify({ kind: "SENT_BY_CALLER" });

/** What the native module gives for a call: the reply of the core. */
interface CoreReply {
  readonly kind: "value";
  readonly value: NativeWireReply;
}

/** A core context that gives each call the reply of `next`, and the count of the steps left as `stepsLeft` says. */
function coreOver(next: (meta: Uint8Array) => CoreReply, stepsLeft: () => CoreReply): NativeCoreDurableContext {
  return {
    metadata: () => ({ kind: "value", value: { input: new Uint8Array(0), originJson: ORIGIN_JSON, rootOriginJson: ORIGIN_JSON } }),
    dispatchWire: (meta) => Promise.resolve(next(meta)),
    newSegment: (meta) => next(meta),
    segmentStepsLeft: stepsLeft,
  };
}

/** A durable context whose core gives `replies` in order, whatever the calls ask. A call past the last reply throws. */
export function contextOver(
  options: Parameters<typeof createWorkflowContext>[1],
  replies: readonly NativeWireReply[],
): WorkflowContextWithLedger {
  const queue = [...replies];

  const next = (): CoreReply => {
    const value = queue.shift();

    if (value === undefined) {
      throw new Error("the body made more calls than the test gave replies for");
    }

    return { kind: "value", value };
  };

  return createWorkflowContext(coreOver(next, next), options);
}

/** The reply of the core that carries `answer`. Pure. */
function replyOf(answer: ScriptedAnswer): NativeWireReply {
  const encoder = new WireEncoder();
  const encoded = encoder.finish({ answer: answer((text) => encoder.slot(new TextEncoder().encode(text))) });

  return { answered: true, meta: encoded.meta, values: encoded.values };
}

/** A durable context whose core gives `answers` in order. A call past the last answer throws. */
export function scriptedContext(workflowName: string, ...answers: readonly ScriptedAnswer[]): ScriptedContext {
  return scriptedContextWith({ workflowName }, ...answers);
}

/** `scriptedContext` with the options of the context, for a context with a value codec. */
export function scriptedContextWith(
  options: Parameters<typeof createWorkflowContext>[1],
  ...answers: readonly ScriptedAnswer[]
): ScriptedContext {
  const queue = [...answers];
  const calls: WireFields[] = [];

  const next = (meta: Uint8Array): CoreReply => {
    // SAFETY: the metadata of a call is the JSON object that the generated encoder wrote.
    calls.push(JSON.parse(new TextDecoder().decode(meta)) as WireFields);

    const answer = queue.shift();

    if (answer === undefined) {
      throw new Error("the scripted core has no answer left");
    }

    return { kind: "value", value: replyOf(answer) };
  };

  const core = coreOver(next, () => {
    throw new Error("the scripted core counts no steps");
  });

  return { ctx: createWorkflowContext(core, options), calls };
}

/** A stored value with the header of a value that no value codec changed. */
export function storedPlain(value: unknown): string {
  return `\u0000${JSON.stringify(value)}`;
}
