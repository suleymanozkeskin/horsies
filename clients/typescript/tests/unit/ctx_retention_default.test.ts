// A run ref that names no retention (a run known by its id only) is sent with the default retention of `Definitions`
// (7 days), not with another number. The same rule holds in the Python client. A new run of a durable context
// (`ctx.send`, `ctx.start`, `ctx.signalOrStart`) carries the retention of its definition when the definition names
// one, and no retention otherwise: the core resolves the retention class of the registered definition.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { createWorkflowContext, encodeCtxRetention } from "../../horsies/src/engine/context.ts";
import {
  defineDurableFunction,
  defineSignal,
  defineTask,
  Once,
  Retention,
} from "../../horsies/src/engine/definitions.ts";
import { h } from "../../horsies/src/engine/schema.ts";
import { Duration } from "../../horsies/src/engine/units.ts";

// `Definitions.default_retention` of the spec: spec/model/definitions.toml.
const SPEC_DEFAULT_RETENTION_DAYS = 7;

describe("the retention of a run ref on the wire", () => {
  it("a ref that names none is sent with the default retention", () => {
    assert.deepEqual(encodeCtxRetention(undefined), { kind: "days", days: SPEC_DEFAULT_RETENTION_DAYS });
  });

  it("a ref that names a retention is sent with it", () => {
    assert.deepEqual(encodeCtxRetention(Retention.days(30)), { kind: "days", days: 30 });
    assert.deepEqual(encodeCtxRetention(Retention.forever()), { kind: "forever" });
  });
});

describe("the retention of a new run of a durable context", () => {
  const ORIGIN_JSON = JSON.stringify({ kind: "SENT_BY_CALLER" });
  const item = h.object({ tag: h.string() });

  const plainTask = defineTask({
    name: "plain_task",
    input: item,
    output: item,
    execution: "SHARED_ASYNC",
    timeout: Duration.seconds(5),
  });

  const keptTask = defineTask({
    name: "kept_task",
    input: item,
    output: item,
    execution: "SHARED_ASYNC",
    timeout: Duration.seconds(5),
    retention: Retention.days(30),
  });

  const plainFlow = defineDurableFunction({
    name: "plain_flow",
    version: 1,
    input: item,
    output: item,
    execution: "SHARED_ASYNC",
    deadline: Duration.minutes(10),
  });

  const approval = defineSignal({
    name: "approval",
    payload: item,
    bufferLimit: 8,
  });

  async function captureCalls(): Promise<{
    readonly ctx: ReturnType<typeof createWorkflowContext>;
    readonly calls: Record<string, unknown>[];
  }> {
    const calls: Record<string, unknown>[] = [];
    const encode = (json: unknown): Uint8Array => new TextEncoder().encode(JSON.stringify(json));

    const refusal = {
      reply: "failed",
      error: { class: "invalid_call", detail: "refused", code: "INPUT_REFUSED", field: "input" },
    };

    // SAFETY: the fake core context implements the members that the context reads.
    const fakeCore = {
      metadata: () => ({
        kind: "value",
        value: { input: new Uint8Array(), originJson: ORIGIN_JSON, rootOriginJson: ORIGIN_JSON },
      }),
      dispatchWire: (meta: Uint8Array) => {
        calls.push(JSON.parse(new TextDecoder().decode(meta)) as Record<string, unknown>);

        return Promise.resolve({
          kind: "value",
          value: { answered: false, meta: encode(refusal), values: new Uint8Array() },
        });
      },
    } as never;

    const ctx = createWorkflowContext(fakeCore, { workflowName: "plain_flow" });

    return { ctx, calls };
  }

  function retentionOf(call: Record<string, unknown>): unknown {
    if (call["call"] === "signal_or_start") {
      // SAFETY: the generated encoder writes `start` as an object of the start request.
      return (call["start"] as Record<string, unknown>)["retention"];
    }

    return call["retention"];
  }

  it("a send, a start and a signalOrStart of a definition without retention carry no retention", async () => {
    const { ctx, calls } = await captureCalls();

    const sent = await ctx.send(plainTask, { tag: "a" });
    const started = await ctx.start(plainFlow, { tag: "a" });

    const signaledOrStarted = await ctx.signalOrStart(
      plainFlow,
      { tag: "a" },
      approval,
      { tag: "payload" },
      { key: Once("approval-key", { keep: Duration.hours(1) }) },
    );

    assert.equal(sent.kind, "NOT_SENT");
    assert.equal(started.kind, "NOT_STARTED");
    assert.equal(signaledOrStarted.kind, "NOT_SIGNALED_OR_STARTED");
    assert.deepEqual(calls.map((call) => call["call"]), ["send", "start", "signal_or_start"]);

    for (const call of calls) {
      // The generated encoder leaves an unset retention out of the request.
      assert.equal(retentionOf(call), undefined);
    }
  });

  it("a send of a definition with a retention carries the retention of the definition", async () => {
    const { ctx, calls } = await captureCalls();

    const sent = await ctx.send(keptTask, { tag: "a" });

    assert.equal(sent.kind, "NOT_SENT");
    assert.deepEqual(calls.map((call) => call["call"]), ["send"]);
    assert.deepEqual(retentionOf(calls[0] ?? {}), { kind: "days", days: 30 });
  });
});
