// Checks of the generated-program port: the palette, the JSON forms, the view forms and one end-to-end case.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import { CaseTextError, parseCase } from "./case.ts";
import type { Case, Mode } from "./case.ts";
import { drive } from "./driver.ts";
import { canonicalJson } from "./json.ts";
import { beginRanksOf, endOfOutcome, readsJson } from "./observe.ts";
import { palette } from "./palette.ts";
import { runCase } from "./run_case.ts";
import { digestOfBound, payloadText, valueJson, viewOfOutcome } from "./views.ts";
import { Instant } from "../../../perennial/src/engine/value_kinds.ts";

describe("generated programs: palette", () => {
  test("all four case modes pass perennial check", () => {
    for (const mode of ["isolated", "shared_async", "shared_thread", "mixed"] as Mode[]) {
      const checked = H.check(palette(mode).definitions as never);

      assert.equal(checked.kind, "OK", `${mode}: ${JSON.stringify(checked)}`);
    }
  });
});

describe("generated programs: canonical JSON and views", () => {
  test("canonical JSON sorts keys and escapes non-ASCII", () => {
    assert.equal(canonicalJson({ b: 1, a: { d: true, c: "x" } }), '{"a":{"c":"x","d":true},"b":1}');
    assert.equal(canonicalJson({ text: "é" }), '{"text":"\\u00e9"}');
  });

  test("case text validation refuses keys, types and floats that case.py refuses", () => {
    const good = {
      gen_version: 10,
      seed: "0000000000000001",
      runtime: "test_runtime",
      mode: "isolated",
      program: { t: "Durable", path: "r", version: 1, body: [], ending: { t: "ReturnOk" } },
      events: [],
      faults: [],
      root_start: { t: "PlainStart" },
      root_send: null,
      t: "Case",
    };

    const text = JSON.stringify(good);

    assert.equal(parseCase(text).seed, good.seed);
    assert.throws(() => parseCase(JSON.stringify({ ...good, extra: 1 })), CaseTextError);
    assert.throws(() => parseCase(JSON.stringify({ ...good, root_start: undefined })), CaseTextError);
    assert.throws(() => parseCase(JSON.stringify({ ...good, root_send: undefined })), CaseTextError);
    assert.throws(() => parseCase(JSON.stringify({ ...good, gen_version: "10" })), CaseTextError);
    assert.throws(() => parseCase(text.replace('"gen_version":10', '"gen_version":10.0')), CaseTextError);
    assert.throws(() => parseCase(JSON.stringify({ ...good, program: { t: "Durable", path: "r", version: 3, body: [], ending: { t: "ReturnOk" } } })), CaseTextError);
    assert.throws(
      () => parseCase(JSON.stringify({ ...good, events: [{ t: "Event", window: 0, kind: { t: "Unknown" } }] })),
      CaseTextError,
    );
  });

  test("version 10 productions are read: hook, new segment, version moves and root send", () => {
    const work = {
      t: "Work",
      path: "q",
      palette_task: "gen_task_none",
      script: [{ t: "ScriptOk" }],
      hook: true,
    };

    const good = {
      gen_version: 10,
      seed: "0000000000000002",
      runtime: "test_runtime",
      mode: "isolated",
      program: {
        t: "Durable",
        path: "r",
        version: 2,
        body: [],
        ending: { t: "NewSegment", version: 1, body: [], ending: { t: "ReturnOk" } },
      },
      events: [{ t: "Event", window: 0, kind: { t: "MoveToVersion", path: "r", version: 1 } }],
      faults: [],
      root_start: { t: "PlainStart" },
      root_send: {
        t: "KeyedSendRoot",
        work,
        key: { t: "SendKey", text: "gen-send-2", keep: "long" },
        lose_first_reply: true,
      },
      t: "Case",
    };

    const parsed = parseCase(JSON.stringify(good));

    assert.equal(parsed.gen_version, 10);
    assert.equal(parsed.events[0]?.kind.t, "MoveToVersion");
    assert.equal(parsed.root_send?.work.hook, true);
    assert.throws(
      () => parseCase(JSON.stringify({ ...good, root_send: { ...good.root_send, work: { ...work, hook: undefined } } })),
      CaseTextError,
    );
    assert.throws(
      () => parseCase(JSON.stringify({ ...good, program: { ...good.program, version: 3 } })),
      CaseTextError,
    );
  });

  test("views of outcomes match the model forms", () => {
    assert.deepEqual(viewOfOutcome({ kind: "COMPLETED", value: 1 }), { class: "completed" });
    assert.deepEqual(viewOfOutcome({ kind: "STILL_OPEN" }), {
      class: "unmodelled",
      type: "StillOpen",
      text: "{'kind': 'STILL_OPEN'}",
    });
    assert.deepEqual(viewOfOutcome({ kind: "NOT_COMPLETED", reason: { kind: "CANCELLED", code: "CANCELLED_BY_PARENT" } }), {
      class: "cancelled",
      cause: "parent_ended",
    });
    assert.deepEqual(viewOfOutcome({ kind: "NOT_COMPLETED", reason: { kind: "BUILT_IN_FAILURE", code: "UNHANDLED_EXCEPTION", detail: "" } }), {
      class: "system_failure",
      code: "UNHANDLED_EXCEPTION",
    });
    assert.deepEqual(viewOfOutcome({ kind: "NOT_COMPLETED", reason: { kind: "END_JOIN_NOT_MET" } }), {
      class: "end_join_not_met",
    });
    assert.deepEqual(viewOfOutcome({ kind: "GEN_ERROR", error_code: "ERR_B", path: "r", trail: [] }), {
      class: "declared_error",
      code: "ERR_B",
    });
    assert.deepEqual(
      viewOfOutcome({ kind: "ENCODED_ERROR", code: "GEN_ERROR", data: { text: '{"error_code":"ERR_A"}', sizeBytes: 18 } }),
      { class: "declared_error", code: "ERR_A" },
    );
  });

  test("run ends, node values and payloads match the model forms", () => {
    assert.deepEqual(endOfOutcome({ kind: "COMPLETED", value: { path: "r", entries: ['{"i":0}'] } }), {
      end: "COMPLETED",
      value: { path: "r", entries: [{ i: 0 }] },
    });
    assert.deepEqual(endOfOutcome({ kind: "NOT_COMPLETED", reason: { kind: "CANCELLED", code: "CANCELLED_BY_OPERATOR" } }), {
      end: "CANCELLED",
      cause: "operator",
    });
    assert.deepEqual(endOfOutcome({ kind: "STILL_OPEN" }), { end: "OPEN" });
    assert.deepEqual(valueJson({ path: "r.s0" }), valueJson({ path: "r.s0" }));
    assert.equal(valueJson({ text: "p0" }), "p0");
    assert.equal(valueJson({ word: "w0" }), "w0");
    assert.equal((valueJson({ path: "p", extra: 1 }) as { readonly class?: string }).class, "unmodelled");
    assert.equal((viewOfOutcome({ kind: "NOT_COMPLETED", reason: { kind: "DEADLINE_PASSED", code: "DEADLINE_PASSED_BEFORE_ATTEMPT" } }) as { readonly class?: string }).class, "unmodelled");
    assert.equal(payloadText({ question: "q0" }), "q0");
  });

  test("bound-input digest uses the model value and outcome forms", () => {
    const digest = digestOfBound(
      [{ bound: "value", node: "n0" }, { bound: "outcome", node: "n1" }],
      [{ path: "r.n0" }],
      [{ kind: "COMPLETED", value: { path: "r.n0" } }],
    );

    assert.equal(
      digest,
      '[{"bound":"value","node":"n0","value":{"path":"r.n0"}},{"bound":"outcome","node":"n1","view":{"class":"completed"}}]',
    );
    assert.equal(digestOfBound([], [], []), null);
  });

  test("read log and begin ranks are grouped and ordered", () => {
    assert.deepEqual(
      readsJson([
        { path: "r", position: 1, kind: "record", answer: "x" },
        { path: "r", position: 1, kind: "record", answer: "x" },
        { path: "r", position: 0, kind: "now", answer: "a" },
      ]),
      [
        { path: "r", position: 0, kind: "now", executions: 1, distinct: 1, record: null },
        { path: "r", position: 1, kind: "record", executions: 2, distinct: 1, record: "x" },
      ],
    );

    const ranks = beginRanksOf(
      new Map([
        ["r.s1", Instant.fromEpochMicroseconds(1_001n)],
        ["r.s0", Instant.fromEpochMicroseconds(1_000n)],
        ["r.s2", Instant.fromEpochMicroseconds(1_001n)],
      ]),
    );

    assert.deepEqual(ranks, { "r.s0": 0, "r.s1": 1, "r.s2": 1 });
  });
});

describe("generated programs: one case on the test runtime", () => {
  test("a one-step durable run is observed in the model forms", async () => {
    const case_: Case = {
      gen_version: 10,
      seed: "0000000000000001",
      runtime: "test_runtime",
      mode: "isolated",
      root_start: { t: "PlainStart" },
      root_send: null,
      program: {
        t: "Durable",
        path: "r",
        version: 1,
        body: [
          {
            t: "RunStep",
            kind: "queued",
            work: {
              t: "Work",
              path: "r.s0",
              palette_task: "gen_task_none",
              script: [{ t: "ScriptOk" }],
              hook: false,
            },
            on_fail: { t: "OnFailContinue" },
          },
        ],
        ending: { t: "ReturnOk" },
      },
      events: [],
      faults: [],
    };

    const result = await runCase(case_);
    const detail = result.kind === "observed" ? "" : JSON.stringify(result.failure);

    assert.equal(result.kind, "observed", detail);

    if (result.kind !== "observed") {
      return;
    }

    const observed = result.observation;

    assert.equal(observed.drive.ended_all, true);
    assert.deepEqual(observed.runs.r.end, {
      end: "COMPLETED",
      value: { path: "r", entries: [{ i: 0, s: "run_step", view: { class: "completed" } }] },
    });
    assert.equal(observed.works["r.s0"].view.class, "completed");
    assert.deepEqual(observed.works["r.s0"].attempts, [{ n: 1, end: "completed" }]);
    assert.deepEqual(observed.ledger.effects, [
      { attempt: 1, operation: 0, path: "r.s0", step_kind: "queued" },
    ]);
    assert.deepEqual(observed.open_runs, []);
    assert.deepEqual(observed.read_defects, []);
    assert.deepEqual(observed.faults, []);
    assert.deepEqual(observed.events, []);
  }, 60_000);

  test("a signal whose send is slow still arrives before a wait that ends in its window", async () => {
    // The wait opens in window 0 and ends at the start of window 1 plus the real seconds that passed before it opened. The
    // send takes a minute of test time, far more than those seconds. A send after the jump to the window start would find
    // the wait over and give "buffered".
    const case_: Case = {
      gen_version: 10,
      seed: "0000000000000001",
      runtime: "test_runtime",
      mode: "isolated",
      root_start: { t: "PlainStart" },
      root_send: null,
      program: {
        t: "Durable",
        path: "r",
        version: 1,
        body: [
          {
            t: "WaitFirst",
            members: [{ t: "ArrivalMember", label: "L1", signal: "GenAsk", match_key: null }],
            until: 1,
          },
        ],
        ending: { t: "ReturnOk" },
      },
      events: [
        {
          t: "Event",
          window: 1,
          kind: { t: "SendSignal", path: "r", signal: "GenAsk", payload: "p0", match_key: null, dedup_key: null },
        },
      ],
      faults: [],
    };

    const driveWithSlowSignals: typeof drive = (driven, pal, runtime) => {
      const app = new Proxy(runtime.app, {
        get(target, name) {
          const member = Reflect.get(target, name);

          if (typeof member !== "function") {
            return member;
          }

          return async (...args: unknown[]) => {
            if (name === "signal") {
              assert.equal((await runtime.clock.advance(H.Duration.minutes(1))).kind, "OK");
            }

            return await member.apply(target, args);
          };
        },
      });

      return drive(driven, pal, { ...runtime, app });
    };

    const result = await runCase(case_, driveWithSlowSignals);
    const detail = result.kind === "observed" ? "" : JSON.stringify(result.failure);

    assert.equal(result.kind, "observed", detail);

    if (result.kind !== "observed") {
      return;
    }

    assert.deepEqual(result.driven.events.map((event) => event.outcome), ["delivered"]);
  }, 60_000);
});
