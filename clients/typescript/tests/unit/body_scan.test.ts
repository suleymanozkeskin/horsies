// The body scan of the TypeScript client (`perennial/src/check/body_scan.ts`): one test per code of the floor lists, per
// outcome of the scan, and per limit case. The parser is acorn (a dev tool of the
// workspace, never a dependency of the package).

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { parse } from "../../node_modules/.bun/acorn@8.19.0/node_modules/acorn/dist/acorn.mjs";

import { problemsOfScan, toHostProblemDtos } from "../../perennial/src/check/host_problems.ts";
import { scanBody, type AstNode, type BodyScanOutcome, type ParseProgram } from "../../perennial/src/check/body_scan.ts";

const parseProgram: ParseProgram = (source: string): AstNode =>
  // SAFETY: acorn gives an ESTree `Program` whose nodes carry `type` and `loc`.
  parse(source, { ecmaVersion: "latest", locations: true }) as unknown as AstNode;

function durable(source: string): BodyScanOutcome {
  return scanBody({ source, bodyKind: "DURABLE_BODY" }, parseProgram);
}

function codesOf(outcome: BodyScanOutcome): readonly string[] {
  assert.equal(outcome.kind, "SCANNED");

  return outcome.kind === "SCANNED" ? outcome.findings.map((finding) => finding.code) : [];
}

function wrap(statement: string): string {
  const terminated = statement.endsWith(";") ? statement : `${statement};`;

  return `async (ctx, input) => { ${terminated} return ok(1); }`;
}

const CODE_CASES: ReadonlyArray<readonly [string, string, string]> = [
  ["DURABLE_BODY_READS_CLOCK", "Date.now()", "await ctx.now()"],
  ["DURABLE_BODY_READS_CLOCK", "new Date()", "new Date(0)"],
  ["DURABLE_BODY_READS_CLOCK", "performance.now()", "ctx.segmentStepsLeft()"],
  ["DURABLE_BODY_READS_CLOCK", "process.hrtime.bigint()", "ctx.segmentStepsLeft()"],
  ["DURABLE_BODY_READS_CLOCK", "Temporal.Now.instant()", "ctx.segmentStepsLeft()"],
  ["DURABLE_BODY_READS_RANDOMNESS", "Math.random()", "await ctx.newId()"],
  ["DURABLE_BODY_READS_RANDOMNESS", "crypto.randomUUID()", "await ctx.newId()"],
  ["DURABLE_BODY_CALLS_NETWORK", "await fetch('http://x')", "await ctx.runStep(task, input)"],
  ["DURABLE_BODY_CALLS_NETWORK", "new WebSocket('ws://x')", "await ctx.runStep(task, input)"],
  ["DURABLE_BODY_CALLS_NETWORK", "https.get('x')", "await ctx.runStep(task, input)"],
  ["DURABLE_BODY_CALLS_DATABASE", "new pg.Pool({})", "await ctx.runStep(task, input)"],
  ["DURABLE_BODY_CALLS_DATABASE", "postgres('x')", "await ctx.runStep(task, input)"],
  ["DURABLE_BODY_READS_ENVIRONMENT", "const url = process.env.URL;", "const url = 'x';"],
  ["DURABLE_BODY_READS_ENVIRONMENT", "const url = Bun.env.URL;", "const url = 'x';"],
  ["DURABLE_BODY_READS_FILE", "await fs.readFile('x')", "await ctx.runStep(task, input)"],
  ["DURABLE_BODY_READS_FILE", "await fs.promises.readFile('x')", "await ctx.runStep(task, input)"],
  ["DURABLE_BODY_READS_FILE", "Bun.file('x')", "await ctx.runStep(task, input)"],
  ["DURABLE_BODY_CONCURRENCY_PRIMITIVE", "await Promise.all([a, b])", "await ctx.waitAll([a, b])"],
  ["DURABLE_BODY_CONCURRENCY_PRIMITIVE", "setTimeout(() => {}, 1)", "await ctx.sleep(1)"],
  ["DURABLE_BODY_CONCURRENCY_PRIMITIVE", "globalThis.setTimeout(() => {}, 1)", "await ctx.sleep(1)"],
  ["DURABLE_BODY_CONCURRENCY_PRIMITIVE", "global.queueMicrotask(() => {})", "await ctx.sleep(1)"],
  ["DURABLE_BODY_READS_CLOCK", "new globalThis.Date()", "ctx.now()"],
  ["DURABLE_BODY_READS_ENVIRONMENT", "const url = globalThis.process.env.URL;", "const url = 'x';"],
  ["DURABLE_BODY_CONCURRENCY_PRIMITIVE", "new Worker('x')", "await ctx.sleep(1)"],
];

describe("body scan: the floor lists", () => {
  for (const [code, mistake, twin] of CODE_CASES) {
    it(`${code}: ${mistake} is found and its twin passes`, () => {
      assert.deepEqual(codesOf(durable(wrap(mistake))), [code]);
      assert.deepEqual(codesOf(durable(wrap(twin))), []);
    });
  }

  it("one finding per site, with its position, in source order", () => {
    const outcome = durable("async (ctx) => {\n  Date.now();\n  Math.random(); Date.now();\n}");

    assert.equal(outcome.kind, "SCANNED");

    if (outcome.kind === "SCANNED") {
      assert.deepEqual(
        outcome.findings.map((finding) => [finding.code, finding.position]),
        [
          ["DURABLE_BODY_READS_CLOCK", { kind: "AT", line: 2, column: 2 }],
          ["DURABLE_BODY_READS_RANDOMNESS", { kind: "AT", line: 3, column: 2 }],
          ["DURABLE_BODY_READS_CLOCK", { kind: "AT", line: 3, column: 17 }],
        ],
      );
    }
  });
});

describe("body scan: the forms of a body and the limit cases", () => {
  it("reads a method shorthand and an async function", () => {
    assert.deepEqual(codesOf(durable("async run(ctx, input) { Date.now(); }")), ["DURABLE_BODY_READS_CLOCK"]);
    assert.deepEqual(codesOf(durable("async function (ctx) { Math.random(); }")), ["DURABLE_BODY_READS_RANDOMNESS"]);
  });

  it("a name that the body declares is never a global match", () => {
    assert.deepEqual(codesOf(durable("async (ctx) => { const Date = { now: () => 1 }; Date.now(); }")), []);
    assert.deepEqual(codesOf(durable("async (ctx, fetch) => { await fetch('x'); }")), []);
  });

  it("passes what the scan cannot see (helper, alias, computed callee)", () => {
    assert.deepEqual(codesOf(durable("async (ctx) => { helper(); const now = Date.now; now(); Date['no' + 'w'](); }")), []);
  });

  it("matches a computed member with a text key", () => {
    assert.deepEqual(codesOf(durable("async (ctx) => { Date['now'](); }")), ["DURABLE_BODY_READS_CLOCK"]);
  });
});

describe("body scan: the context calls", () => {
  it("lists step targets and inline step targets by the first argument", () => {
    const outcome = durable(
      "async (ctx, input) => { await ctx.runStep(sendEmail, input); await ctx.startChild(sub.child, input); await ctx.runDatabaseStep(db, input); }",
    );

    assert.equal(outcome.kind, "SCANNED");

    if (outcome.kind === "SCANNED") {
      assert.deepEqual(outcome.facts.stepCalls.map((call) => [call.method, call.target]), [
        ["runStep", { kind: "PATH", path: "sendEmail" }],
        ["startChild", { kind: "PATH", path: "sub.child" }],
      ]);
      assert.deepEqual(outcome.facts.inlineStepCalls.map((call) => [call.method, call.target]), [
        ["runDatabaseStep", { kind: "PATH", path: "db" }],
      ]);
    }
  });

  it("a target whose first name the body sets is not a name that the scan can follow", () => {
    const targetOf = (source: string): unknown => {
      const outcome = durable(source);

      return outcome.kind === "SCANNED" ? outcome.facts.stepCalls.map((call) => call.target) : outcome.kind;
    };

    for (const source of [
      "async (ctx, input) => { const sendEmail = input.urgent ? sendSms : sendLetter; await ctx.runStep(sendEmail, input); }",
      "async (ctx, input) => { let sendEmail = sendSms; await ctx.runStep(sendEmail, input); }",
      "async (ctx, input) => { const { sendEmail } = await load(); await ctx.runStep(sendEmail, input); }",
      "async (ctx, input) => { for (const sendEmail of channels) { await ctx.runStep(sendEmail, input); } }",
      "async (ctx, input) => { await Promise.all(channels.map((sendEmail) => ctx.runStep(sendEmail, input))); }",
    ]) {
      assert.deepEqual(targetOf(source), [{ kind: "SET_IN_BODY", path: "sendEmail" }], source);
    }

    assert.deepEqual(targetOf("async (ctx, input) => { const tasks = pick(input); await ctx.runStep(tasks.sendEmail, input); }"), [
      { kind: "SET_IN_BODY", path: "tasks.sendEmail" },
    ]);
  });

  it("an argument that is no path of names, and a call with no argument, name nothing", () => {
    const outcome = durable("async (ctx, input) => { await ctx.runStep(input.urgent ? sendSms : sendLetter, input); await ctx.runStep(); }");

    assert.equal(outcome.kind, "SCANNED");

    if (outcome.kind === "SCANNED") {
      assert.deepEqual(outcome.facts.stepCalls.map((call) => call.target), [{ kind: "EXPRESSION" }, { kind: "EXPRESSION" }]);
    }
  });
});

describe("body scan: the calls that observe another run", () => {
  function observingCallsOf(source: string): readonly string[] {
    const outcome = scanBody({ bodyKind: "DURABLE_BODY", source }, parseProgram);

    return outcome.kind === "SCANNED" ? outcome.facts.observingCalls.map((call) => call.path) : [];
  }

  it("are the reads of the context and the members of ChangeOf", () => {
    assert.deepEqual(
      observingCallsOf("async (ctx, run) => { await ctx.state(run); await ctx.wait(ChangeOf.end(run), { until }); }"),
      ["ctx.state", "ChangeOf.end"],
    );
    assert.deepEqual(observingCallsOf("async (ctx, run) => { await ctx.waitAll([perennial.ChangeOf.published(run, P)]); }"), [
      "perennial.ChangeOf.published",
    ]);
  });

  it("write the definition of the run as definition.ref(..)", () => {
    const outcome = scanBody(
      {
        bodyKind: "DURABLE_BODY",
        source: "async (ctx, x) => { const own = pick(); await ctx.state(tasks.charge.ref(x)); await ctx.state(own.ref(x)); ChangeOf.end(x.run); }",
      },
      parseProgram,
    );

    assert.equal(outcome.kind, "SCANNED");
    assert.deepEqual(outcome.facts.observingCalls.map((call) => call.definition), [
      { kind: "PATH", path: "tasks.charge" },
      { kind: "SET_IN_BODY", path: "own" },
      { kind: "EXPRESSION" },
    ]);
  });

  it("are no other calls", () => {
    assert.deepEqual(observingCallsOf("async (ctx, x) => { await ctx.publish(P, x); store.state(x); }"), []);
  });
});

describe("body scan: the names of a ctx.waitFirst", () => {
  function faultsOf(members: string): readonly string[] {
    const outcome = durable(`async (ctx, x) => { await ctx.waitFirst(${members}, { until }); }`);

    assert.equal(outcome.kind, "SCANNED", members);

    return outcome.kind === "SCANNED" ? outcome.facts.namedWaitFaults.map((fault) => fault.code) : [];
  }

  it("gives each cause its own code", () => {
    const cases: readonly (readonly [string, string])[] = [
      ["x.members", "WAIT_MEMBER_LIST_NOT_LITERAL"],
      ["{ ...x.members, b }", "WAIT_MEMBER_LIST_NOT_LITERAL"],
      ["{ [x.name]: a, b }", "WAIT_MEMBER_NAME_NOT_LITERAL"],
      ["{ a, b, c, d, e, f, g, h, i }", "WAIT_MEMBER_COUNT_ABOVE_MAXIMUM"],
      [`{ "": a, b }`, "WAIT_MEMBER_NAME_EMPTY"],
      ["{ 1: a, b }", "WAIT_MEMBER_NAME_NOT_IDENTIFIER"],
      [`{ "a-b": a, b }`, "WAIT_MEMBER_NAME_NOT_IDENTIFIER"],
      ["{ __proto__: a, b, c }", "WAIT_MEMBER_NAME_NOT_IDENTIFIER"],
      ["{ _: a, b }", "WAIT_MEMBER_NAME_NOT_IDENTIFIER"],
    ];

    for (const [members, code] of cases) {
      assert.deepEqual(faultsOf(members), [code], members);
    }
  });

  it("refuses no object literal with 2 to 8 identifier names", () => {
    assert.deepEqual(faultsOf("{ paid: a, cancelled: b }"), []);
    assert.deepEqual(faultsOf(`{ __: a, _b: b, c, d, e, f, g, "h_1": x.h }`), []);
  });
});

describe("body scan: how the body uses its context", () => {
  function contextUseOf(source: string): string | undefined {
    const outcome = durable(source);

    return outcome.kind === "SCANNED" ? outcome.facts.contextUse : undefined;
  }

  it("is METHOD_CALLS_ONLY when the context is only the object of member calls", () => {
    assert.equal(contextUseOf("async (ctx, input) => { await ctx.runStep(task, input); await ctx.sleep(d); }"), "METHOD_CALLS_ONLY");
    assert.equal(contextUseOf("async (ctx) => { await ctx.record(schema, () => Math.random()); }"), "METHOD_CALLS_ONLY");
    assert.equal(contextUseOf("async () => { return 1; }"), "METHOD_CALLS_ONLY");
  });

  it("is PASSED_ON when the context is an argument, is assigned, is a computed member, or is destructured", () => {
    assert.equal(contextUseOf("async (ctx, input) => { await helper(ctx, input); }"), "PASSED_ON");
    assert.equal(contextUseOf("async (ctx) => { const c = ctx; await c.runStep(task, 1); }"), "PASSED_ON");
    assert.equal(contextUseOf("async (ctx) => { await ctx['runStep'](task, 1); }"), "PASSED_ON");
    assert.equal(contextUseOf("async ({ runStep }) => { await runStep(task, 1); }"), "PASSED_ON");
  });

  it("is PASSED_ON when a step or child method is taken without a call", () => {
    assert.equal(contextUseOf("async (ctx) => { const run = ctx.runStep; await run(task, 1); }"), "PASSED_ON");
    assert.equal(contextUseOf("async (ctx) => { await (0, ctx.runChild)(child, 1); }"), "PASSED_ON");
    assert.equal(contextUseOf("async (ctx) => { await helper({ start: ctx.startStep }); }"), "PASSED_ON");
    assert.equal(contextUseOf("async (ctx) => { await ctx?.runStep?.(task, 1); return ctx.run; }"), "METHOD_CALLS_ONLY");
  });
});

describe("body scan: the record compute", () => {
  it("allows randomness and the clock in the compute, and refuses a call of the context (RECORD_FUNCTION_CALLS_ENGINE)", () => {
    assert.deepEqual(codesOf(durable("async (ctx) => { await ctx.record(schema, () => Math.random()); }")), []);
    assert.deepEqual(codesOf(durable("async (ctx) => { await ctx.record(schema, () => ctx.now()); }")), [
      "RECORD_FUNCTION_CALLS_ENGINE",
    ]);
  });

  it("refuses network, database and file work in the compute (RECORD_FUNCTION_DOES_IO)", () => {
    assert.deepEqual(codesOf(durable("async (ctx) => { await ctx.record(schema, () => fetch('x')); }")), ["RECORD_FUNCTION_DOES_IO"]);
    assert.deepEqual(codesOf(durable("async (ctx) => { await ctx.record(schema, () => fs.readFileSync('x')); }")), [
      "RECORD_FUNCTION_DOES_IO",
    ]);
  });

  it("reads the rest of the body with the body rules", () => {
    assert.deepEqual(codesOf(durable("async (ctx) => { await ctx.record(schema, () => 1); Date.now(); }")), ["DURABLE_BODY_READS_CLOCK"]);
  });
});

describe("body scan: the graph builder", () => {
  it("GRAPH_BUILDER_READS_CLOCK: the clock only", () => {
    const scan = (source: string): BodyScanOutcome => scanBody({ source, bodyKind: "GRAPH_BUILDER" }, parseProgram);

    assert.deepEqual(codesOf(scan("build(g, input) { Date.now(); return g.end(); }")), ["GRAPH_BUILDER_READS_CLOCK"]);
    assert.deepEqual(codesOf(scan("build(g, input) { Math.random(); return g.end(); }")), []);
    assert.deepEqual(codesOf(scan("build(g, input) { return g.end(); }")), []);
  });
});

describe("body scan: a body that cannot be read is a finding, never a pass", () => {
  it("BODY_SOURCE_NOT_AVAILABLE: native code, empty text, text that is not a function", () => {
    for (const source of ["function () { [native code] }", "", "   ", "1 +", "not a function at all"]) {
      const outcome = durable(source);

      assert.equal(outcome.kind, "UNREADABLE", source);
      assert.equal(outcome.kind === "UNREADABLE" ? outcome.reason.code : "", "BODY_SOURCE_NOT_AVAILABLE", source);
    }
  });

  it("names the missing source for native code, apart from a parse failure", () => {
    const outcome = durable("function () { [native code] }");

    assert.match(outcome.kind === "UNREADABLE" ? outcome.reason.detail : "", /no source text/);
  });

  it("BODY_SCAN_BOUND_REACHED: the source above the byte bound", () => {
    const outcome = durable(`async (ctx) => { const x = '${"a".repeat(1_048_576)}'; }`);

    assert.equal(outcome.kind === "UNREADABLE" ? outcome.reason.code : "", "BODY_SCAN_BOUND_REACHED");
  });

  it("BODY_SCAN_BOUND_REACHED: the nesting above the depth bound, with no stack overflow", () => {
    const nested = `async (ctx) => { ${"[".repeat(300)}${"]".repeat(300)}; }`;
    const outcome = durable(nested);

    assert.equal(outcome.kind === "UNREADABLE" ? outcome.reason.code : "", "BODY_SCAN_BOUND_REACHED");
  });
});

describe("body scan: the host problems", () => {
  const subject = { kind: "WORKFLOW_VERSION", name: "process_order", version: 2 } as const;
  const site = { file: "orders.ts", line: 12, column: 3 };

  it("one problem per finding, with the subject of the workflow version, the place of the body and the position in it", () => {
    const problems = problemsOfScan(durable("async (ctx) => { Date.now(); Math.random(); }"), subject, site);

    assert.deepEqual(toHostProblemDtos(problems), [
      { code: "DURABLE_BODY_READS_CLOCK", subject, detail: "Date.now at line 1, column 18 of the body", site },
      { code: "DURABLE_BODY_READS_RANDOMNESS", subject, detail: "Math.random at line 1, column 30 of the body", site },
    ]);
  });

  it("an unreadable body is one problem that names the cause", () => {
    const problems = problemsOfScan(durable("function () { [native code] }"), subject, undefined);

    assert.deepEqual(problems.map((problem) => problem.code), ["BODY_SOURCE_NOT_AVAILABLE"]);
  });

  it("a clean body gives no problem", () => {
    assert.deepEqual(problemsOfScan(durable("async (ctx) => { await ctx.now(); }"), subject, site), []);
  });
});
