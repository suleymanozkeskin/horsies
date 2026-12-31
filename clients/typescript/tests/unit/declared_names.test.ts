// The name that a step or child call of a durable body writes is the name of the variable, or of the object member, that
// holds the definition. The check reads that name in the source of the declaration (`perennial/src/check/declared_names.ts`):
// the name of the definition can be another one, or the name of another definition. The cases on the serializer need no
// addon. The cases on `check` need the addon of this tree (PERENNIAL_NATIVE_ADDON_PATH). No database is opened.

import assert from "node:assert/strict";
import { mkdtempSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { fileURLToPath, pathToFileURL } from "node:url";

import { parseWithAcorn } from "../../perennial/src/check/acorn_parser.ts";
import { declarationAt, declarationReader, type Declaration, type ReadSource } from "../../perennial/src/check/declared_names.ts";
import { serializeDefinitions } from "../../perennial/src/engine/serialize.ts";
import { readSourceFile } from "../../perennial/src/engine/source_text.ts";
import { check, defineDurableFunction, Definitions, defineTask, Duration, h, ignore, implement, ok, RunDeadline } from "../../perennial/src/index.ts";

const COMMON = { input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(5) } as const;
const FLOW = { version: 1, input: h.int(), output: h.int(), execution: "SHARED_ASYNC", deadline: RunDeadline.NO_DEADLINE } as const;

// ---- one declaration in a text; `¦` stands at the position that the runtime gives

const NAMED: Readonly<Record<string, readonly [source: string, name: string]>> = {
  "a constant": ["export const sendEmail = ¦defineTask({})", "sendEmail"],
  "a constant with its type": ["const sendEmail: TaskDefinition<number, number, never> = ¦defineTask({})", "sendEmail"],
  "a constant whose type is one name": ["const left: Single = ¦defineGraph({})", "left"],
  "a constant whose type is a name of a namespace": ["const left: shapes.Single = ¦defineGraph({})", "left"],
  "a constant whose type ends with a name": ["const left: Double | Single = ¦defineGraph({})", "left"],
  "a constant with its type on the next line": ["const left:\n  Single = ¦defineGraph({})", "left"],
  "a variable that is set after a typed one": ["let first: Single;\nleft = ¦defineGraph({})", "left"],
  "a typed member of a class": ["class Graphs {\n  static readonly left: Single = ¦defineGraph({});\n}", "left"],
  "a constant with a function in its type": ["const sendEmail: Made<() => number> = ¦defineTask({})", "sendEmail"],
  "a constant with the call on the next line": ["const sendEmail =\n  ¦defineTask({})", "sendEmail"],
  "a call through a namespace": ["const sendEmail = perennial.¦defineTask({})", "sendEmail"],
  "a call with its type arguments": ["const sendEmail = ¦defineTask<number, number>({})", "sendEmail"],
  "a static member of a class": ["class Tasks {\n  static readonly sendEmail = ¦defineTask({});\n}", "sendEmail"],
  "a member of an exports object": ["exports.sendEmail = ¦defineTask({})", "sendEmail"],
  "a variable that is set later": ["let sendEmail;\nsendEmail = ¦defineTask({})", "sendEmail"],
  "a constant behind the mark of a bundler": ["const sendEmail = /* @__PURE__ */ ¦defineTask({})", "sendEmail"],
  "a name with letters of another alphabet": ["const gönder = ¦defineTask({})", "gönder"],
  "a member of an object": ["const tasks = { charge: ¦defineTask({}) }", "charge"],
  "a member behind comments": ["const tasks = { // the tasks\n  /** Sends one. */\n  sendEmail: ¦defineTask({}) }", "sendEmail"],
  "a member behind a line comment": ["const tasks = {\n  first,\n  // Sends one: now.\n  sendEmail: ¦defineTask({}) }", "sendEmail"],
  "a member with a quoted name": ["const tasks = { 'send-email': ¦defineTask({}) }", "send-email"],
  "a variable of a bundle, position of the parenthesis": ["var r={input:u.int(),timeout:u.seconds(5)},e=s¦({name:\"x\"})", "e"],
  "a member in a bundle, position of the parenthesis": ["var e=s({}),t={charge:s¦({})}", "charge"],
};

const NOT_KNOWN: Readonly<Record<string, string>> = {
  "a typed member of a class with no other word": "class Graphs {\n  left: Single = ¦defineGraph({});\n}",
  "a returned value": "function make(name) { return ¦defineTask({ name }) }",
  "the value of an arrow function": "const make = (name) => ¦defineTask({ name })",
  "an argument": "const sendEmail = Object.freeze(¦defineTask({}))",
  "a member of a list": "const tasks = [¦defineTask({})]",
  "a default export": "export default ¦defineTask({})",
  "one branch of a condition": "const tasks = { charge: fast ? quick : ¦defineTask({}) }",
  "a position with no call": "const sendEmail = ¦5;",
  "a declaration further away than the text that is read": `const sendEmail${" ".repeat(4_096)} = ¦defineTask({})`,
};

function declarationIn(marked: string): Declaration {
  return declarationAt(marked.replace("¦", ""), marked.indexOf("¦"));
}

describe("the name of a declaration", () => {
  for (const [what, [source, name]] of Object.entries(NAMED)) {
    it(`is read from ${what}`, () => {
      assert.deepEqual(declarationIn(source), { kind: "NAMED", name });
    });
  }

  for (const [what, source] of Object.entries(NOT_KNOWN)) {
    it(`is not known for ${what}`, () => {
      assert.deepEqual(declarationIn(source), { kind: "NOT_KNOWN" });
    });
  }

  it("is read with one read of the file, and is not known for a file or a place that is not there", () => {
    const reads: string[] = [];

    const readSource: ReadSource = (file) => {
      reads.push(file);

      return file === "tasks.ts" ? "const a = defineTask({});\nconst b = defineTask({});\n" : undefined;
    };

    const declarationOf = declarationReader(readSource);
    assert.deepEqual(declarationOf({ file: "tasks.ts", line: 2, column: 11 }), { kind: "NAMED", name: "b" });
    assert.deepEqual(declarationOf({ file: "tasks.ts", line: 1, column: 11 }), { kind: "NAMED", name: "a" });
    assert.deepEqual(declarationOf({ file: "tasks.ts", line: 9, column: 1 }), { kind: "NOT_KNOWN" });
    assert.deepEqual(declarationOf({ file: "gone.ts", line: 1, column: 1 }), { kind: "NOT_KNOWN" });
    assert.deepEqual(declarationOf({ file: "gone.ts", line: 2, column: 1 }), { kind: "NOT_KNOWN" });
    assert.deepEqual(declarationOf(undefined), { kind: "NOT_KNOWN" });
    assert.deepEqual(reads, ["tasks.ts", "gone.ts"]);
  });
});

// ---- the targets of a body, from real declarations of this file

const sendEmail = defineTask({ name: "declared_send_email_v2", ...COMMON });
const emailOfLastYear = defineTask({ name: "declared_send_email", ...COMMON });
const jobs = { charge: defineTask({ name: "declared_charge_card", ...COMMON }) };
const refundOrder = defineDurableFunction({ name: "declared_refund_flow_v2", ...FLOW });
const orderFlow = defineDurableFunction({ name: "declared_order_flow", ...FLOW });

function taskNamed(name: string) {
  const definition = defineTask({ name, ...COMMON });

  return definition;
}

const factoryFirst = taskNamed("factory_first");
const factorySecond = taskNamed("factory_second");

const orderBody = implement(orderFlow, async (ctx, x) => {
  ignore(await ctx.runStep(sendEmail, x));
  ignore(await ctx.runInlineStep(jobs.charge, x));
  ignore(await ctx.runChild(refundOrder, x));

  return ok(x);
});

const refundBody = implement(refundOrder, async (_ctx, x) => ok(x));

const factoryBody = implement(orderFlow, async (ctx, x) => {
  ignore(await ctx.runStep(factoryFirst, x));

  return ok(x);
});

interface Bundle {
  readonly definitions: { readonly workflow_versions: readonly { readonly workflow_name: string; readonly step_definitions: readonly { readonly name: string }[] }[] };
  readonly body_scans: readonly { readonly workflow_name: string; readonly step_calls: readonly { readonly name: string }[]; readonly inline_step_tasks: readonly string[] }[];
  readonly host_problems: readonly { readonly code: string; readonly detail: string }[];
}

function bundleOf(definitions: Definitions, readSource: ReadSource | undefined = readSourceFile): Bundle {
  // SAFETY: the bundle is the JSON object that the serializer writes.
  return JSON.parse(serializeDefinitions(definitions, { parseProgram: parseWithAcorn, readSource }).bundleJson) as Bundle;
}

function edgesOf(bundle: Bundle, workflow: string): readonly string[] | undefined {
  return bundle.definitions.workflow_versions.find((version) => version.workflow_name === workflow)?.step_definitions.map((target) => target.name);
}

function stepCallsOf(bundle: Bundle, workflow: string): readonly string[] | undefined {
  return bundle.body_scans.find((scan) => scan.workflow_name === workflow)?.step_calls.map((call) => call.name);
}

describe("the targets of a durable body", () => {
  const taskOf = (definition: typeof sendEmail) => implement(definition, async (_attempt, x) => ok(x));

  it("are the definitions that the program holds under the names of the body, whatever the definitions are named", () => {
    const bundle = bundleOf(
      Definitions({ tasks: [taskOf(sendEmail), taskOf(emailOfLastYear), taskOf(jobs.charge)], workflows: [orderBody, refundBody] }),
    );

    assert.deepEqual(edgesOf(bundle, "declared_order_flow"), ["declared_send_email_v2", "declared_refund_flow_v2", "declared_charge_card"]);
    assert.deepEqual(bundle.body_scans.find((scan) => scan.workflow_name === "declared_order_flow")?.inline_step_tasks, ["declared_charge_card"]);
    assert.deepEqual(bundle.host_problems, []);
  });

  it("do not hold a listed task that only its definition gives the name of the variable", () => {
    const declaredSendEmail = defineTask({ name: "unlisted_task", ...COMMON });

    const body = implement(orderFlow, async (ctx, x) => {
      ignore(await ctx.runStep(declaredSendEmail, x));

      return ok(x);
    });

    const definitions = Definitions({ tasks: [taskOf(emailOfLastYear)], workflows: [body] });
    const bundle = bundleOf(definitions);
    assert.deepEqual(edgesOf(bundle, "declared_order_flow"), []);
    assert.deepEqual(bundle.host_problems, []);

    // The core refuses the call that no step definition of the version answers.
    assert.deepEqual(stepCallsOf(bundle, "declared_order_flow"), ["declaredSendEmail"]);

    const checked = check(definitions);
    assert.ok(checked.kind === "ERR" && checked.error.problems.some((problem) => problem.code === "STEP_CALL_NOT_IN_DEFINITIONS"));
  });

  it("are compared by the name of the definition for a factory, whose variable holds each definition for a moment", () => {
    const bundle = bundleOf(Definitions({ tasks: [taskOf(factoryFirst), taskOf(factorySecond)], workflows: [factoryBody] }));
    assert.deepEqual(edgesOf(bundle, "declared_order_flow"), ["factory_first"]);
  });

  it("are compared by the name of the definition when no source can be read", () => {
    const definitions = Definitions({ tasks: [taskOf(factoryFirst), taskOf(factorySecond)], workflows: [factoryBody] });
    assert.deepEqual(edgesOf(bundleOf(definitions, () => undefined), "declared_order_flow"), ["factory_first"]);
    assert.deepEqual(edgesOf(bundleOf(definitions, undefined), "declared_order_flow"), ["factory_first"]);
  });

  it("are found in a minified bundle: its text and its bodies have the same short names", async () => {
    const perennial = pathToFileURL(fileURLToPath(new URL("../../perennial/src/index.ts", import.meta.url))).href;
    const folder = mkdtempSync(path.join(os.tmpdir(), "perennial-minified-"));
    const file = path.join(folder, "bundle.mjs");
    const common = `input:u.int(),output:u.int(),execution:"SHARED_ASYNC"`;

    writeFileSync(
      file,
      `import{defineTask as s,defineDurableFunction as d,Definitions as D,implement as i,Duration as T,RunDeadline as R,h as u,ok as k}from${JSON.stringify(perennial)};` +
        `var r={${common},timeout:T.seconds(5)},c=s({name:"send_email",...r}),e=s({name:"send_email_v2",...r}),t={charge:s({name:"charge_card",...r})},` +
        `p=d({name:"minified_flow",version:1,${common},deadline:R.NO_DEADLINE}),` +
        `m=D({tasks:[c,e,t.charge].map((n)=>i(n,async(o,x)=>k(x))),workflows:[i(p,async(o,n)=>(await o.runStep(e,n),await o.runStep(t.charge,n),k(n)))]});` +
        `export{m as definitions};\n`,
    );

    // SAFETY: the module above exports `definitions`, made by `Definitions` of this package.
    const { definitions } = (await import(pathToFileURL(file).href)) as { readonly definitions: Definitions };
    const bundle = bundleOf(definitions);
    assert.deepEqual(edgesOf(bundle, "minified_flow"), ["send_email_v2", "charge_card"]);
    assert.deepEqual(bundle.host_problems, []);
  });
});
