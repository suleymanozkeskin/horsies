// A problem that the client finds carries the place in the source of the program that the author has to look at: the
// definition, the `implement` call of a body, the call that made a graph node, or the line of a builder that threw. The
// serializer hands the place to the core, which gives it back with the problem. The last case needs the addon of this
// tree (PERENNIAL_NATIVE_ADDON_PATH). No database is opened.

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import path from "node:path";
import { describe, it } from "node:test";
import { fileURLToPath } from "node:url";

import { parseWithAcorn } from "../../perennial/src/check/acorn_parser.ts";
import { raiseSite } from "../../perennial/src/engine/caller_site.ts";
import { serializeDefinitions } from "../../perennial/src/engine/serialize.ts";
import { AllOf, check, defineDurableFunction, defineGraph, Definitions, defineTask, Duration, h, ignore, implement, type KeyedRunLimit, ok, QuorumOf, RunLimit, RunDeadline } from "../../perennial/src/index.ts";

const THIS_FILE = fileURLToPath(import.meta.url);
const LINES = readFileSync(THIS_FILE, "utf8").split("\n");

/** The number of the line of this file that ends with the comment `// <mark>`. */
function lineOf(mark: string): number {
  const index = LINES.findIndex((line) => line.endsWith(`// ${mark}`));
  assert.ok(index >= 0, `no line of this file ends with "// ${mark}"`);

  return index + 1;
}

const WORK = { output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(5) } as const;
const RUNS = { version: 1, input: h.int(), output: h.int(), execution: "SHARED_ASYNC", deadline: RunDeadline.after(Duration.minutes(5)) } as const;
const LIMIT = RunLimit("sites_limit", { initialMaxOpen: 1, whenFull: "REFUSE" });

const step = defineTask({ name: "sites_step", ...WORK, input: h.int() });

const keyed = defineTask({ // the definition with the wrong key
  name: "sites_keyed",
  ...WORK,
  input: h.object({ customer: h.string() }),
  // SAFETY: the type refuses this key field; the test gives it to the check at run time.
  runLimit: LIMIT.perKey({ field: "tenant" }) as unknown as KeyedRunLimit<unknown>,
});

const flow = defineDurableFunction({ name: "sites_flow", ...RUNS });

const flowBody = implement(flow, async (ctx, x) => { // the body of the flow
  const seed = Math.random();
  const picked = seed > 2 ? step : step;
  ignore(await ctx.runStep(picked, x));

  return ok(x);
});

const graph = defineGraph({ name: "sites_graph", ...RUNS });

const graphBody = implement(graph, {
  checkInputs: [0, 1],
  build(g, input) {
    if (input === 0) {
      throw new Error("no work"); // the builder throws
    }

    const only = g.task("only", step, input); // the call that makes the node

    return g.end({ output: only, completesWhen: AllOf([only]) });
  },
});

interface Site {
  readonly file: string;
  readonly line: number;
}

interface Bundle {
  readonly host_problems: readonly { readonly code: string; readonly detail: string; readonly site: Site | null }[];
  readonly blueprints: readonly { readonly node_sites: Readonly<Record<string, Site>> }[];
}

function bundleOf(definitions: Definitions): Bundle {
  // SAFETY: the bundle is the JSON object that the serializer writes.
  return JSON.parse(serializeDefinitions(definitions, { parseProgram: parseWithAcorn }).bundleJson) as Bundle;
}

const isThisFile = (file: string | undefined): boolean => file !== undefined && path.resolve(file) === THIS_FILE;

describe("the place of a problem that the client finds", () => {
  const bundle = bundleOf(
    Definitions({ tasks: [implement(step, async (_attempt, x) => ok(x)), implement(keyed, async () => ok(1))], workflows: [flowBody, graphBody] }),
  );

  const lineOfProblem = (code: string): number | undefined => {
    const problem = bundle.host_problems.find((candidate) => candidate.code === code);
    assert.ok(problem !== undefined, `no problem ${code}`);
    assert.ok(isThisFile(problem.site?.file), JSON.stringify(problem.site));

    return problem.site?.line;
  };

  it("is the definition for a problem of its options", () => {
    assert.equal(lineOfProblem("RUN_LIMIT_KEY_OF_ANOTHER_INPUT"), lineOf("the definition with the wrong key"));
  });

  it("is the implement call for a finding in a body, and the detail says where in the body it is", () => {
    assert.equal(lineOfProblem("DURABLE_BODY_READS_RANDOMNESS"), lineOf("the body of the flow"));
    assert.equal(lineOfProblem("WAIT_TARGETS_NOT_DECLARED"), lineOf("the body of the flow"));
    assert.match(bundle.host_problems.find((problem) => problem.code === "DURABLE_BODY_READS_RANDOMNESS")?.detail ?? "", /^Math\.random at line 2, column \d+ of the body$/u);
  });

  it("is the line that threw for a builder", () => {
    assert.equal(lineOfProblem("GRAPH_BUILDER_RAISED_ON_CHECK_INPUT"), lineOf("the builder throws"));
  });

  it("is the call that made the node for a problem of a graph node", () => {
    const [blueprint] = bundle.blueprints;
    assert.deepEqual(Object.values(blueprint?.node_sites ?? {}).map((site) => site.line), [lineOf("the call that makes the node")]);
  });

  it("is given back by check", () => {
    const result = check(Definitions({ tasks: [implement(keyed, async () => ok(1))] }));
    assert.ok(result.kind === "ERR");
    const [problem] = result.error.problems;
    assert.ok(problem !== undefined && "line" in problem.location, JSON.stringify(problem));
    assert.equal(problem.location.line, lineOf("the definition with the wrong key"));
  });

  it("is the call that made the node for a problem of its join, and the detail names the node and the numbers", () => {
    const joined = defineGraph({ name: "sites_quorum", ...RUNS });

    const joinedBody = implement(joined, {
      checkInputs: [1],
      build(g, input) {
        const a = g.task("a", step, input);
        const b = g.task("b", step, input, { waitsFor: QuorumOf(2, [a]) }); // the node that waits for the quorum

        return g.end({ output: b, completesWhen: AllOf([b]) });
      },
    });

    const result = check(Definitions({ tasks: [implement(step, async () => ok(1))], workflows: [joinedBody] }));
    assert.ok(result.kind === "ERR");
    const problem = result.error.problems.find((found) => found.code === "QUORUM_ABOVE_DEPENDENCY_COUNT");
    assert.ok(problem !== undefined, JSON.stringify(result.error.problems));
    assert.equal(problem.detail, "the join that the node `b` waits for needs 2 members, and it has 1");
    assert.ok("line" in problem.location, JSON.stringify(problem));
    assert.equal(problem.location.line, lineOf("the node that waits for the quorum"));
  });
});

describe("the place of a thrown value", () => {
  const withStack = (stack: string): Error => Object.assign(new Error("x"), { stack });

  it("is the first line of its stack in a file of the program", () => {
    const perennialFile = fileURLToPath(new URL("../../perennial/src/engine/graph.ts", import.meta.url));

    const rows = [
      "Error: x",
      "    at new Promise (<anonymous>)",
      "    at processTicksAndRejections (native:7:39)",
      "    at node:internal/process/task_queues:103:5",
      `    at task (${perennialFile}:10:3)`,
      "    at build (file:///srv/app/my%20graphs.ts:12:9)",
      "    at async Object.build [as run] (/srv/app/(admin)/graphs.ts:3:4)",
      "    at /srv/app/main.ts:1:1",
    ];

    assert.deepEqual(raiseSite(withStack(rows.join("\n"))), { file: "/srv/app/my graphs.ts", line: 12, column: 9 });
    assert.deepEqual(raiseSite(withStack(rows.slice(6).join("\n"))), { file: "/srv/app/(admin)/graphs.ts", line: 3, column: 4 });
    assert.deepEqual(raiseSite(withStack(rows.slice(7).join("\n"))), { file: "/srv/app/main.ts", line: 1, column: 1 });
  });

  it("is not known for a value that is no error, and for a stack with no file of the program", () => {
    assert.equal(raiseSite("no work"), undefined);
    assert.equal(raiseSite(withStack("Error: x\n    at native:7:39")), undefined);
  });
});
