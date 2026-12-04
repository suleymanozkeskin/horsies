// The app view of the spec checks over contract lists, and one build with its checks, for the workflow tests.

import assert from "node:assert/strict";

import { checkContractList, contractLookup } from "../../../horsies/src/app/contract-list.ts";
import type { QueueSetup } from "../../../horsies/src/config/queues.ts";
import { compileContract } from "../../../horsies/src/contract/compile.ts";
import { runBuild } from "../../../horsies/src/workflow/builder.ts";
import {
  type BuildChecked,
  checkBuild,
  type SpecAppView,
  type BuilderLookup,
} from "../../../horsies/src/workflow/checks.ts";
import { builderRecord } from "../../../horsies/src/workflow/define.ts";
import type { CheckedSpec, SpecFinding } from "../../../horsies/src/workflow/findings.ts";

/** The default queue mode. */
export const DEFAULT_QUEUES: QueueSetup = { kind: "default" };

/** The app view of `tasks` and `builders` under `queues`. Every listed contract and builder must compile. */
export function viewOf(
  tasks: readonly object[],
  builders: readonly object[],
  queues: QueueSetup = DEFAULT_QUEUES,
): SpecAppView {
  const listed = checkContractList(tasks, queues);

  assert.deepEqual(listed.refusals, []);

  const lookup = contractLookup(listed.entries);
  const byBuilder = new Map<object, BuilderLookup>(builders.map((builder) => [builder, listedBuilder(builder)]));

  return {
    task: (contract) => lookup.byContract(contract),
    builder: (builder) => byBuilder.get(builder) ?? { kind: "notListed" },
    queues,
  };
}

function listedBuilder(builder: object): BuilderLookup {
  const record = builderRecord(builder);
  const compiled = compileContract(record.paramsContract);

  assert(compiled.ok, `the params of ${record.name} compile`);

  return { kind: "listed", record, params: compiled.value.parameters, output: compiled.value.output };
}

/** The checks of one build of `workflow` with `params`. The build must return. */
export function checked(workflow: object, params: object, view: SpecAppView): BuildChecked {
  const record = builderRecord(workflow);
  const run = runBuild(record.build, params);

  assert.equal(run.kind, "returned");

  return run.kind === "returned" ? checkBuild(record, run, view) : assert.fail("the build did not return");
}

/** The checked spec of a build that passes. */
export function passedSpec(workflow: object, params: object, view: SpecAppView): CheckedSpec {
  const outcome = checked(workflow, params, view);

  assert(outcome.ok, outcome.ok ? "" : findingsText(outcome.error));

  return outcome.value.spec;
}

/** The codes of the findings of a build that fails, in order. */
export function findingCodes(workflow: object, params: object, view: SpecAppView): readonly string[] {
  const outcome = checked(workflow, params, view);

  assert(!outcome.ok, "the build has a finding");

  return outcome.error.map((found) => found.code);
}

/** The code and the place of each finding of a build that fails, in order. */
export function findingPlaces(workflow: object, params: object, view: SpecAppView): readonly (readonly [string, string])[] {
  const outcome = checked(workflow, params, view);

  assert(!outcome.ok, "the build has a finding");

  return outcome.error.map((found) => [found.code, found.place] as const);
}

/** The findings as text, for a failed assertion. */
export function findingsText(findings: readonly SpecFinding[]): string {
  return findings.map((found) => `${found.code} ${found.place}: ${found.detail}`).join("; ");
}
