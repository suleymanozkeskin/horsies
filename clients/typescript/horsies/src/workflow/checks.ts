// The spec checks of a graph workflow build, in two gates, with the codes of the Rust client (`spec.rs`):
//
// 1. The name, the node count, the node ids, the references (every node that a node, the output or the success policy
//    names is a node of this build), and the returned object: an `output` member (a node or `noGraphOutput`) and an
//    error rule of `OnError`. A finding here stops the checks.
// 2. Every other check, with all findings together: the node options (queue, priority, deadline, join, context
//    sources), the contracts and child builders that the app lists, the success policy, each node's input, and the
//    output: an output node exactly when the builder declares `outputType`, of the declared type (`HRS-025`).
//
// No cycle check is needed: a node can name only nodes that the build made before it.

import { HorsiesErrorCode } from "../_catalog/error_codes.ts";
import type { SpecOnError } from "../_catalog/workflow_spec.ts";
import { isArray, isObjectLike, isString } from "../codec/values.ts";
import type { NonEmpty } from "../wire/builders.ts";
import type { Kind, ObjectKind } from "../wire/kinds.ts";
import { err, ok, type Result } from "../wire/result.ts";
import { unreachable } from "../wire/unreachable.ts";
import type { ListedLookup } from "../send/send.ts";
import type { QueueSetup } from "../config/queues.ts";
import type { BuildRun, BuildSession, RecordedNode } from "./builder.ts";
import { MAX_WORKFLOW_NODES } from "../_catalog/workflow_bounds.ts";
import { nodeSlot } from "./builder.ts";
import type { BuilderRecord, OutputDeclaration } from "./define.ts";
import { isNoGraphOutput } from "./no-output.ts";
import { type CheckedOutput, type CheckedPolicy, type CheckedSpec, finding, type SpecFinding } from "./findings.ts";
import { compileContract } from "../contract/compile.ts";
import { storedFormFits } from "./kind-match.ts";
import { checkNodes, type NodeTarget, sourceOutputOf } from "./node-checks.ts";

/** The longest node id, in characters. */
export const MAX_NODE_ID_LENGTH = 128;

/** A node id: letters, digits, `_`, `-`, `:` and `.`. */
const NODE_ID = /^[A-Za-z0-9_\-:.]+$/;

/** A builder of the app's list: its record and the kind tree of its parameters. */
export type BuilderLookup =
  | { readonly kind: "listed"; readonly record: BuilderRecord; readonly params: ObjectKind; readonly output: Kind }
  | { readonly kind: "notListed" };

/** The facts of the app that the checks read. */
export interface SpecAppView {
  /** The listed task of a contract: its compiled form and its queue route. */
  task(contract: object): ListedLookup;
  /** The listed builder of a graph workflow builder. */
  builder(builder: object): BuilderLookup;
  readonly queues: QueueSetup;
}

/** A build that passed the checks: the checked spec, and what each node runs, by node id. */
export type CheckedBuild = { readonly spec: CheckedSpec; readonly targets: ReadonlyMap<string, NodeTarget> };

/** The outcome of the checks of one build. */
export type BuildChecked = Result<CheckedBuild, NonEmpty<SpecFinding>>;

/**
 * The parts of the returned object that gate 1 finds: the output node and the success policy, as node indexes, and
 * the error rule.
 */
type Returned = { readonly output: CheckedOutput; readonly policy: CheckedPolicy; readonly onError: SpecOnError };

const NO_OUTPUT: CheckedOutput = Object.freeze({ kind: "noOutput" });

/** A run of a build that returned a value that is no thenable. */
export type ReturnedRun = Extract<BuildRun, { readonly kind: "returned" }>;

/**
 * The checks of one build of `record`: the nodes that it made and the value that it returned. Pure: the checks
 * encode the static members, and run no user code but the checks of zod schemas.
 */
export function checkBuild(record: BuilderRecord, run: ReturnedRun, view: SpecAppView): BuildChecked {
  const session = run.session;
  const nodes = session.nodes();
  const first = gateOne(record, session, nodes);
  const returnedParts = isObjectLike(run.returned) ? returnedOf(session, run.returned) : err([noReturnedObject()]);

  if (!returnedParts.ok) {
    first.push(...returnedParts.error);
  }

  const [stop, ...more] = first;

  if (stop !== undefined || !returnedParts.ok) {
    return err(nonEmpty(stop, more));
  }

  const checked = checkNodes(nodes, session, view);
  const policy = policyFindings(returnedParts.value.policy);
  const output = outputFindings(record, returnedParts.value.output, nodes, view);
  const second = [...(checked.ok ? [] : checked.error), ...policy, ...output];
  const [found, ...rest] = second;

  if (found !== undefined || !checked.ok) {
    return err(nonEmpty(found, rest));
  }

  const spec: CheckedSpec = {
    name: record.name,
    onError: returnedParts.value.onError,
    nodes: checked.value.nodes,
    output: returnedParts.value.output,
    successPolicy: returnedParts.value.policy,
  };

  return ok({ spec, targets: checked.value.targets });
}

function nonEmpty(first: SpecFinding | undefined, rest: readonly SpecFinding[]): NonEmpty<SpecFinding> {
  if (first === undefined) {
    throw new TypeError("checkBuild: a refused build with no finding");
  }

  return [first, ...rest];
}

/** The findings of gate 1 that the nodes give: the name, the count, the ids and the references. */
function gateOne(record: BuilderRecord, session: BuildSession, nodes: readonly RecordedNode[]): SpecFinding[] {
  const findings: SpecFinding[] = [];

  if (record.name.trim() === "") {
    findings.push(finding(HorsiesErrorCode.WORKFLOW_NO_NAME, "name", "a builder name must not be empty", []));
  }

  if (nodes.length === 0) {
    findings.push(finding(HorsiesErrorCode.WORKFLOW_NO_NODES, "nodes", "the build made no node", ["add at least one node"]));

    return findings;
  }

  if (session.madeCount() > MAX_WORKFLOW_NODES) {
    const detail = `the build made ${session.madeCount()} nodes, more than the limit of ${MAX_WORKFLOW_NODES}`;

    findings.push(
      finding(HorsiesErrorCode.WORKFLOW_TOO_MANY_NODES, "nodes", detail, [
        "split the nodes into child graph nodes; each child graph has its own limit",
      ]),
    );

    return findings;
  }

  findings.push(...idFindings(nodes), ...nodes.flatMap((node, index) => referenceFindings(session, node, index)));

  return findings;
}

/** The place of a node in a finding: `nodes[2] charge`; only `nodes[2]` for an id that breaks the id rule. Pure. */
export function nodePlace(index: number, node: RecordedNode): string {
  const id: unknown = node.options.nodeId;

  return isValidNodeId(id) ? `nodes[${index}] ${id}` : `nodes[${index}]`;
}

/**
 * Whether a node id is a string of the id pattern with at most `MAX_NODE_ID_LENGTH` characters. The type gives a
 * string; untyped code or a cast can give another value, which is not an id. Pure.
 */
function isValidNodeId(id: unknown): id is string {
  return isString(id) && id.length <= MAX_NODE_ID_LENGTH && NODE_ID.test(id);
}

/** `HRS-003` for each id that breaks the id rule, and `HRS-004` for each valid id that an earlier node has. Pure. */
function idFindings(nodes: readonly RecordedNode[]): readonly SpecFinding[] {
  const findings: SpecFinding[] = [];
  const seen = new Map<string, number>();

  nodes.forEach((node, index) => {
    const id: unknown = node.options.nodeId;

    if (!isValidNodeId(id)) {
      const detail = isString(id) ? `invalid node id ${JSON.stringify(id)}` : "invalid node id that is not a string";

      findings.push(
        finding(HorsiesErrorCode.WORKFLOW_INVALID_NODE_ID, `nodes[${index}]`, detail, [
          `a node id is a string that matches [A-Za-z0-9_\\-:.]+ and has at most ${MAX_NODE_ID_LENGTH} characters`,
        ]),
      );

      return;
    }

    const earlier = seen.get(id);

    if (earlier === undefined) {
      seen.set(id, index);
    } else {
      findings.push(
        finding(
          HorsiesErrorCode.WORKFLOW_DUPLICATE_NODE_ID,
          `nodes[${index}]`,
          `the node id "${id}" is also the id of nodes[${earlier}]`,
          [],
        ),
      );
    }
  });

  return findings;
}

/** `HRS-006` for each node that a node names and that is not a node of this build. */
function referenceFindings(session: BuildSession, node: RecordedNode, index: number): readonly SpecFinding[] {
  const named = [
    ...inputNodes(node.input),
    ...(node.options.waitsFor ?? []),
    ...(node.options.workflowContextFrom ?? []),
  ];

  return named.some((value) => !isNodeOf(session, value))
    ? [
        finding(
          HorsiesErrorCode.WORKFLOW_INVALID_DEPENDENCY,
          nodePlace(index, node),
          "the node names a node of another build",
          ["use the nodes that this build's g.task and g.graphWorkflow returned"],
        ),
      ]
    : [];
}

/** The input members that are node references of any build. Pure. */
function inputNodes(input: object): readonly object[] {
  return Object.values(input).filter(
    (value): value is object => isObjectLike(value) && nodeSlot(value).kind === "node",
  );
}

/** Whether `value` is a node of `session`. Pure. */
function isNodeOf(session: BuildSession, value: object): boolean {
  const slot = nodeSlot(value);

  return slot.kind === "node" && slot.session === session;
}

/** The help of every `HRS-011` finding: the two forms of the `output` member. */
const OUTPUT_HELP = "return { output: node } for a builder with outputType, or { output: noGraphOutput } for one with none";

/** `HRS-011`: the build returned an output that is no node of its own and not `noGraphOutput`. Pure. */
function foreignOutput(): SpecFinding {
  return finding(
    HorsiesErrorCode.WORKFLOW_INVALID_OUTPUT,
    "output",
    "the build returns an output that is no node of this build and not noGraphOutput",
    [OUTPUT_HELP],
  );
}

/** `HRS-011`: the returned object has no `output` member, or one that is `undefined`. Pure. */
function noOutputMember(): SpecFinding {
  return finding(HorsiesErrorCode.WORKFLOW_INVALID_OUTPUT, "output", "the build returns no output member", [OUTPUT_HELP]);
}

/** `HRS-011`: the build returned a value that is not an object. Pure. */
function noReturnedObject(): SpecFinding {
  return finding(HorsiesErrorCode.WORKFLOW_INVALID_OUTPUT, "output", "the build returns a value that is not an object", [
    OUTPUT_HELP,
  ]);
}

/** `HRS-033`: the returned error rule, shown as `shown`, is not `"fail"` or `"pause"`. Pure. */
function invalidOnError(shown: string): SpecFinding {
  return finding(HorsiesErrorCode.WORKFLOW_INVALID_DEFINITION_CONFIG, "onError", `onError ${shown} is not "fail" or "pause"`, [
    'return onError: "fail" or "pause", or leave it out for "fail"',
  ]);
}

/** The index of a node of `session`, or none. Pure. */
function indexIn(session: BuildSession, value: object): number | "foreign" {
  const slot = nodeSlot(value);

  return slot.kind === "node" && slot.session === session ? slot.index : "foreign";
}

/**
 * The output, the success policy and the error rule of the returned object, or every finding of them (`HRS-011`,
 * `HRS-012`, `HRS-033`). Gate 2 compares the output with the builder's declaration.
 */
function returnedOf(session: BuildSession, returned: object): Result<Returned, readonly SpecFinding[]> {
  const output = returnedOutputOf(session, returned);
  const policy = returnedPolicyOf(session, returned);
  const onError = returnedOnErrorOf(returned);

  if (output.ok && policy.ok && onError.ok) {
    return ok({ output: output.value, policy: policy.value, onError: onError.value });
  }

  return err([output, policy, onError].flatMap((part) => (part.ok ? [] : [part.error])));
}

/**
 * The `output` member of the returned object: `noOutput` for `noGraphOutput`, the index of a node of this build, or
 * `HRS-011` for a member that is left out, `undefined`, or another value. Pure.
 */
function returnedOutputOf(session: BuildSession, returned: object): Result<CheckedOutput, SpecFinding> {
  const given = "output" in returned ? returned.output : undefined;

  if (given === undefined) {
    return err(noOutputMember());
  }

  if (isNoGraphOutput(given)) {
    return ok(NO_OUTPUT);
  }

  const index = isObjectLike(given) ? indexIn(session, given) : "foreign";

  return index === "foreign" ? err(foreignOutput()) : ok(Object.freeze({ kind: "node", index }));
}

/** The success policy of the returned object as node indexes, or `HRS-012` when it names a foreign node. Pure. */
function returnedPolicyOf(session: BuildSession, returned: object): Result<CheckedPolicy, SpecFinding> {
  const policy = "successPolicy" in returned ? returned.successPolicy : undefined;

  if (policy === undefined) {
    return ok({ kind: "noPolicy" });
  }

  const read = isObjectLike(policy) ? policyOf(session, policy) : "foreign";

  return read === "foreign"
    ? err(
        finding(
          HorsiesErrorCode.WORKFLOW_INVALID_SUCCESS_POLICY,
          "successPolicy",
          "the policy names a node of another build",
          ["name only nodes that this build made"],
        ),
      )
    : ok(read);
}

/**
 * The error rule of the returned object: `FAIL` for `"fail"` or a member left out (`undefined` too), `PAUSE` for
 * `"pause"`, and `HRS-033` for another value. Pure.
 */
function returnedOnErrorOf(returned: object): Result<SpecOnError, SpecFinding> {
  const given: unknown = "onError" in returned ? returned.onError : undefined;

  switch (given) {
    case undefined:
    case "fail":
      return ok("FAIL");
    case "pause":
      return ok("PAUSE");
    default:
      return err(invalidOnError(isString(given) ? `"${given}"` : "that is not a string"));
  }
}

/** The cases and the optional nodes as indexes, or `foreign` when one is not a node of this build. Pure. */
function policyOf(session: BuildSession, policy: object): CheckedPolicy | "foreign" {
  const cases = "cases" in policy && isArray(policy.cases) ? policy.cases : [];
  const optional = "optional" in policy && isArray(policy.optional) ? policy.optional : [];

  const caseIndexes = cases.map((given) => {
    const required = isObjectLike(given) && "required" in given && isArray(given.required) ? given.required : [];

    return allObjects(required) ? indexesIn(session, required) : "foreign";
  });

  const optionalIndexes = allObjects(optional) ? indexesIn(session, optional) : "foreign";

  if (optionalIndexes === "foreign" || caseIndexes.some((indexes) => indexes === "foreign")) {
    return "foreign";
  }

  return {
    kind: "cases",
    cases: caseIndexes.filter((indexes): indexes is readonly number[] => indexes !== "foreign"),
    optional: optionalIndexes,
  };
}

function indexesIn(session: BuildSession, values: readonly object[]): readonly number[] | "foreign" {
  const indexes: number[] = [];

  for (const value of values) {
    const index = indexIn(session, value);

    if (index === "foreign") {
      return "foreign";
    }

    indexes.push(index);
  }

  return indexes;
}

/** Whether every item of a list is an object. Pure. */
function allObjects(values: readonly unknown[]): values is readonly object[] {
  return values.every((value) => isObjectLike(value));
}

/**
 * `HRS-025` when the output does not fit the builder's declaration: an output node exactly when the builder declares
 * `outputType`, and the type check below when it does. Pure.
 */
function outputFindings(
  record: BuilderRecord,
  output: CheckedOutput,
  nodes: readonly RecordedNode[],
  view: SpecAppView,
): readonly SpecFinding[] {
  const declaration: OutputDeclaration = record.outputDeclaration;

  switch (declaration.kind) {
    case "declared":
      return declaredOutputFindings(record, output, nodes, view);
    case "notDeclared":
      return undeclaredOutputFindings(output);
    default:
      return unreachable(declaration, "outputFindings");
  }
}

/** The output findings of a builder with `outputType`: an output node of the declared type. Pure. */
function declaredOutputFindings(
  record: BuilderRecord,
  output: CheckedOutput,
  nodes: readonly RecordedNode[],
  view: SpecAppView,
): readonly SpecFinding[] {
  switch (output.kind) {
    case "node":
      return outputTypeFindings(record, nodes[output.index], view);
    case "noOutput":
      return [
        finding(
          HorsiesErrorCode.WORKFLOW_OUTPUT_TYPE_MISMATCH,
          "output",
          "the builder declares outputType, but the build returns noGraphOutput",
          ["return { output: node } with a node of the declared type, or leave out outputType"],
        ),
      ];
    default:
      return unreachable(output, "declaredOutputFindings");
  }
}

/** The output findings of a builder with no `outputType`: `noGraphOutput`. Pure. */
function undeclaredOutputFindings(output: CheckedOutput): readonly SpecFinding[] {
  switch (output.kind) {
    case "node":
      return [
        finding(
          HorsiesErrorCode.WORKFLOW_OUTPUT_TYPE_MISMATCH,
          "output",
          "the build returns an output node, but the builder declares no outputType",
          ["declare the output node's type as outputType, or return { output: noGraphOutput }"],
        ),
      ];
    case "noOutput":
      return [];
    default:
      return unreachable(output, "undeclaredOutputFindings");
  }
}

/**
 * `HRS-025` when the output node's type is not the builder's declared output: their kinds do not have the same
 * stored form. An output node of a contract that the app does not list has a finding of its own. Pure.
 */
function outputTypeFindings(
  record: BuilderRecord,
  node: RecordedNode | undefined,
  view: SpecAppView,
): readonly SpecFinding[] {
  const declared = compileContract(record.paramsContract);
  const output = node === undefined ? { kind: "notKnown" as const } : sourceOutputOf(node, view);

  if (!declared.ok) {
    return [finding(HorsiesErrorCode.WORKFLOW_OUTPUT_TYPE_MISMATCH, "output", "the declared output does not compile", [])];
  }

  return output.kind === "known" && !storedFormFits(output.output, declared.value.output)
    ? [
        finding(
          HorsiesErrorCode.WORKFLOW_OUTPUT_TYPE_MISMATCH,
          "output",
          "the output node's type is not the declared output",
          ["return an output node whose output is the builder's declared output"],
        ),
      ]
    : [];
}

/** `HRS-012` for a policy with no case, and for a case with no required node. */
function policyFindings(policy: CheckedPolicy): readonly SpecFinding[] {
  switch (policy.kind) {
    case "noPolicy":
      return [];
    case "cases":
      if (policy.cases.length === 0) {
        return [
          finding(HorsiesErrorCode.WORKFLOW_INVALID_SUCCESS_POLICY, "successPolicy.cases", "a policy has no case", [
            "add at least one case",
          ]),
        ];
      }

      return policy.cases.flatMap((required, position) =>
        required.length === 0
          ? [
              finding(
                HorsiesErrorCode.WORKFLOW_INVALID_SUCCESS_POLICY,
                `successPolicy.cases[${position}]`,
                "a case has no required node",
                ["add at least one node to required"],
              ),
            ]
          : [],
      );
    default: {
      const unexpected: never = policy;

      throw new TypeError(`policyFindings: a policy outside its type: ${String(unexpected)}`);
    }
  }
}
