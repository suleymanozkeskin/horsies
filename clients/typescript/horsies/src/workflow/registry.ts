// The graph workflow builders of an app: each listed builder with the kind tree of its parameters, the lookups by
// builder value and by builder name, the app view of the spec checks, and the output form of a graph for its reads.

import { encodeParametersWithReadBack } from "../codec/read-back.ts";
import { decodeParameters } from "../codec/reader.ts";
import type { CodecRefused } from "../codec/refusal.ts";
import { compileContract, type ContractRefused } from "../contract/compile.ts";
import type { QueueSetup } from "../config/queues.ts";
import { type ReadForm, readFormOf } from "../read/handle.ts";
import type { ContractLookup } from "../send/send.ts";
import type { DeclaredCodes } from "../contract/definition.ts";
import { type Kind, objectKind, type ObjectKind } from "../wire/kinds.ts";
import { isTaskOutcomeKind } from "../wire/task-outcome.ts";
import { err, ok, type Result } from "../wire/result.ts";
import { unreachable } from "../wire/unreachable.ts";
import type { BuilderLookup, SpecAppView } from "./checks.ts";
import { type BuilderRecord, builderRecord } from "./define.ts";
import type { NodeTarget } from "./node-checks.ts";

/**
 * A builder of the app's list: the builder value, its record, the kind tree of its parameters and the kind of the
 * success value of a child graph node of it.
 */
export type ListedBuilder = {
  readonly builder: object;
  readonly record: BuilderRecord;
  readonly params: ObjectKind;
  /**
   * The kind of the success value of a child graph node of the builder: the declared output kind, or the kind of
   * `NoGraphOutput` for a builder with no `outputType`. A builder with an `outputType` reads its own result with it
   * too.
   */
  readonly output: Kind;
};

/** The codes of a graph's result: open, since a graph holds the codes of many tasks. */
const OPEN_CODES: DeclaredCodes = Object.freeze({ kind: "open" });

/** The graph workflow builders of an app. */
export interface WorkflowRegistry {
  /** The listed builder of a builder value. */
  byBuilder(builder: object): BuilderLookup;
  /** The listed builder of a builder name: the builder of a child graph node, read back from the stored spec. */
  byName(builderName: string): BuilderLookup;
  /** The app view of the spec checks. */
  readonly view: SpecAppView;
  /** The listed builders, in list order. */
  readonly builders: readonly ListedBuilder[];
}

const NOT_LISTED: BuilderLookup = Object.freeze({ kind: "notListed" });

/** The listed form of a builder: its parameters compiled, or every refusal of them. */
export function listedBuilderOf(builder: object): Result<ListedBuilder, readonly ContractRefused[]> {
  const record = builderRecord(builder);
  const compiled = compileContract(record.paramsContract);

  return compiled.ok
    ? ok(Object.freeze({ builder, record, params: compiled.value.parameters, output: compiled.value.output }))
    : err(compiled.error);
}

/**
 * The registry of `builders`, with the app's tasks and queues. Pure. The names of `builders` are unique: the create
 * checks refuse a list with a repeated name before they build the registry.
 */
export function workflowRegistry(
  builders: readonly ListedBuilder[],
  tasks: ContractLookup,
  queues: QueueSetup,
): WorkflowRegistry {
  const byBuilder = new Map(builders.map((listed) => [listed.builder, lookupOf(listed)]));
  const byName = new Map(builders.map((listed) => [listed.record.name, lookupOf(listed)]));
  const lookupBuilder = (builder: object): BuilderLookup => byBuilder.get(builder) ?? NOT_LISTED;

  const view: SpecAppView = Object.freeze({
    task: (contract: object) => tasks.byContract(contract),
    builder: lookupBuilder,
    queues,
  });

  return Object.freeze({
    byBuilder: lookupBuilder,
    byName: (builderName: string): BuilderLookup => byName.get(builderName) ?? NOT_LISTED,
    view,
    builders: Object.freeze([...builders]),
  });
}

function lookupOf(listed: ListedBuilder): BuilderLookup {
  return Object.freeze({ kind: "listed", record: listed.record, params: listed.params, output: listed.output });
}

/**
 * The params value that a build gets for `given`: encoded with the plain parameters, read back, then decoded in the
 * worker form with every parameter (defaults filled). The same value that a child build gets from the stored text.
 * Pure.
 */
export function buildParams(params: ObjectKind, given: object): Result<object, CodecRefused> {
  const plain = objectKind(params.members.filter((member) => !isTaskOutcomeKind(member.kind)));
  const text = encodeParametersWithReadBack(plain, given);

  if (!text.ok) {
    return text;
  }

  const decoded = decodeParameters(params, text.value, "worker");

  return decoded.ok ? ok(Object(decoded.value)) : decoded;
}

/** The read form of a stored output, or the name of a builder that the app does not list (it has no form). */
export type OutputReadForm =
  | { readonly kind: "form"; readonly form: ReadForm }
  | { readonly kind: "builderNotListed"; readonly builderName: string };

/**
 * The read form of a graph's stored result: the output kind that the builder declares (`outputType`), or the kind of
 * `NoGraphOutput` for a builder with no `outputType`, with open custom codes. A builder with no `outputType` stores
 * the plain envelope with `ok` null, which reads as `NoGraphOutput`. A builder that the app does not list is
 * `builderNotListed`. Pure.
 */
export function workflowResultForm(builder: object, registry: WorkflowRegistry): OutputReadForm {
  return childGraphNodeForm(builder, registry);
}

/**
 * The read form of the success value of a child graph node of `builder`: the declared output kind, or the kind of
 * `NoGraphOutput` for a builder with no `outputType`, with open custom codes. A builder that the app does not list is
 * `builderNotListed`. Pure.
 */
function childGraphNodeForm(builder: object, registry: WorkflowRegistry): OutputReadForm {
  const listed = registry.byBuilder(builder);

  switch (listed.kind) {
    case "listed":
      return Object.freeze({
        kind: "form",
        form: Object.freeze({ kind: "readable", output: listed.output, codes: OPEN_CODES }),
      });
    case "notListed":
      return Object.freeze({ kind: "builderNotListed", builderName: builderRecord(builder).name });
    default:
      return unreachable(listed, "childGraphNodeForm");
  }
}

/**
 * The read form of the success value of a child graph node of `builder` from the builder itself (its declared output,
 * or `NoGraphOutput`), with open custom codes: the app need not list the builder. Effects: compiles the parameters
 * contract at its first use (see `compileContract`).
 */
export function declaredOutputForm(builder: object): ReadForm {
  const compiled = compileContract(builderRecord(builder).paramsContract);

  if (compiled.ok) {
    return Object.freeze({ kind: "readable", output: compiled.value.output, codes: OPEN_CODES });
  }

  const causes = compiled.error.map((refused) => `${refused.path}: ${refused.detail}`).join("; ");

  return Object.freeze({ kind: "unreadable", cause: `the graph workflow builder is refused: ${causes}` });
}

/**
 * The read form of what a node runs: its task's contract, or the success value of a child graph node of its builder
 * (the builder's declared output, or `NoGraphOutput`) with open codes.
 */
export function nodeTargetForm(target: NodeTarget, registry: WorkflowRegistry): OutputReadForm {
  switch (target.kind) {
    case "task":
      return Object.freeze({ kind: "form", form: readFormOf(target.contract) });
    case "graphWorkflow":
      return childGraphNodeForm(target.builder, registry);
    default:
      return unreachable(target, "nodeTargetForm");
  }
}
