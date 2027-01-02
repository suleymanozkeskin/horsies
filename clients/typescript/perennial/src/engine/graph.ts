// Graph workflow builder (`AllOf`, `AnyOf`, `QuorumOf`, `outcomesOf`, `valuesOf`,
// and `GraphBuilder`) emitting `GRAPH_BLUEPRINT_DATA_VERSION` JSON.

import { PerennialDefect } from "../defect.ts";
import { NODE_CHILD_KEYS, NODE_SIGNAL_KEYS, NODE_SLEEP_KEYS, NODE_TASK_KEYS, requireKnownOptions } from "./option_keys.ts";
import { GRAPH_BLUEPRINT_DATA_VERSION } from "../_catalog/defaults.ts";
import { WalkWork, atOnce } from "./pieces.ts";
import { asSchemaInternal, memberOf, schemaTextInPieces } from "./schema.ts";
import type { SchemaInternal } from "./schema.ts";
import { isOptionalSchema } from "./schema_nodes.ts";
import { callerSite, type SourceSite } from "./caller_site.ts";
import { durationToMicros } from "./units.ts";
import type { RunLimitInternal } from "./definitions.ts";
import { limitKeyJsonText } from "./run_limit_key.ts";
import { startByFact, matchKeyOnWire } from "./definitions.ts";
import { hasLoneSurrogate } from "./text_utf8.ts";
import { brand } from "./types.ts";
import type {
  Queue,
  StartBy,
  Duration,
  EndHook,
  EndJoinNotMet,
  GraphBody,
  GraphBuilder,
  RunEndReason,
  GraphEnd,
  Join,
  JoinMember,
  JoinNode,
  Node,
  NodeOutcome,
  Origin,
  PublishedValue,
  Schema,
  SignalDefinition,
  SignalWaitNode,
  SleepNode,
  StepEndHookInput,
  TaskDefinition,
  WorkNode,
  WorkflowDefinition,
} from "./types.ts";
import { isTime, timeText } from "./value_kinds.ts";
import type { Instant } from "./value_kinds.ts";

interface EdgeDataJson {
  readonly from_step_seq: number;
  readonly allow_failure: boolean;
}

type JoinRuleJson = "ALL_OF" | "ANY_OF" | { readonly QUORUM_OF: { readonly min_met: number } };

type JoinMemberJson =
  | { readonly STEP: EdgeDataJson }
  | { readonly JOIN: JoinTreeJson };

interface JoinTreeJson {
  readonly rule: JoinRuleJson;
  readonly members: readonly JoinMemberJson[];
}

/** The mistakes of a graph builder that the check names with a code. */
export type GraphBuildMistakeCode =
  | "NODE_OF_ANOTHER_BUILDER"
  | "NODE_VALUE_USED_OUTSIDE_INPUT"
  | "TEXT_NOT_UTF8";

/** A mistake in the code of a graph builder, found while the builder runs. `check` reports it with `code`. */
export class GraphBuildMistake extends PerennialDefect {
  readonly code: GraphBuildMistakeCode;

  constructor(code: GraphBuildMistakeCode, detail: string) {
    super("GraphBuilder", `${code}: ${detail}`);
    this.name = "GraphBuildMistake";
    this.code = code;
  }
}

/** The whole numbers that the blueprint carries as the priority of a node: the 16-bit signed integer that the core
 * reads. The core judges the bound of a priority (1 to 100). */
const NODE_PRIORITY_CARRIED_MINIMUM = -32_768;
const NODE_PRIORITY_CARRIED_MAXIMUM = 32_767;

/** The priority of a node as the blueprint carries it: `null` for a node that names none. A value that the blueprint
 * cannot carry is a `PerennialDefect`. */
function nodePriority(nodeId: string, priority: number | undefined): number | null {
  if (priority === undefined) {
    return null;
  }

  if (!Number.isInteger(priority) || priority < NODE_PRIORITY_CARRIED_MINIMUM || priority > NODE_PRIORITY_CARRIED_MAXIMUM) {
    throw new PerennialDefect("GraphBuilder", `the priority of the node ${JSON.stringify(nodeId)} is ${String(priority)}, not 1 to 100`);
  }

  return priority;
}

/** The identity of one run of a graph builder. A node holds the identity of the run that made it. */
type BuilderIdentity = symbol;

interface NodeInternal extends Node {
  readonly _stepSeq: number;
  readonly _builder: BuilderIdentity;
  readonly _isJoinNode?: boolean | undefined;
  readonly _joinMembers?: readonly number[] | undefined;
}

interface EndedInternal {
  readonly [brand]: "Ended";
  readonly _stepSeq: number;
  readonly _builder: BuilderIdentity;
}

interface JoinInternal extends Join {
  readonly _rule: JoinRuleJson;
  readonly _members: readonly JoinMember[];
}

interface GraphEndInternal<O> extends GraphEnd<O> {
  readonly _outputStepSeq: number;
  readonly _completesWhen: Join;
}

/** Placeholder symbol carried inside Proxy stand-ins for dataflow binding extraction. */
const BINDING_SYM = Symbol("perennial.graph.binding");

type BindingPlaceholder = { readonly builder: BuilderIdentity } & (
  | { readonly kind: "NODE_VALUE"; readonly sourceStepSeq: number }
  | { readonly kind: "VALUES_OF"; readonly sourceStepSeqs: readonly number[] }
  | { readonly kind: "NODE_OUTCOME"; readonly sourceStepSeq: number }
  | { readonly kind: "OUTCOMES_OF"; readonly sourceStepSeqs: readonly number[] }
  | { readonly kind: "JOIN_OUTCOMES_OF"; readonly sourceStepSeqs: readonly number[] }
);

interface BindingHolder {
  readonly [BINDING_SYM]: BindingPlaceholder;
}

function makeBindingProxy<T>(placeholder: BindingPlaceholder): T {
  const target: Record<string | symbol, unknown> = {
    [BINDING_SYM]: placeholder,
  };

  // SAFETY: the stand-in is typed as the value that it stands for; any read of it other than the binding read throws.
  return new Proxy(target, {
    get(obj, prop): unknown {
      if (prop === BINDING_SYM) {
        return obj[BINDING_SYM];
      }

      throw new GraphBuildMistake(
        "NODE_VALUE_USED_OUTSIDE_INPUT",
        `a node value or outcome is only a stand-in; it can be passed as a whole to the input of a node (read: ${String(prop)})`,
      );
    },
  }) as unknown as T;
}

function extractBinding(value: unknown): BindingPlaceholder | null {
  if (value !== null && typeof value === "object" && BINDING_SYM in value) {
    return (/* SAFETY: runtime check and wire contract guarantee this narrowed type. */ value as BindingHolder)[BINDING_SYM];
  }

  return null;
}

function makeJoin(rule: JoinRuleJson, members: readonly JoinMember[]): Join {
  const join: JoinInternal = {
    [brand]: "Join",
    _rule: rule,
    _members: [...members],
  };

  return Object.freeze(join);
}

/** The members of a join: at least one. A join built with none anyway is the check problem `GRAPH_JOIN_WITHOUT_MEMBERS`. */
export type JoinMembers = readonly [JoinMember, ...JoinMember[]];

export function AllOf(members: JoinMembers): Join {
  return makeJoin("ALL_OF", members);
}

export function AnyOf(members: JoinMembers): Join {
  return makeJoin("ANY_OF", members);
}

export function QuorumOf(minCompleted: number, members: JoinMembers): Join {
  return makeJoin({ QUORUM_OF: { min_met: minCompleted } }, members);
}

/** The one builder run that made all `nodes` (not empty); nodes of two runs are a mistake. */
function sameBuilderOf(nodes: readonly NodeInternal[], call: string): BuilderIdentity {
  const first = nodes[0];

  if (first === undefined) {
    throw new PerennialDefect("GraphBuilder", `${call} needs at least one node`);
  }

  for (const node of nodes) {
    if (node._builder !== first._builder) {
      throw new GraphBuildMistake("NODE_OF_ANOTHER_BUILDER", `${call} got nodes of two runs of a builder`);
    }
  }

  return first._builder;
}

export function outcomesOf<O, E, N extends RunEndReason>(nodes: readonly WorkNode<O, E, N>[]): readonly NodeOutcome<O, E, N>[] {
  if (nodes.length === 0) {
    return Object.freeze([]);
  }

  const internals = nodes.map((n) => /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ n as unknown as NodeInternal);
  const builder = sameBuilderOf(internals, "outcomesOf");

  return makeBindingProxy<readonly NodeOutcome<O, E, N>[]>({
    builder,
    kind: "OUTCOMES_OF",
    sourceStepSeqs: internals.map((n) => n._stepSeq),
  });
}

export function valuesOf<O>(nodes: readonly WorkNode<O, unknown, RunEndReason>[]): readonly O[] {
  if (nodes.length === 0) {
    return Object.freeze([]);
  }

  const internals = nodes.map((n) => /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ n as unknown as NodeInternal);
  const builder = sameBuilderOf(internals, "valuesOf");

  return makeBindingProxy<readonly O[]>({
    builder,
    kind: "VALUES_OF",
    sourceStepSeqs: internals.map((n) => n._stepSeq),
  });
}

interface TaggedGraphMember {
  readonly [brand]?: string | undefined;
  readonly _rule?: JoinRuleJson | undefined;
  readonly _members?: readonly JoinMember[] | undefined;
  readonly _stepSeq?: number | undefined;
  readonly _builder?: BuilderIdentity | undefined;
}

function requireSameBuilder(member: { readonly _builder?: BuilderIdentity | undefined }, builder: BuilderIdentity, what: string): void {
  if (member._builder !== builder) {
    throw new GraphBuildMistake("NODE_OF_ANOTHER_BUILDER", `${what} is a node of another run of a builder`);
  }
}

/** The largest quorum that the blueprint holds: `min_met` is an unsigned number of 16 bits. */
const LARGEST_BLUEPRINT_QUORUM = 65_535;

/** The largest workflow version that the blueprint holds: a signed number of 16 bits. */
const LARGEST_BLUEPRINT_VERSION = 32_767;

/** The rule of a join as the blueprint holds it. A quorum outside the numbers of the blueprint becomes the nearest one,
 * which the check refuses with the code of the quorum. A quorum that is no whole number is a mistake of the builder. */
function encodeJoinRule(rule: JoinRuleJson): JoinRuleJson {
  if (typeof rule === "string") {
    return rule;
  }

  const count = rule.QUORUM_OF.min_met;

  if (!Number.isInteger(count)) {
    throw new PerennialDefect("GraphBuilder", `QuorumOf takes a whole number of members, got ${String(count)}`);
  }

  return { QUORUM_OF: { min_met: Math.min(Math.max(count, 0), LARGEST_BLUEPRINT_QUORUM) } };
}

/** The version of a child workflow or of an end hook. A version that no workflow can have is a mistake of the builder: the
 * check names the definition that has it. */
function encodeVersion(workflow: string, version: number): number {
  if (!Number.isInteger(version) || Math.abs(version) > LARGEST_BLUEPRINT_VERSION) {
    throw new PerennialDefect("GraphBuilder", `the workflow ${workflow} has the version ${String(version)}, which is not between 1 and ${LARGEST_BLUEPRINT_VERSION}`);
  }

  return version;
}

/** The microseconds of a deadline, from zero: the blueprint holds no number below it. The check refuses a deadline of zero,
 * so it refuses one below zero with the same code. */
function encodeDeadlineMicros(length: Duration, field: string): number {
  return Math.max(0, durationToMicros(length, field));
}

function encodeJoinTree(join: Join, builder: BuilderIdentity): JoinTreeJson {
  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const internal = join as unknown as JoinInternal;

  const members: JoinMemberJson[] = internal._members.map((member) => {
    // SAFETY: runtime check and wire contract guarantee this narrowed type.
    const tagged = member as unknown as TaggedGraphMember;

    if (tagged[brand] === "Join" && tagged._rule !== undefined && tagged._members !== undefined) {
      return { JOIN: encodeJoinTree(/* SAFETY: runtime check and wire contract guarantee this narrowed type. */ member as Join, builder) };
    }

    if (tagged[brand] === "Ended" && typeof tagged._stepSeq === "number") {
      requireSameBuilder(tagged, builder, "an ended() member of a join");

      return { STEP: { from_step_seq: tagged._stepSeq, allow_failure: true } };
    }

    if (typeof tagged._stepSeq === "number") {
      requireSameBuilder(tagged, builder, "a member of a join");

      return { STEP: { from_step_seq: tagged._stepSeq, allow_failure: false } };
    }

    throw new PerennialDefect("GraphBuilder", "invalid JoinMember passed to AllOf / AnyOf / QuorumOf");
  });

  return { rule: encodeJoinRule(internal._rule), members };
}

function encodeWaitsFor(waitsFor: Node | Join | undefined, builder: BuilderIdentity): JoinTreeJson | null {
  if (waitsFor === undefined) {
    return null;
  }

  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const tagged = waitsFor as unknown as TaggedGraphMember;

  if (tagged[brand] === "Join") {
    return encodeJoinTree(/* SAFETY: runtime check and wire contract guarantee this narrowed type. */ waitsFor as Join, builder);
  }

  if (typeof tagged._stepSeq === "number") {
    requireSameBuilder(tagged, builder, "waitsFor");

    return {
      rule: "ALL_OF",
      members: [{ STEP: { from_step_seq: tagged._stepSeq, allow_failure: false } }],
    };
  }

  throw new PerennialDefect("GraphBuilder", "waitsFor must be a Node or a Join");
}

interface BindingDataJson {
  readonly NODE_VALUE?: { readonly field: string; readonly source_step_seq: number };
  readonly VALUES_OF?: { readonly field: string; readonly source_step_seqs: readonly number[] };
  readonly NODE_OUTCOME?: { readonly field: string; readonly source_step_seq: number };
  readonly OUTCOMES_OF?: { readonly field: string; readonly source_step_seqs: readonly number[] };
  readonly JOIN_OUTCOMES_OF?: { readonly field: string; readonly source_step_seqs: readonly number[] };
}

/** The input schema that a task, a graph or a durable function holds. */
function inputSchemaOf(definition: unknown): SchemaInternal<unknown> {
  // SAFETY: every definition built by `defineTask`, `defineGraph` or `defineDurableFunction` holds `_signature`.
  const signature = (definition as { readonly _signature?: { readonly input: Schema<unknown> } })._signature;

  if (signature === undefined) {
    throw new PerennialDefect("GraphBuilder", "a node takes a definition made by defineTask, defineGraph or defineDurableFunction");
  }

  return asSchemaInternal(signature.input);
}

/** The fields of an object schema, looking through `h.optional`; `null` for any other schema. */
function objectFieldsOf(schema: SchemaInternal<unknown>): Readonly<Record<string, SchemaInternal<unknown>>> | null {
  const kind = schema._kind;

  switch (kind.tag) {
    case "object":
      return kind.fields;
    case "optional":
      return objectFieldsOf(kind.inner);
    case "recursive":
      return objectFieldsOf(kind.recursion.body);
    case "array":
    case "bool":
    case "bytes":
    case "decimal":
    case "enum":
    case "float":
    case "instant":
    case "int":
    case "int64":
    case "intEnum":
    case "json":
    case "map":
    case "nodeOutcome":
    case "none":
    case "plainDate":
    case "plainDateTime":
    case "plainTime":
    case "runEndHookInput":
    case "stepEndHookInput":
    case "string":
    case "union":
    case "uuid":
      return null;
  }
}

/** Refuses a stand-in of a node inside a nested value of a node input. The walk of the input shows it each object. */
function rejectBindingObject(value: object): void {
  if (BINDING_SYM in value) {
    throw new GraphBuildMistake(
      "NODE_VALUE_USED_OUTSIDE_INPUT",
      "a node value or outcome is only a stand-in; it can be passed as a whole member of the input of a node, not inside a nested value",
    );
  }
}

/** The stored text of `value` under `schema`. A value that does not fit is a defect of the graph code: the types allow no
 * such value. `depth`: the objects that the stored input puts around the value. One walk checks the value, writes its text
 * and refuses a stand-in inside it. */
function staticText(schema: SchemaInternal<unknown>, value: unknown, path: string, depth: number): string {
  // A graph input has no size bound here: the core judges the size of the definition.
  const text = atOnce(
    schemaTextInPieces(schema, value, new WalkWork(undefined, rejectBindingObject), Number.MAX_SAFE_INTEGER, path, depth),
  );

  if (!text.ok) {
    // The walk stops at the first member that does not fit: a stand-in after it is still the cause to name.
    rejectNestedBindings(value);
    throw new PerennialDefect("GraphBuilder", `a node input does not fit its schema: ${text.error.message}`);
  }

  return text.value;
}

function splitInputAndBindings(schema: SchemaInternal<unknown>, input: unknown, builder: BuilderIdentity): {
  readonly staticInputJson: string | null;
  readonly bindings: readonly BindingDataJson[];
} {
  const direct = extractBinding(input);

  if (direct !== null) {
    requireBindingBuilder(direct, builder);

    if (direct.kind !== "NODE_VALUE") {
      throw new GraphBuildMistake(
        "NODE_VALUE_USED_OUTSIDE_INPUT",
        "only a node value can be the whole input of a node",
      );
    }

    return {
      staticInputJson: null,
      bindings: [toBindingJson("", direct)],
    };
  }

  const fields = objectFieldsOf(schema);

  if (fields !== null && input !== null && typeof input === "object" && !Array.isArray(input)) {
    // SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here.
    const record = input as Record<string, unknown>;
    const staticMembers: string[] = [];
    const bindings: BindingDataJson[] = [];

    for (const [position, key] of Object.keys(record).entries()) {
      if (!Object.hasOwn(fields, key) && record[key] !== undefined) {
        throw new PerennialDefect("GraphBuilder", `a node input has a member that its schema does not name: [entry ${String(position)}]`);
      }
    }

    // The members stand in the order of the schema, as a send writes them: two equal inputs have one text.
    for (const [key, fieldSchema] of Object.entries(fields)) {
      const val = memberOf(record, key);
      const placeholder = extractBinding(val);

      if (placeholder !== null) {
        requireBindingBuilder(placeholder, builder);
        bindings.push(toBindingJson(key, placeholder));
      } else if (val !== undefined || isOptionalSchema(fieldSchema)) {
        // The input object is one level around each member. An absent optional member is written `null`, as a send writes it.
        staticMembers.push(`${JSON.stringify(key)}:${staticText(fieldSchema, val, `$.${key}`, 1)}`);
      }
    }

    return {
      staticInputJson: staticMembers.length > 0 || bindings.length === 0 ? `{${staticMembers.join(",")}}` : null,
      bindings,
    };
  }

  return {
    staticInputJson: staticText(schema, input, "$", 0),
    bindings: [],
  };
}

/** A node value or outcome is a stand-in for a whole member of an input: refuse one inside a nested value. */
function rejectNestedBindings(val: unknown): void {
  const pending: unknown[] = [val];
  // A value with a cycle is walked one time; its schema refuses it when it is written.
  const walked = new Set<object>();

  while (pending.length > 0) {
    const item = pending.pop();

    if (typeof item === "object" && item !== null) {
      if (walked.has(item)) {
        continue;
      }

      walked.add(item);
    }

    if (extractBinding(item) !== null) {
      throw new GraphBuildMistake(
        "NODE_VALUE_USED_OUTSIDE_INPUT",
        "a node value or outcome is only a stand-in; it can be passed as a whole member of the input of a node, not inside a nested value",
      );
    }

    if (Array.isArray(item)) {
      for (let i = 0; i < item.length; i += 1) {
        pending.push(item[i]);
      }
    } else if (item instanceof Map) {
      for (const value of item.values()) {
        pending.push(value);
      }
    } else if (item !== null && typeof item === "object" && isPlainObject(item)) {
      // SAFETY: a plain object has string keys; its members are walked as unknown values.
      const record = item as Record<string, unknown>;

      for (const key in record) {
        if (Object.hasOwn(record, key)) {
          pending.push(record[key]);
        }
      }
    }
  }
}

function isPlainObject(value: object): boolean {
  const prototype: unknown = Object.getPrototypeOf(value);

  return prototype === Object.prototype || prototype === null;
}

function requireBindingBuilder(placeholder: BindingPlaceholder, builder: BuilderIdentity): void {
  if (placeholder.builder !== builder) {
    throw new GraphBuildMistake("NODE_OF_ANOTHER_BUILDER", "a node value or outcome of another run of a builder is bound to this input");
  }
}

function toBindingJson(field: string, placeholder: BindingPlaceholder): BindingDataJson {
  switch (placeholder.kind) {
    case "NODE_VALUE":
      return { NODE_VALUE: { field, source_step_seq: placeholder.sourceStepSeq } };
    case "VALUES_OF":
      return { VALUES_OF: { field, source_step_seqs: placeholder.sourceStepSeqs } };
    case "NODE_OUTCOME":
      return { NODE_OUTCOME: { field, source_step_seq: placeholder.sourceStepSeq } };
    case "OUTCOMES_OF":
      return { OUTCOMES_OF: { field, source_step_seqs: placeholder.sourceStepSeqs } };
    case "JOIN_OUTCOMES_OF":
      return { JOIN_OUTCOMES_OF: { field, source_step_seqs: placeholder.sourceStepSeqs } };
  }
}

function encodeTimerTarget(until: Duration | Date | Instant): unknown {
  if (isTime(until)) {
    return { UNTIL: { instant: timeText(until) } };
  }

  return { AFTER_DURATION: { duration_micros: durationToMicros(until, "until") } };
}

function encodeTaskDeadline(startBy: StartBy | undefined): unknown {
  if (startBy === undefined) {
    return null;
  }

  const fact = startByFact(startBy);

  if (fact.kind === "AT") {
    return { AT: { instant: timeText(fact.instant), scope: fact.scope } };
  }

  return { AFTER_DUE: { micros: encodeDeadlineMicros(fact.duration, "startBy"), scope: fact.scope } };
}

function encodeChildDeadline(deadline: Duration | undefined): unknown {
  if (deadline === undefined) {
    return "OF_VERSION";
  }

  return { AFTER_DUE: { micros: encodeDeadlineMicros(deadline, "deadline") } };
}

export function encodeEndHooks(hooks: readonly unknown[] | undefined): readonly unknown[] {
  if (hooks === undefined || hooks.length === 0) {
    return [];
  }

  return hooks.map((hook) => {
    // SAFETY: runtime check and wire contract guarantee this narrowed type.
    const h = hook as unknown as {
      readonly _kind: "TASK" | "WORKFLOW";
      readonly _taskName?: string;
      readonly _startWithin?: Duration;
      readonly _workflowName?: string;
      readonly _workflowVersion?: number;
    };

    if (h._kind === "TASK") {
      if (h._taskName === undefined) {
        throw new PerennialDefect("EndHook", "a task end hook names no task: it was not built by EndHook.task");
      }

      return {
        TASK: {
          task_name: h._taskName,
          deadline:
            h._startWithin !== undefined
              ? { AFTER_END: { micros: encodeDeadlineMicros(h._startWithin, "endHooks.startWithin") } }
              : "NO_DEADLINE",
        },
      };
    }

    if (h._kind !== "WORKFLOW") {
      throw new PerennialDefect("EndHook", `an end hook has kind ${String(h._kind)}, which is neither TASK nor WORKFLOW`);
    }

    if (h._workflowName === undefined || h._workflowVersion === undefined) {
      throw new PerennialDefect("EndHook", "a workflow end hook names no workflow version: it was not built by EndHook.workflow");
    }

    return {
      WORKFLOW_VERSION: {
        workflow_name: h._workflowName,
        version: encodeVersion(h._workflowName, h._workflowVersion),
      },
    };
  });
}

function extractRunLimitKeyField(def: unknown): string | null {
  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const internal = def as { readonly _runLimitKeyField?: string | undefined };

  return internal._runLimitKeyField ?? null;
}

/** The input fields that a node binds to other nodes. */
/**
 * The one whole-value rule shared by Python, TypeScript and Rust graph builders:
 * no static input, and exactly one binding which is a `NODE_VALUE` binding with an empty field.
 */
export function isWholeValueInput(staticInputJson: string | null, bindings: readonly BindingDataJson[]): boolean {
  const [onlyBinding, ...otherBindings] = bindings;

  return (
    staticInputJson === null &&
    onlyBinding !== undefined &&
    otherBindings.length === 0 &&
    onlyBinding.NODE_VALUE?.field === ""
  );
}

function boundFieldsOf(bindings: readonly BindingDataJson[]): ReadonlySet<string> {
  return new Set(
    bindings.map(
      (binding) =>
        (binding.NODE_VALUE ?? binding.VALUES_OF ?? binding.NODE_OUTCOME ?? binding.OUTCOMES_OF ?? binding.JOIN_OUTCOMES_OF)
          ?.field ?? "",
    ),
  );
}

/**
 * The plain canonical JSON text of the key value of a node's run limit keyed by an input field: the bytes that a send of
 * the node's input carries. `null` for a target whose limit has another scope or that names no limit, for a key
 * field that the node binds (the core refuses that graph: `RUN_LIMIT_FIELD_IS_NODE_REFERENCE`), and for a whole-value
 * node (the core keys it from the real upstream value). An input whose key field has no key text is a defect.
 */
function nodeLimitKeyJson(def: unknown, input: unknown, boundFields: ReadonlySet<string>, wholeValueInput: boolean): string | null {
  // SAFETY: every definition built by `defineTask`, `defineGraph` or `defineDurableFunction` holds `_runLimit`.
  const limit = (def as { readonly _runLimit?: RunLimitInternal | undefined })._runLimit;

  if (limit === undefined || limit._scope !== "INPUT_FIELD") {
    return null;
  }

  if (wholeValueInput || (limit._keyField !== undefined && boundFields.has(limit._keyField))) {
    return null;
  }

  return limitKeyJsonText(limit, input, "GraphBuilder");
}

/** Execute a user `GraphBody` and serialize the built graph to `GRAPH_BLUEPRINT_DATA_VERSION` JSON. */
export function buildGraphBlueprintJson<I, O>(
  body: GraphBody<I, O>,
  input: I,
  origin: Origin,
  rootOrigin: Origin,
): string {
  return buildGraph({ body, input, origin, rootOrigin, siteOfNode: () => undefined }).blueprintJson;
}

/** A built graph, with the place of the builder call that made each node, by the step number of the node. */
export interface BuiltGraph {
  readonly blueprintJson: string;
  readonly nodeSites: ReadonlyMap<number, SourceSite>;
}

/** Builds a graph for the check: the run of the builder also takes the place of each node. */
export function buildGraphForCheck<I, O>(body: GraphBody<I, O>, input: I): BuiltGraph {
  const caller: Origin = { kind: "SENT_BY_CALLER" };

  return buildGraph({ body, input, origin: caller, rootOrigin: caller, siteOfNode: callerSite });
}

function buildGraph<I, O>({ body, input, origin, rootOrigin, siteOfNode }: {
  readonly body: GraphBody<I, O>;
  readonly input: I;
  readonly origin: Origin;
  readonly rootOrigin: Origin;
  /** The place of the builder call that makes a node; a run that needs no places gives none. */
  readonly siteOfNode: () => SourceSite | undefined;
}): BuiltGraph {
  const nodeSites = new Map<number, SourceSite>();
  const nodes: unknown[] = [];
  const builderId: BuilderIdentity = Symbol("perennial.graph.builder");
  let nextStepSeq = 1;

  function makeNodeBase(id: string, stepSeq: number): NodeInternal {
    if (hasLoneSurrogate(id)) {
      throw new GraphBuildMistake("TEXT_NOT_UTF8", `the node id ${JSON.stringify(id)} has a lone surrogate that UTF-8 cannot encode`);
    }

    const site = siteOfNode();

    if (site !== undefined) {
      nodeSites.set(stepSeq, site);
    }

    return {
      [brand]: "Node",
      id,
      _stepSeq: stepSeq,
      _builder: builderId,
      ended() {
        const ended: EndedInternal = { [brand]: "Ended", _stepSeq: stepSeq, _builder: builderId };

        return Object.freeze(ended);
      },
    };
  }

  const builder: GraphBuilder = {
    task<TI, TO, TE>(
      nodeId: string,
      task: TaskDefinition<TI, TO, TE>,
      taskInput: NoInfer<TI>,
      options?: {
        readonly waitsFor?: Node | Join | undefined;
        readonly startBy?: StartBy | undefined;
        readonly queue?: Queue | undefined;
        readonly priority?: number | undefined;
        readonly publishAs?: PublishedValue<NoInfer<TO>> | undefined;
        readonly endHooks?: readonly EndHook<StepEndHookInput<NoInfer<TI>, NoInfer<TO>, NoInfer<TE>>>[] | undefined;
        readonly among?: readonly TaskDefinition<TI, TO, TE>[] | undefined;
      },
    ): WorkNode<TO, TE> {
      requireKnownOptions(`g.task ${JSON.stringify(nodeId)}`, options, NODE_TASK_KEYS);

      const stepSeq = nextStepSeq++;
      const { staticInputJson, bindings } = splitInputAndBindings(inputSchemaOf(task), taskInput, builderId);
      const runLimitKeyField = extractRunLimitKeyField(task);
      const wholeValueInput = isWholeValueInput(staticInputJson, bindings);
      const limitKeyJsonText = nodeLimitKeyJson(task, taskInput, boundFieldsOf(bindings), wholeValueInput);

      nodes.push({
        step_seq: stepSeq,
        node_id: nodeId,
        waits_for: encodeWaitsFor(options?.waitsFor, builderId),
        body: {
          TASK: {
            task_name: task.name,
            queue_override: options?.queue?.name ?? null,
            priority_override: nodePriority(nodeId, options?.priority),
            static_input_json: staticInputJson,
            input_bindings: bindings,
            publish_as: options?.publishAs?.name ?? null,
            end_hooks: encodeEndHooks(options?.endHooks),
            run_limit_key_field: runLimitKeyField,
            limit_key_json: limitKeyJsonText,
            deadline: encodeTaskDeadline(options?.startBy),
            among: options?.among?.map((definition) => definition.name) ?? null,
          },
        },
      });

      const base = makeNodeBase(nodeId, stepSeq);

      return Object.freeze({
        ...base,
        value(): TO {
          return makeBindingProxy<TO>({ builder: builderId, kind: "NODE_VALUE", sourceStepSeq: stepSeq });
        },
        outcome(): NodeOutcome<TO, TE> {
          return makeBindingProxy<NodeOutcome<TO, TE>>({ builder: builderId, kind: "NODE_OUTCOME", sourceStepSeq: stepSeq });
        },
      });
    },

    // The three overloads of `child` (a task-free durable function, a graph) share this implementation.
    // SAFETY: `child` takes the options of `GraphBuilder['child']` and adds the internal end-hook field; the public type is the contract.
    child: (function child<CI, CO, CE>(
      nodeId: string,
      workflow: WorkflowDefinition<CI, CO, CE>,
      childInput: NoInfer<CI>,
      options?: {
        readonly waitsFor?: Node | Join | undefined;
        readonly deadline?: Duration | undefined;
        readonly priority?: number | undefined;
        readonly endHooks?: readonly EndHook<unknown>[] | undefined;
        readonly among?: readonly WorkflowDefinition<CI, CO, CE>[] | undefined;
      },
    ): WorkNode<CO, CE | EndJoinNotMet> {
      requireKnownOptions(`g.child ${JSON.stringify(nodeId)}`, options, NODE_CHILD_KEYS);

      const stepSeq = nextStepSeq++;
      const { staticInputJson, bindings } = splitInputAndBindings(inputSchemaOf(workflow), childInput, builderId);
      const runLimitKeyField = extractRunLimitKeyField(workflow);
      const wholeValueInput = isWholeValueInput(staticInputJson, bindings);
      const limitKeyJsonText = nodeLimitKeyJson(workflow, childInput, boundFieldsOf(bindings), wholeValueInput);

      nodes.push({
        step_seq: stepSeq,
        node_id: nodeId,
        waits_for: encodeWaitsFor(options?.waitsFor, builderId),
        body: {
          CHILD_WORKFLOW: {
            workflow_name: workflow.name,
            version: encodeVersion(workflow.name, workflow.version),
            priority_override: nodePriority(nodeId, options?.priority),
            static_input_json: staticInputJson,
            input_bindings: bindings,
            publish_as: null,
            end_hooks: encodeEndHooks(options?.endHooks),
            when_parent_ends: "CANCEL",
            run_limit_key_field: runLimitKeyField,
            limit_key_json: limitKeyJsonText,
            deadline: encodeChildDeadline(options?.deadline),
            among: options?.among?.map((definition) => definition.name) ?? null,
          },
        },
      });

      const base = makeNodeBase(nodeId, stepSeq);

      return Object.freeze({
        ...base,
        value(): CO {
          return makeBindingProxy<CO>({ builder: builderId, kind: "NODE_VALUE", sourceStepSeq: stepSeq });
        },
        outcome(): NodeOutcome<CO, CE | EndJoinNotMet> {
          return makeBindingProxy<NodeOutcome<CO, CE | EndJoinNotMet>>({
            builder: builderId,
            kind: "NODE_OUTCOME",
            sourceStepSeq: stepSeq,
          });
        },
      });
    }) as unknown as GraphBuilder["child"],

    signalWait<N extends string, P>(
      nodeId: string,
      signal: SignalDefinition<N, P, never>,
      options: {
        readonly waitsFor?: Node | Join | undefined;
        readonly until: Duration | Date | Instant;
        readonly matchKey?: string | undefined;
      },
    ): SignalWaitNode<P> {
      requireKnownOptions(`g.signalWait ${JSON.stringify(nodeId)}`, options, NODE_SIGNAL_KEYS);

      const stepSeq = nextStepSeq++;

      nodes.push({
        step_seq: stepSeq,
        node_id: nodeId,
        waits_for: encodeWaitsFor(options.waitsFor, builderId),
        body: {
          SIGNAL_WAIT: {
            signal_name: signal.name,
            match_key: matchKeyOnWire(signal, options.matchKey),
            until: encodeTimerTarget(options.until),
            publish_as: null,
          },
        },
      });

      const base = makeNodeBase(nodeId, stepSeq);

      return Object.freeze({
        ...base,
        value(): P {
          return makeBindingProxy<P>({ builder: builderId, kind: "NODE_VALUE", sourceStepSeq: stepSeq });
        },
        outcome(): NodeOutcome<P, never> {
          return makeBindingProxy<NodeOutcome<P, never>>({ builder: builderId, kind: "NODE_OUTCOME", sourceStepSeq: stepSeq });
        },
      });
    },

    sleep(
      nodeId: string,
      until: Duration | Date | Instant,
      options?: { readonly waitsFor?: Node | Join | undefined },
    ): SleepNode {
      requireKnownOptions(`g.sleep ${JSON.stringify(nodeId)}`, options, NODE_SLEEP_KEYS);

      const stepSeq = nextStepSeq++;

      nodes.push({
        step_seq: stepSeq,
        node_id: nodeId,
        waits_for: encodeWaitsFor(options?.waitsFor, builderId),
        body: {
          SLEEP: {
            target: encodeTimerTarget(until),
          },
        },
      });

      const base = makeNodeBase(nodeId, stepSeq);

      return Object.freeze({
        ...base,
        sleep: true as const,
        outcome(): NodeOutcome<null, never> {
          return makeBindingProxy<NodeOutcome<null, never>>({ builder: builderId, kind: "NODE_OUTCOME", sourceStepSeq: stepSeq });
        },
      });
    },

    join(nodeId: string, join: Join): JoinNode {
      const stepSeq = nextStepSeq++;

      nodes.push({
        step_seq: stepSeq,
        node_id: nodeId,
        waits_for: encodeJoinTree(join, builderId),
        body: "JOIN",
      });

      const base = makeNodeBase(nodeId, stepSeq);

      return Object.freeze({
        ...base,
        join,
        outcome(): NodeOutcome<null, never> {
          return makeBindingProxy<NodeOutcome<null, never>>({ builder: builderId, kind: "NODE_OUTCOME", sourceStepSeq: stepSeq });
        },
      });
    },

    end<EO>(rule: {
      readonly output: WorkNode<EO, unknown> | SignalWaitNode<EO>;
      readonly completesWhen: Join;
    }): GraphEnd<EO> {
      // SAFETY: runtime check and wire contract guarantee this narrowed type.
      const outInternal = rule.output as unknown as NodeInternal;

      requireSameBuilder(outInternal, builderId, "the output node of the end");

      const endObj: GraphEndInternal<EO> = {
        [brand]: "GraphEnd",
        _outputStepSeq: outInternal._stepSeq,
        _completesWhen: rule.completesWhen,
      };

      return Object.freeze(endObj);
    },

    origin(): Origin {
      return origin;
    },

    rootOrigin(): Origin {
      return rootOrigin;
    },
  };

  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const end = body.build(builder, input) as unknown as GraphEndInternal<O>;

  const blueprint = {
    data_version: GRAPH_BLUEPRINT_DATA_VERSION,
    nodes,
    end: {
      output_step_seq: end._outputStepSeq,
      completes_when: encodeJoinTree(end._completesWhen, builderId),
    },
  };

  return { blueprintJson: JSON.stringify(blueprint), nodeSites };
}
