// The body scan of the TypeScript client: it reads the source text of a durable body, of a `record` compute, of a graph
// builder or of a task body (`Function.prototype.toString()`), and lists the findings of the floor lists of
// `body_rules.ts` and the calls of the first parameter: the context, the builder or the attempt.
//
// The module is pure. It does no I/O and holds no state. The parser is a parameter: the caller gives a function that
// parses JavaScript text to an ESTree `Program` with locations. (The production parser of the design is the native
// bridge; this module reads only the ESTree shape, so any ESTree parser can serve.)
//
// What the scan does not do: it follows no call into a helper, no alias (`const now = Date.now`), no computed callee.
// What it cannot see passes with no warning (a rule of the check). A body that it cannot read is
// an `UNREADABLE` outcome, never a pass.

import { isMemberName, NAMED_MEMBER_MAXIMUM } from "./member_names.ts";
import {
  BODY_SCAN_DEPTH_MAXIMUM,
  BODY_SCAN_SOURCE_MAXIMUM_BYTES,
  BUILDER_RULES,
  DURABLE_BODY_RULES,
  isNodeMethod,
  isTargetMethod,
  RECORD_IO_RULES,
  TARGET_METHODS,
  type BodyFindingCode,
  isSendMethod,
  type NodeMethod,
  type PathRule,
  type SendMethod,
  type SiteForm,
  type TargetMethod,
} from "./body_rules.ts";

/** An ESTree node: a `type`, optional `loc`, and its other fields. Read through `field`. */
export interface AstNode {
  readonly type: string;
  readonly loc?: { readonly start: { readonly line: number; readonly column: number } } | undefined;
}

/** Parses JavaScript text to an ESTree `Program` with `loc` on each node. Throws on a syntax error. */
export type ParseProgram = (source: string) => AstNode;

/** What the scan reads: the source text and the kind of body. */
export interface BodyScanInput {
  readonly source: string;
  /** `DURABLE_BODY`: a durable function body. `GRAPH_BUILDER`: the `build` method of a graph. `TASK_BODY`: the body of a
   * task, which has no floor list. */
  readonly bodyKind: "DURABLE_BODY" | "GRAPH_BUILDER" | "TASK_BODY";
}

/** Where a finding is, in the source text of the body (line from 1, column from 0). */
export type SourcePosition =
  | { readonly kind: "AT"; readonly line: number; readonly column: number }
  | { readonly kind: "NOT_KNOWN" };

/** One finding: one code at one site. The same call written twice is two findings. */
export interface BodyFinding {
  readonly code: BodyFindingCode;
  readonly position: SourcePosition;
  /** The path text of the construct, for the detail of the problem (`Date.now`). */
  readonly construct: string;
}

/** Why a body cannot be read. Both are findings of `perennial check`. */
export type UnreadableCode = "BODY_SOURCE_NOT_AVAILABLE" | "BODY_SCAN_BOUND_REACHED";

export interface UnreadableBody {
  readonly code: UnreadableCode;
  readonly detail: string;
}

/** What the argument that names the target of a call is. */
export type CallTarget =
  /** A path of names that the body does not set (`sendEmail`, `tasks.sendEmail`). */
  | { readonly kind: "PATH"; readonly path: string }
  /** A path whose first name the body sets (a variable, a parameter): the scan does not follow what it holds. */
  | { readonly kind: "SET_IN_BODY"; readonly path: string }
  /** No argument, or an expression that is no path of names. */
  | { readonly kind: "EXPRESSION" };

/** What the options of a call write as `among`, the definitions that the call can start. */
export type CallAmong =
  | { readonly kind: "NOT_WRITTEN" }
  /** A list that the call writes out: `among: [byRoad, bySea]`. */
  | { readonly kind: "LISTED"; readonly targets: readonly CallTarget[] }
  /** A value that is no written list (`among: CARRIERS`), or a list with a spread. */
  | { readonly kind: "NOT_READABLE" };

/** A call of the context that names a step target by its first argument, or a call of the builder that names the target
 * of its node by its second one. */
export interface ContextTargetCall {
  readonly method: TargetMethod | NodeMethod;
  readonly target: CallTarget;
  readonly among: CallAmong;
  readonly position: SourcePosition;
}

/** A context call that names, by its first argument, a run that the body sends or starts outside itself. */
export interface ContextSendCall {
  readonly method: SendMethod;
  readonly target: CallTarget;
}

/** A call that reads another run or waits for its change. */
export interface ObservingCall {
  /** The path text of the called member (`ctx.state`, `ChangeOf.end`). */
  readonly path: string;
  /** The definition of that run, when the call writes it: `sendEmail` of `ctx.state(sendEmail.ref(runId))`. */
  readonly definition: CallTarget;
}

/** The patch that a `ctx.patchApplies(..)` call asks about. */
export type AskedPatch =
  /** The call makes the patch in place: `Patch("new_tax")`. */
  | { readonly kind: "MADE_IN_PLACE"; readonly name: string }
  /** A variable or another expression; `written` is its text. */
  | { readonly kind: "HELD_ELSEWHERE"; readonly written: string };

/** The context methods that read another run. */
const OBSERVING_METHODS: ReadonlySet<string> = new Set(["state", "published"]);

/** Why the check refuses the members of a `ctx.waitFirst`. */
export type NamedWaitFaultCode =
  | "WAIT_MEMBER_LIST_NOT_LITERAL"
  | "WAIT_MEMBER_NAME_NOT_LITERAL"
  | "WAIT_MEMBER_COUNT_ABOVE_MAXIMUM"
  | "WAIT_MEMBER_NAME_EMPTY"
  | "WAIT_MEMBER_NAME_NOT_IDENTIFIER";

export interface NamedWaitFault {
  readonly code: NamedWaitFaultCode;
  readonly position: SourcePosition;
}

/** The first fault of the members of a `waitFirst`, or `undefined`. `members`: the first argument of the call. */
function faultOfNamedMembers(members: AstNode | undefined): NamedWaitFaultCode | undefined {
  if (members?.type !== "ObjectExpression") {
    return "WAIT_MEMBER_LIST_NOT_LITERAL";
  }

  const properties = nodesOf(field(members, "properties"));

  if (properties.some((property) => property.type !== "Property")) {
    return "WAIT_MEMBER_LIST_NOT_LITERAL";
  }

  if (properties.some((property) => field(property, "computed") === true)) {
    return "WAIT_MEMBER_NAME_NOT_LITERAL";
  }

  if (properties.length > NAMED_MEMBER_MAXIMUM) {
    return "WAIT_MEMBER_COUNT_ABOVE_MAXIMUM";
  }

  // The name that each key states: of an identifier key and of a literal key.
  const names = properties.map((property) => {
    const key = field(property, "key");

    if (!isNode(key)) {
      return "";
    }

    return key.type === "Identifier" ? (stringField(key, "name") ?? "") : String(field(key, "value"));
  });

  if (names.includes("")) {
    return "WAIT_MEMBER_NAME_EMPTY";
  }

  return names.every(isMemberName) ? undefined : "WAIT_MEMBER_NAME_NOT_IDENTIFIER";
}

/** A member of `ChangeOf`, which waits for a change of another run: `ChangeOf.end`, `perennial.ChangeOf.published`. */
const CHANGE_OF_MEMBER = /(?:^|\.)ChangeOf\.\w+$/u;

/** The calls of the first parameter that the core scan facts are made from: the context of a durable body, the builder of a
 * graph, or the attempt of a task. */
export interface BodyCallFacts {
  readonly stepCalls: readonly ContextTargetCall[];
  readonly inlineStepCalls: readonly ContextTargetCall[];
  readonly sendCalls: readonly ContextSendCall[];
  readonly askedPatches: readonly AskedPatch[];
  /** The calls that read another run (`ctx.state`, `ctx.published`) or wait for its change (`ChangeOf.end(..)`). */
  readonly observingCalls: readonly ObservingCall[];
  /** The `ctx.waitFirst` calls whose members the check refuses, one fault for each call. */
  readonly namedWaitFaults: readonly NamedWaitFault[];
  /** The calls of a graph builder that make a node with a target. */
  readonly nodeCalls: readonly ContextTargetCall[];
  /** The members of the first parameter that the body names (`stopRequest` of `attempt.stopRequest()`), once each. */
  readonly memberNames: ReadonlySet<string>;
  /**
   * `METHOD_CALLS_ONLY`: the context name appears only as the object of a member (`ctx.runStep(..)`, `ctx.run`), so the
   * context calls above are every call of the body. `PASSED_ON`: it appears in another place (an argument, an
   * assignment, a computed member, a destructured parameter), or a method that names a target is taken without a call
   * (`const run = ctx.runStep`), so a call that the scan cannot see may exist.
   */
  readonly contextUse: "METHOD_CALLS_ONLY" | "PASSED_ON";
}

export type BodyScanOutcome =
  | { readonly kind: "SCANNED"; readonly findings: readonly BodyFinding[]; readonly facts: BodyCallFacts }
  | { readonly kind: "UNREADABLE"; readonly reason: UnreadableBody };

const NATIVE_CODE_MARK = "[native code]";
const WRAPPERS: readonly string[] = ["(", "({"];
const WRAPPER_CLOSERS: readonly string[] = [")", "})"];
const SKIPPED_FIELDS: ReadonlySet<string> = new Set(["type", "loc", "start", "end", "range"]);

type Mode = "BODY" | "RECORD";

interface Frame {
  readonly node: AstNode;
  readonly depth: number;
  readonly mode: Mode;
}

/** A named field of a node, or undefined. */
function field(node: AstNode, name: string): unknown {
  // SAFETY: an ESTree node is a plain object; `field` reads one named member of it and the caller narrows the result.
  return (node as unknown as Readonly<Record<string, unknown>>)[name];
}

function isNode(value: unknown): value is AstNode {
  // SAFETY: the value is a non-null object, checked first; its `type` member is read as unknown and then tested.
  return typeof value === "object" && value !== null && typeof (value as { type?: unknown }).type === "string";
}

function nodesOf(value: unknown): readonly AstNode[] {
  return Array.isArray(value) ? value.filter(isNode) : isNode(value) ? [value] : [];
}

function stringField(node: AstNode, name: string): string | undefined {
  const value = field(node, name);

  return typeof value === "string" ? value : undefined;
}

/** The dotted path of a callee or member chain (`process.hrtime.bigint`), or none when a part is not a name. Pure. */
function pathOf(node: AstNode): string | undefined {
  switch (node.type) {
    case "Identifier":
      return stringField(node, "name");
    case "ChainExpression": {
      const inner = field(node, "expression");

      return isNode(inner) ? pathOf(inner) : undefined;
    }

    case "MemberExpression": {
      const object = field(node, "object");
      const property = field(node, "property");

      if (!isNode(object) || !isNode(property)) {
        return undefined;
      }

      const head = pathOf(object);

      // SAFETY: the member is a string literal key; the `Literal` type and the string type of its value are tested first.
      const tail =
        field(node, "computed") === true
          ? property.type === "Literal" && typeof field(property, "value") === "string"
            ? (field(property, "value") as string)
            : undefined
          : property.type === "Identifier"
            ? stringField(property, "name")
            : undefined;

      return head === undefined || tail === undefined ? undefined : `${head}.${tail}`;
    }

    default:
      return undefined;
  }
}

function headOf(path: string): string {
  const dot = path.indexOf(".");

  return dot < 0 ? path : path.slice(0, dot);
}

/** What `argument` is as a step or child target. `namesOfBody` are the names that the body sets. Pure. */
function callTargetOf(argument: AstNode | undefined, namesOfBody: ReadonlySet<string>): CallTarget {
  const path = argument === undefined ? undefined : pathOf(argument);

  if (path === undefined) {
    return { kind: "EXPRESSION" };
  }

  return { kind: namesOfBody.has(headOf(path)) ? "SET_IN_BODY" : "PATH", path };
}

/** What the argument at `position` is as the target of a call. After a spread argument, no position is known. Pure. */
function targetArgument(args: readonly AstNode[], position: number, namesOfBody: ReadonlySet<string>): CallTarget {
  const isKnown = !args.slice(0, position + 1).some((argument) => argument.type === "SpreadElement");

  return callTargetOf(isKnown ? args[position] : undefined, namesOfBody);
}

/** What the options argument writes as `among`. Pure. */
function amongOf(options: AstNode | undefined, namesOfBody: ReadonlySet<string>): CallAmong {
  const properties = options?.type === "ObjectExpression" ? nodesOf(field(options, "properties")) : [];
  const written = properties.find((property) => nodesOf(field(property, "key")).some((key) => field(key, "name") === "among"));

  if (written === undefined) {
    return { kind: "NOT_WRITTEN" };
  }

  const list = nodesOf(field(written, "value"))[0];
  const elements = list?.type === "ArrayExpression" ? nodesOf(field(list, "elements")) : [];

  return elements.length === 0 || elements.some((element) => element.type === "SpreadElement")
    ? { kind: "NOT_READABLE" }
    : { kind: "LISTED", targets: elements.map((element) => callTargetOf(element, namesOfBody)) };
}

/** The floor lists of a kind of body. Pure. */
function rulesOf(bodyKind: BodyScanInput["bodyKind"]): typeof DURABLE_BODY_RULES {
  switch (bodyKind) {
    case "DURABLE_BODY":
      return DURABLE_BODY_RULES;
    case "GRAPH_BUILDER":
      return BUILDER_RULES;
    case "TASK_BODY":
      return [];
  }
}

/** Whether the scan of a kind of body reads the method from its calls, so that the method as a value hides calls. Pure. */
function isReadByItsCall(bodyKind: BodyScanInput["bodyKind"], name: string): boolean {
  switch (bodyKind) {
    case "DURABLE_BODY":
      return isTargetMethod(name);
    case "GRAPH_BUILDER":
      return isNodeMethod(name);
    case "TASK_BODY":
      return false;
  }
}

/** The definition of the run `argument`: `sendEmail.ref(runId)` writes it, and any other expression does not. Pure. */
function definitionOfRun(argument: AstNode | undefined, namesOfBody: ReadonlySet<string>): CallTarget {
  const callee = argument?.type === "CallExpression" ? field(argument, "callee") : undefined;
  const path = isNode(callee) ? pathOf(callee) : undefined;

  if (path === undefined || !path.endsWith(".ref")) {
    return { kind: "EXPRESSION" };
  }

  return { kind: namesOfBody.has(headOf(path)) ? "SET_IN_BODY" : "PATH", path: path.slice(0, -".ref".length) };
}

/** The patch that the first argument of a `patchApplies` call gives. Pure. */
function askedPatchOf(argument: AstNode | undefined): AskedPatch {
  if (argument === undefined) {
    return { kind: "HELD_ELSEWHERE", written: "no argument" };
  }

  if (argument.type === "CallExpression") {
    const callee = field(argument, "callee");
    const path = isNode(callee) ? pathOf(callee) : undefined;
    const name = nodesOf(field(argument, "arguments"))[0];
    const text = name?.type === "Literal" ? field(name, "value") : undefined;

    if (path !== undefined && path.slice(path.lastIndexOf(".") + 1) === "Patch" && typeof text === "string") {
      return { kind: "MADE_IN_PLACE", name: text };
    }
  }

  return { kind: "HELD_ELSEWHERE", written: pathOf(argument) ?? "an expression" };
}

/** `path` without a leading name of the global object: `globalThis.setTimeout` is `setTimeout`, and `global` is the name of
 * Node for the same object. Pure. */
function pathInTheGlobalObject(path: string): string {
  const inner = /^(?:globalThis|global)\.(.+)$/u.exec(path)?.[1];

  return inner === undefined ? path : pathInTheGlobalObject(inner);
}

function ruleMatches(rule: PathRule, writtenPath: string): boolean {
  const path = pathInTheGlobalObject(writtenPath);

  return rule.match === "EXACT" ? path === rule.path : path.startsWith(`${rule.path}.`);
}

function formAllows(rule: SiteForm, site: SiteForm): boolean {
  return rule === site || (rule === "CALL_OR_NEW" && (site === "CALL" || site === "NEW"));
}

function positionOf(node: AstNode, firstLineShift: number): SourcePosition {
  const start = node.loc?.start;

  if (start === undefined) {
    return { kind: "NOT_KNOWN" };
  }

  return { kind: "AT", line: start.line, column: start.line === 1 ? Math.max(0, start.column - firstLineShift) : start.column };
}

/** Walks `root` with an explicit stack, calling `visit` on each node. Returns false when the depth bound was reached. */
function walk(root: AstNode, rootMode: Mode, visit: (frame: Frame) => readonly Frame[] | undefined): boolean {
  const stack: Frame[] = [{ node: root, depth: 0, mode: rootMode }];

  while (stack.length > 0) {
    const frame = stack.pop();

    if (frame === undefined) {
      break;
    }

    if (frame.depth > BODY_SCAN_DEPTH_MAXIMUM) {
      return false;
    }

    const override = visit(frame);

    const children =
      override ??
      Object.keys(frame.node)
        .filter((key) => !SKIPPED_FIELDS.has(key))
        .flatMap((key) => nodesOf(field(frame.node, key)))
        .map((child): Frame => ({ node: child, depth: frame.depth + 1, mode: frame.mode }));

    for (let index = children.length - 1; index >= 0; index -= 1) {
      const child = children[index];

      if (child !== undefined) {
        stack.push(child);
      }
    }
  }

  return true;
}

/** The names that the body text declares anywhere (parameters, variables, functions, classes, catch parameters). */
function declaredNames(root: AstNode): { readonly names: ReadonlySet<string>; readonly complete: boolean } {
  const names = new Set<string>();

  const addPattern = (pattern: unknown): void => {
    const pending: unknown[] = [pattern];

    while (pending.length > 0) {
      const next = pending.pop();

      if (!isNode(next)) {
        continue;
      }

      switch (next.type) {
        case "Identifier":
          names.add(stringField(next, "name") ?? "");
          break;
        case "ObjectPattern":
          pending.push(...nodesOf(field(next, "properties")));
          break;
        case "Property":
          pending.push(field(next, "value"));
          break;
        case "ArrayPattern":
          pending.push(...nodesOf(field(next, "elements")));
          break;
        case "RestElement":
          pending.push(field(next, "argument"));
          break;
        case "AssignmentPattern":
          pending.push(field(next, "left"));
          break;
        default:
          break;
      }
    }
  };

  const complete = walk(root, "BODY", ({ node }) => {
    switch (node.type) {
      case "VariableDeclarator":
        addPattern(field(node, "id"));
        break;
      case "FunctionDeclaration":
      case "FunctionExpression":
      case "ArrowFunctionExpression":
        addPattern(field(node, "id"));
        nodesOf(field(node, "params")).forEach(addPattern);
        break;
      case "ClassDeclaration":
      case "ClassExpression":
        addPattern(field(node, "id"));
        break;
      case "CatchClause":
        addPattern(field(node, "param"));
        break;
      default:
        break;
    }

    return undefined;
  });

  return { names, complete };
}

/** The function node of the body text: the function, the arrow, or the method of a shorthand `build(g, input) {...}`. */
function functionOf(program: AstNode, wrapperIndex: number): AstNode | undefined {
  const statement = nodesOf(field(program, "body"))[0];
  const expression = statement === undefined ? undefined : field(statement, "expression");

  if (!isNode(expression)) {
    return undefined;
  }

  if (wrapperIndex === 0) {
    return expression.type === "FunctionExpression" || expression.type === "ArrowFunctionExpression" ? expression : undefined;
  }

  const property = nodesOf(field(expression, "properties"))[0];
  const value = property === undefined ? undefined : field(property, "value");

  return isNode(value) && value.type === "FunctionExpression" ? value : undefined;
}

/** The first parameter name of the function (the context or the builder `g`), or none when it is not a plain name. */
function firstParameterName(fn: AstNode): string | undefined {
  const first = nodesOf(field(fn, "params"))[0];

  return first !== undefined && first.type === "Identifier" ? stringField(first, "name") : undefined;
}

type Parsed =
  | { readonly kind: "PARSED"; readonly fn: AstNode; readonly shift: number }
  | { readonly kind: "FAILED"; readonly detail: string };

/** Parses the body text as a function, an arrow or a method shorthand. Effects: runs the injected parser. */
function parseBody(source: string, parse: ParseProgram): Parsed {
  let lastError = "the text is not a function";

  for (let index = 0; index < WRAPPERS.length; index += 1) {
    const opener = WRAPPERS[index] ?? "";
    const closer = WRAPPER_CLOSERS[index] ?? "";

    try {
      const fn = functionOf(parse(`${opener}${source}\n${closer}`), index);

      if (fn !== undefined) {
        return { kind: "PARSED", fn, shift: opener.length };
      }
    } catch (error) {
      lastError = error instanceof Error ? error.message : String(error);
    }
  }

  return { kind: "FAILED", detail: lastError };
}

function unreadable(code: UnreadableCode, detail: string): BodyScanOutcome {
  return { kind: "UNREADABLE", reason: { code, detail } };
}

/** The first rule group (by code) that matches the site, or none. */
function matchRules(
  groups: ReadonlyArray<{ readonly code: BodyFindingCode; readonly rules: readonly PathRule[] }>,
  path: string,
  site: SiteForm,
): BodyFindingCode | undefined {
  return groups.find((group) => group.rules.some((rule) => formAllows(rule.form, site) && ruleMatches(rule, path)))?.code;
}

function isNewDateWithoutArgument(node: AstNode, path: string): boolean {
  return node.type === "NewExpression" && pathInTheGlobalObject(path) === "Date" && nodesOf(field(node, "arguments")).length === 0;
}

/**
 * Scans the source text of one body.
 *
 * Outcomes:
 * - `SCANNED`: the findings (one per site, in source order) and the context calls.
 * - `UNREADABLE` with `BODY_SOURCE_NOT_AVAILABLE`: the text is `[native code]`, empty, or not a function.
 * - `UNREADABLE` with `BODY_SCAN_BOUND_REACHED`: the text is above `BODY_SCAN_SOURCE_MAXIMUM_BYTES`, or the nesting is
 *   deeper than `BODY_SCAN_DEPTH_MAXIMUM`.
 *
 * Effects: calls `parse`. Does not throw for a body text of any content.
 */
export function scanBody(input: BodyScanInput, parse: ParseProgram): BodyScanOutcome {
  const bytes = new TextEncoder().encode(input.source).length;

  if (bytes > BODY_SCAN_SOURCE_MAXIMUM_BYTES) {
    return unreadable("BODY_SCAN_BOUND_REACHED", `the body source has ${bytes} bytes; the most is ${BODY_SCAN_SOURCE_MAXIMUM_BYTES}`);
  }

  if (input.source.trim() === "" || input.source.includes(NATIVE_CODE_MARK)) {
    return unreadable("BODY_SOURCE_NOT_AVAILABLE", "the function has no source text (native or bound function)");
  }

  const parsed = parseBody(input.source, parse);

  if (parsed.kind === "FAILED") {
    return unreadable("BODY_SOURCE_NOT_AVAILABLE", `the body source does not parse: ${parsed.detail}`);
  }

  const declared = declaredNames(parsed.fn);
  const params = nodesOf(field(parsed.fn, "params"));
  const contextName = firstParameterName(parsed.fn);
  const groups = rulesOf(input.bodyKind);
  const findings: BodyFinding[] = [];
  const stepCalls: ContextTargetCall[] = [];
  const inlineStepCalls: ContextTargetCall[] = [];
  const sendCalls: ContextSendCall[] = [];
  const askedPatches: AskedPatch[] = [];
  const observingCalls: ObservingCall[] = [];
  const nodeCalls: ContextTargetCall[] = [];
  const namedWaitFaults: NamedWaitFault[] = [];
  const memberNames = new Set<string>();
  // The parameter that names the context is the declaration, not a use of it.
  const memberObjects = new WeakSet<AstNode>(params.slice(0, 1));
  const callees = new WeakSet<AstNode>();

  // A body with no parameter cannot use the context; a parameter that is not a plain name (a destructuring or a
  // pattern) may pass the context on where the scan cannot follow it.
  let contextUse: BodyCallFacts["contextUse"] =
    contextName === undefined && params.length > 0 ? "PASSED_ON" : "METHOD_CALLS_ONLY";

  const report = (code: BodyFindingCode, node: AstNode, construct: string): void => {
    findings.push({ code, position: positionOf(node, parsed.shift), construct });
  };

  const visitCall = (frame: Frame): readonly Frame[] | undefined => {
    const { node, mode } = frame;
    const callee = field(node, "callee");
    const path = isNode(callee) ? pathOf(callee) : undefined;

    if (isNode(callee)) {
      callees.add(callee);
    }

    if (path === undefined) {
      return undefined;
    }

    const site: SiteForm = node.type === "NewExpression" ? "NEW" : "CALL";
    const head = headOf(path);
    const isContextCall = contextName !== undefined && head === contextName && !path.includes("[");

    if (mode === "RECORD") {
      if (isContextCall) {
        report("RECORD_FUNCTION_CALLS_ENGINE", node, path);
      } else if (!declared.names.has(head) && RECORD_IO_RULES.some((rule) => formAllows(rule.form, site) && ruleMatches(rule, path))) {
        report("RECORD_FUNCTION_DOES_IO", node, path);
      }

      return undefined;
    }

    if (isContextCall && input.bodyKind === "DURABLE_BODY") {
      return visitContextCall(frame, path);
    }

    if (isContextCall && input.bodyKind === "GRAPH_BUILDER") {
      visitBuilderCall(node, path);

      return undefined;
    }

    if (declared.names.has(head)) {
      return undefined;
    }

    if (input.bodyKind === "DURABLE_BODY" && CHANGE_OF_MEMBER.test(path)) {
      observingCalls.push({ path, definition: definitionOfRun(nodesOf(field(node, "arguments"))[0], declared.names) });
    }

    const code = isNewDateWithoutArgument(node, path) ? groups[0]?.code : matchRules(groups, path, site);

    if (code !== undefined) {
      report(code, node, path);
    }

    return undefined;
  };

  const visitBuilderCall = (node: AstNode, path: string): void => {
    const method = path.slice(path.indexOf(".") + 1);

    if (isNodeMethod(method)) {
      const args = nodesOf(field(node, "arguments"));
      const target = targetArgument(args, 1, declared.names);

      nodeCalls.push({ method, target, among: amongOf(args[3], declared.names), position: positionOf(node, parsed.shift) });
    }
  };

  const visitContextCall = (frame: Frame, path: string): readonly Frame[] | undefined => {
    const { node } = frame;
    const method = path.slice(path.indexOf(".") + 1);
    const args = nodesOf(field(node, "arguments"));

    if (isTargetMethod(method)) {
      const fact: ContextTargetCall = {
        method,
        target: callTargetOf(args[0], declared.names),
        among: amongOf(args[2], declared.names),
        position: positionOf(node, parsed.shift),
      };

      switch (TARGET_METHODS[method].form) {
        case "STEP_CALL":
          stepCalls.push(fact);
          break;
        case "INLINE_STEP":
          inlineStepCalls.push(fact);
          break;
      }
    } else if (isSendMethod(method)) {
      sendCalls.push({ method, target: callTargetOf(args[0], declared.names) });
    } else if (OBSERVING_METHODS.has(method)) {
      observingCalls.push({ path, definition: definitionOfRun(args[0], declared.names) });
    } else if (method === "waitFirst") {
      const code = faultOfNamedMembers(args[0]);

      if (code !== undefined) {
        namedWaitFaults.push({ code, position: positionOf(node, parsed.shift) });
      }
    } else if (method === "patchApplies") {
      askedPatches.push(askedPatchOf(args[0]));
    }

    if (method !== "record") {
      return undefined;
    }

    // The compute (second argument) is read with the rules of a `record` compute; the other parts as the body.
    const depth = frame.depth + 1;
    const callee = nodesOf(field(node, "callee"));
    const frames: Frame[] = [...callee, ...args.slice(0, 1)].map((child): Frame => ({ node: child, depth, mode: "BODY" }));

    args.slice(1).forEach((child) => frames.push({ node: child, depth, mode: "RECORD" }));

    return frames;
  };

  /** Whether the member is a method that names a target and is taken as a value: its later calls are not calls of the
   * context or the builder. */
  const takesTargetMethod = (member: AstNode): boolean => {
    const property = field(member, "property");
    const name = isNode(property) ? stringField(property, "name") : undefined;

    return name !== undefined && isReadByItsCall(input.bodyKind, name) && !callees.has(member);
  };

  const visitContextName = (node: AstNode): void => {
    if (node.type === "MemberExpression" && field(node, "computed") !== true && !takesTargetMethod(node)) {
      const object = field(node, "object");

      if (isNode(object)) {
        memberObjects.add(object);

        const property = field(node, "property");
        const name = isNode(property) ? stringField(property, "name") : undefined;

        if (name !== undefined && contextName !== undefined && pathOf(object) === contextName) {
          memberNames.add(name);
        }
      }
    }

    if (node.type === "Identifier" && contextName !== undefined && stringField(node, "name") === contextName && !memberObjects.has(node)) {
      contextUse = "PASSED_ON";
    }
  };

  const visitMember = (frame: Frame): void => {
    const path = pathOf(frame.node);
    const node = frame.node;

    if (frame.mode === "BODY" && path !== undefined && !declared.names.has(headOf(path)) && input.bodyKind === "DURABLE_BODY") {
      const code = matchRules(DURABLE_BODY_RULES, path, "MEMBER_READ");

      if (code !== undefined) {
        report(code, node, path);
      }
    }
  };

  const complete = walk(parsed.fn, "BODY", (frame) => {
    visitContextName(frame.node);

    switch (frame.node.type) {
      case "CallExpression":
      case "NewExpression":
        return visitCall(frame);
      case "MemberExpression":
        visitMember(frame);

        return undefined;
      default:
        return undefined;
    }
  });

  if (!complete || !declared.complete) {
    return unreadable("BODY_SCAN_BOUND_REACHED", `the body nests deeper than ${BODY_SCAN_DEPTH_MAXIMUM}`);
  }

  findings.sort(comparePositions);

  return {
    kind: "SCANNED",
    findings,
    facts: { stepCalls, inlineStepCalls, sendCalls, askedPatches, observingCalls, nodeCalls, namedWaitFaults, memberNames, contextUse },
  };
}

function comparePositions(left: BodyFinding, right: BodyFinding): number {
  if (left.position.kind === "AT" && right.position.kind === "AT") {
    return left.position.line - right.position.line || left.position.column - right.position.column;
  }

  return 0;
}
