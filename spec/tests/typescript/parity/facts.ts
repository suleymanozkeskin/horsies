// The facts of the TypeScript projection for the parity checker (`tools/check_parity.py --language typescript`), read
// through the TypeScript compiler: what `tsc` gives as the type of each exported name, never the text of a file.
//
// Usage: `bun facts.ts [<entry>]`. `<entry>`: the entry file of the package (a `.d.ts` or `.ts`); default
// `spec/typescript/perennial.d.ts`. The program is built from that entry with the options of
// `typescript/tsconfig.base.json`, plus one probe file next to the entry (in memory, never written).
// Output: one JSON object on stdout (the facts schema of the parity checker). Exit 0: facts printed. Exit 2: the
// extractor failed (the cause on stderr); no facts are printed.
//
// How it reads the surface: the exported names of the entry module (`checker.getExportsOfModule`, which follows
// `export * from` and re-exports). An exported name can be a type and a value at once (`TaskRunId` and
// `TaskRunId.parse`); its members are the members of both. The model (`model/*.toml`) gives only what to look up: the
// call ids, their surfaces and member names, the language forms (`model/forms-typescript.toml`), and the names of the
// records, unions, enums and catalogs. Every reported outcome, reason, code, retry, field and kind comes from the types.
//
// What it reads per call form: the call signatures of the member (one overload group per target kind of the call id;
// one form per held verb for `heldAnswer`), the union of their awaited return types (the answer of a wait member for a
// call of family `member`), the outcome kinds, the reason kinds of each outcome (`reason`, or `error` of `Err`), the
// codes of each coded reason (`code`; `cause` of `CallerTransactionFailed`), and the `retry` of each `LostReply`. A
// union member that is a type parameter is `@declared`; a deferred conditional type is `@signal_answers`; a mapped,
// tuple or array type is `@member_answers`. The keyed and unkeyed forms of `signal` and of `signalOrStart` (their lost
// reply follows the dedup key) come from two probe calls each. The repeat facts come from each `MAYBE_…` answer of a call form: whether it is
// assignable to `Repeatable<unknown>`, and the outcome type that it carries for `app.repeat`.

import ts from "../../../typescript/node_modules/typescript/lib/typescript.js";
import { readFileSync, readdirSync } from "node:fs";
import path from "node:path";

// ── input ──────────────────────────────────────────────────────────────────────────────────────────────────────────

const SPEC_ROOT = path.resolve(new URL("../../../", import.meta.url).pathname);
const ENTRY = path.resolve(process.argv[2] ?? `${SPEC_ROOT}/typescript/perennial.d.ts`);
const BASE_CONFIG = `${SPEC_ROOT}/typescript/tsconfig.base.json`;
const PROBE = path.join(path.dirname(ENTRY), "__perennial_facts_probe__.ts");
const ENTRY_SPECIFIER = `./${path.basename(ENTRY).replace(/\.d\.ts$|\.ts$/, "")}`;
/** The module of the exact sets stands beside the entry: `sets` beside `perennial` in the spec, and beside `index` in the client. */
const SETS_SPECIFIER = "./sets";

/** The reason classes whose code is one of several catalog members. */
const CODED = new Set(["TransientError", "DeployError", "InvalidCall", "BuiltInFailure", "Cancelled", "DeadlinePassed"]);
/** The catalogs and enums that the facts list by name. */
const CATALOGS = [
  "TransientCode", "DeployCode", "CallerTransactionCode", "InvalidCallCode", "BuiltInCode", "WorkflowFailureCause",
  "CancelCause", "DeadlineCause", "QuarantineReason", "CheckProblemCode", "ReasonCode", "RetryCondition",
];
const RETRY_VALUES = ["ONLY_AS_REPEAT", "SAME_CALL_AGAIN", "SAME_CALL_READS_THE_STATE"] as const;

class ExtractorFailure extends Error {}
function fail(subject: string, cause: string): never {
  throw new ExtractorFailure(`${subject}: ${cause}`);
}
// Every failure of the extractor ends it with exit 2: a missing file, a probe that does not type-check, or a defect.
process.on("uncaughtException", (error: unknown) => {
  const text = error instanceof Error ? `${error.name}: ${error.message}` : String(error);
  process.stderr.write(`facts.ts failed: ${text}\n`);
  process.exit(2);
});

// ── the model: only what to look up ────────────────────────────────────────────────────────────────────────────────

interface ModelOutcome {
  readonly name: string;
}
interface ModelCall {
  readonly id: string;
  readonly name: string;
  readonly family: string;
  readonly surfaces: readonly string[];
  readonly languages?: readonly string[];
  readonly per_verb?: boolean;
  readonly repeat_of?: string;
  readonly lost_reply?: string | { readonly key_input: string };
  readonly outcomes?: readonly (string | ModelOutcome)[];
}
interface LanguageForm {
  readonly call: string;
  readonly kind: string;
  readonly names?: readonly string[];
  readonly owners?: readonly string[];
}

const toml = (file: string): Record<string, unknown> =>
  Bun.TOML.parse(readFileSync(`${SPEC_ROOT}/model/${file}`, "utf8")) as Record<string, unknown>;
const calls: ModelCall[] = [];
const heldTypeToVerb = new Map<string, string>();
/** The end reasons inside the Found value of a read (model `found_value`): the definition kinds and the calls. */
interface ModelFoundValue {
  readonly calls: readonly string[];
  readonly definition: string;
}
const modelFoundValues = new Map<string, ModelFoundValue>();
for (const file of readdirSync(`${SPEC_ROOT}/model`).filter((name) => name.startsWith("calls-"))) {
  const document = toml(file) as {
    call?: ModelCall[];
    held_call?: Record<string, { type: string }>;
    found_value?: Record<string, ModelFoundValue>;
  };
  for (const [key, entry] of Object.entries(document.found_value ?? {})) modelFoundValues.set(key, entry);
  for (const call of document.call ?? []) {
    if ((call.languages ?? ["typescript"]).includes("typescript")) calls.push(call);
  }
  for (const [verb, entry] of Object.entries(document.held_call ?? {})) heldTypeToVerb.set(entry.type, verb);
}
const recordsFile = toml("records.toml") as {
  record?: Record<string, unknown>;
  union?: Record<string, { variants: readonly { name: string; kind: string; text?: string }[] }>;
  enum?: Record<string, unknown>;
};
const formsFile = toml("forms-typescript.toml") as {
  surface: Record<string, string>;
  form?: LanguageForm[];
  discriminant?: { record: string; field: string; value: string }[];
};
/** The members that TypeScript adds to a record to tell the variants of a union apart (`[[discriminant]]`), by record. */
const discriminantFields = new Map<string, Set<string>>();
for (const entry of formsFile.discriminant ?? []) {
  discriminantFields.set(entry.record, new Set([...(discriminantFields.get(entry.record) ?? []), entry.field]));
}
const unionVariantRecords = new Set(
  Object.values(recordsFile.union ?? {}).flatMap((union) => union.variants.map((variant) => variant.name)),
);
/** The variant records that have a text form: their `text` member is no field of the record. */
const textVariantRecords = new Set(
  Object.values(recordsFile.union ?? {}).flatMap((union) =>
    union.variants.filter((variant) => variant.text !== undefined).map((variant) => variant.name),
  ),
);
/** The model kind of a variant by the name of its record: the way to tell the variants of a union whose `kind` member
 * is a field of the record (`StepFacts`: `kind` is the kind of the step). */
const variantKindByName = new Map(
  Object.values(recordsFile.union ?? {}).flatMap((union) => union.variants.map((variant) => [variant.name, variant.kind] as const)),
);

// ── the program, with one probe file next to the entry ─────────────────────────────────────────────────────────────

const probeOwners = [...new Set(["app", "no_wait_app"].flatMap((s) => (formsFile.surface[s] ?? "").split(" ")))];
/** A lost write with no key for each Maybe kind that every owner repeats: `repeat` of it gives the outcome of the repeat. */
const LOST_WRITES: Readonly<Record<string, string>> = {
  MaybeSent: 'Extract<S.SendOutcome, { readonly kind: "MAYBE_SENT" }>',
  MaybeBatchSent: 'Extract<S.BatchSendOutcome, { readonly kind: "MAYBE_BATCH_SENT" }>',
  MaybeStarted: 'Extract<S.StartOutcome, { readonly kind: "MAYBE_STARTED" }>',
  MaybeBatchStarted: 'Extract<S.BatchStartOutcome, { readonly kind: "MAYBE_BATCH_STARTED" }>',
  MaybeSignaled: 'Extract<S.SignalOutcome<H.SignalSent, H.LostReply<"ONLY_AS_REPEAT">>, { readonly kind: "MAYBE_SIGNALED" }>',
  MaybeKeyedSent: 'Extract<S.KeyedSendOutcome, { readonly kind: "MAYBE_KEYED_SENT" }>',
  MaybeKeyedBatchSent: 'Extract<S.KeyedBatchSendOutcome, { readonly kind: "MAYBE_KEYED_BATCH_SENT" }>',
  MaybeKeyedStarted: 'Extract<S.KeyedStartOutcome, { readonly kind: "MAYBE_KEYED_STARTED" }>',
  MaybeKeyedBatchStarted: 'Extract<S.KeyedBatchStartOutcome, { readonly kind: "MAYBE_KEYED_BATCH_STARTED" }>',
  MaybeKeyedSignaled: 'Extract<S.SignalOutcome<H.SignalSent, H.LostReply<"SAME_CALL_AGAIN">>, { readonly kind: "MAYBE_KEYED_SIGNALED" }>',
  MaybeSignaledOrStarted:
    'Extract<S.SignalOrStartOutcome<H.WorkflowRunRef<unknown, unknown, unknown>, H.SignalSent, H.LostReply<"ONLY_AS_REPEAT">>, { readonly kind: "MAYBE_SIGNALED_OR_STARTED" }>',
};
const PROBE_TEXT = [
  `import type * as H from "${ENTRY_SPECIFIER}";`,
  `import type * as S from "${SETS_SPECIFIER}";`,
  "declare const run: H.DurableRunRef<unknown, unknown, unknown>;",
  'declare const signal: H.SignalDefinition<"probe", { readonly probe: number }, never>;',
  "declare const workflow: H.DurableFunctionDefinition<unknown, unknown, unknown>;",
  "declare const key: H.Once;",
  "export declare const repeatable: H.Repeatable<unknown>;",
  "export declare const waitMember: H.WaitMember<unknown>;",
  ...Object.entries(LOST_WRITES).map(([maybe, type]) => `declare const lost_${maybe}: ${type};`),
  ...probeOwners.flatMap((owner) => [
    `declare const owner_${owner}: H.${owner};`,
    `export const keyed_${owner}_signal = owner_${owner}.signal(run, signal, { probe: 1 }, { dedupKey: "probe" });`,
    `export const unkeyed_${owner}_signal = owner_${owner}.signal(run, signal, { probe: 1 });`,
    `export const keyed_${owner}_signalOrStart = owner_${owner}.signalOrStart(workflow, 1, signal, { probe: 1 }, { key, dedupKey: "probe" });`,
    `export const unkeyed_${owner}_signalOrStart = owner_${owner}.signalOrStart(workflow, 1, signal, { probe: 1 }, { key });`,
    ...Object.keys(LOST_WRITES).map((maybe) => `export const repeat_${owner}_${maybe} = owner_${owner}.repeat(lost_${maybe});`),
  ]),
].join("\n");

function buildProgram(): ts.Program {
  const config = ts.readConfigFile(BASE_CONFIG, ts.sys.readFile);
  if (config.error !== undefined) fail(BASE_CONFIG, ts.flattenDiagnosticMessageText(config.error.messageText, " "));
  const parsed = ts.parseJsonConfigFileContent(config.config, ts.sys, path.dirname(BASE_CONFIG));
  const host = ts.createCompilerHost(parsed.options);
  const getSourceFile = host.getSourceFile.bind(host);
  const fileExists = host.fileExists.bind(host);
  const readFile = host.readFile.bind(host);
  host.getSourceFile = (fileName, languageVersion, onError, shouldCreate) =>
    path.resolve(fileName) === PROBE
      ? ts.createSourceFile(fileName, PROBE_TEXT, languageVersion, true)
      : getSourceFile(fileName, languageVersion, onError, shouldCreate);
  host.fileExists = (fileName) => path.resolve(fileName) === PROBE || fileExists(fileName);
  host.readFile = (fileName) => (path.resolve(fileName) === PROBE ? PROBE_TEXT : readFile(fileName));
  return ts.createProgram({ rootNames: [ENTRY, PROBE], options: parsed.options, host });
}

const program = buildProgram();
const checker = program.getTypeChecker();
const entryFile = program.getSourceFile(ENTRY) ?? fail(ENTRY, "the entry file is not in the program");
const probeFile = program.getSourceFile(PROBE) ?? fail(PROBE, "the probe file is not in the program");
const probeErrors = ts.getPreEmitDiagnostics(program, probeFile);
if (probeErrors.length > 0) {
  fail("probe", probeErrors.map((d) => ts.flattenDiagnosticMessageText(d.messageText, " ")).join("; "));
}

const SETS = path.join(path.dirname(ENTRY), ENTRY.endsWith(".d.ts") ? "sets.d.ts" : "sets.ts");
const setsFile = program.getSourceFile(SETS) ?? fail(SETS, "the module of the exact sets is not in the program");
/** The public names of the package: the ones of the entry and the ones of `perennial-engine/sets`. No name is in both. */
const exportsByName = new Map<string, ts.Symbol>();
for (const file of [entryFile, setsFile]) {
  const moduleSymbol = checker.getSymbolAtLocation(file) ?? fail(file.fileName, "the file is not a module");
  for (const exported of checker.getExportsOfModule(moduleSymbol)) {
    if (exportsByName.has(exported.name)) fail(exported.name, "the root and the module of the exact sets both export it");
    const resolved = (exported.flags & ts.SymbolFlags.Alias) !== 0 ? checker.getAliasedSymbol(exported) : exported;
    exportsByName.set(exported.name, resolved);
  }
}
const probeExports = new Map<string, ts.Type>();
const probeSymbol = checker.getSymbolAtLocation(probeFile) ?? fail(PROBE, "the probe file is not a module");
for (const exported of checker.getExportsOfModule(probeSymbol)) {
  probeExports.set(exported.name, checker.getTypeOfSymbol(exported));
}
const probeType = (name: string): ts.Type => probeExports.get(name) ?? fail("probe", `no export ${name}`);

// ── names ──────────────────────────────────────────────────────────────────────────────────────────────────────────

const camel = (name: string): string =>
  name.split("_").map((part, index) => (index === 0 ? part : part.charAt(0).toUpperCase() + part.slice(1))).join("");
const snake = (name: string): string => name.replace(/[A-Z]/g, (letter) => `_${letter.toLowerCase()}`);
const pascalOfKind = (kind: string): string =>
  kind.toLowerCase().split("_").map((part) => part.charAt(0).toUpperCase() + part.slice(1)).join("");

// ── types ──────────────────────────────────────────────────────────────────────────────────────────────────────────

const exported = (name: string): ts.Symbol | undefined => exportsByName.get(name);
const TYPE_FLAGS = ts.SymbolFlags.Interface | ts.SymbolFlags.TypeAlias | ts.SymbolFlags.Class | ts.SymbolFlags.Enum;
function declaredType(symbol: ts.Symbol): ts.Type | undefined {
  return (symbol.flags & TYPE_FLAGS) !== 0 ? checker.getDeclaredTypeOfSymbol(symbol) : undefined;
}
function valueType(symbol: ts.Symbol): ts.Type | undefined {
  return (symbol.flags & ts.SymbolFlags.Value) !== 0 ? checker.getTypeOfSymbol(symbol) : undefined;
}
const membersOf = (type: ts.Type): readonly ts.Type[] => (type.isUnion() ? type.types : [type]);
function literals(type: ts.Type): string[] | "untyped" {
  const values: string[] = [];
  for (const member of membersOf(type)) {
    if (!member.isStringLiteral()) return "untyped";
    values.push(member.value);
  }
  return values;
}
function propertyType(type: ts.Type, name: string): ts.Type | undefined {
  const symbol = type.getProperty(name);
  return symbol === undefined ? undefined : checker.getNonNullableType(checker.getTypeOfSymbol(symbol));
}
function kindOf(type: ts.Type): string | undefined {
  const kind = propertyType(type, "kind");
  return kind !== undefined && kind.isStringLiteral() ? kind.value : undefined;
}
/** A type parameter stands for its default, else its constraint (the reasons `N` of a node outcome). */
function resolved(type: ts.Type): ts.Type {
  if ((type.flags & ts.TypeFlags.TypeParameter) === 0) return type;
  const parameter = type as ts.TypeParameter;
  return checker.getDefaultFromTypeParameter(parameter) ?? checker.getBaseConstraintOfType(parameter) ?? type;
}
/** The literal members of an exported type alias, in source order when its declaration is a union of literals. */
function aliasLiterals(name: string): string[] | "untyped" | undefined {
  const symbol = exported(name);
  if (symbol === undefined) return undefined;
  const declaration = symbol.declarations?.find(ts.isTypeAliasDeclaration);
  if (declaration !== undefined && ts.isUnionTypeNode(declaration.type)) {
    const ordered = declaration.type.types.map((node) =>
      ts.isLiteralTypeNode(node) && ts.isStringLiteral(node.literal) ? node.literal.text : undefined,
    );
    if (ordered.every((value): value is string => value !== undefined)) return ordered;
  }
  const type = declaredType(symbol);
  return type === undefined ? undefined : literals(type);
}
const outcomeKinds = new Set(
  (() => {
    const kinds = aliasLiterals("OutcomeKind");
    return Array.isArray(kinds) ? kinds : fail("OutcomeKind", "not an exported union of kinds");
  })(),
);

/** A property whose type is one string literal (`kind: "TASK"`, `form: "GRAPH"`), or the string literals of the
 * members of a union type (`HeldCall.kind`): a constant tag that tells the type apart in a union. It is data, not
 * a call, so it is no member of a surface. */
function isTag(owner: ts.Type, property: ts.Symbol): boolean {
  const type = checker.getTypeOfSymbol(property);
  return type.isStringLiteral() || (owner.isUnion() && membersOf(type).every((member) => member.isStringLiteral()));
}
/** The public member names of a property list: plain names, and `[Symbol.x]`; the private symbol keys are left out. */
function publicName(property: ts.Symbol): string | undefined {
  const declaration = property.valueDeclaration ?? property.declarations?.[0];
  if (declaration !== undefined && program.isSourceFileDefaultLibrary(declaration.getSourceFile())) return undefined;
  const name = declaration === undefined ? undefined : ts.getNameOfDeclaration(declaration);
  if (name !== undefined && ts.isComputedPropertyName(name)) {
    const expression = name.expression;
    const wellKnown =
      ts.isPropertyAccessExpression(expression) &&
      ts.isIdentifier(expression.expression) &&
      expression.expression.text === "Symbol";
    return wellKnown ? `[${expression.getText()}]` : undefined;
  }
  return property.name;
}
function ownerProperties(owner: string): Map<string, ts.Symbol> {
  const found = new Map<string, ts.Symbol>();
  if (owner === "<module>") {
    for (const [name, symbol] of exportsByName) if ((symbol.flags & ts.SymbolFlags.Function) !== 0) found.set(name, symbol);
    return found;
  }
  const symbol = exported(owner);
  if (symbol === undefined) return found;
  for (const type of [declaredType(symbol), valueType(symbol)]) {
    if (type === undefined) continue;
    for (const property of checker.getPropertiesOfType(type)) {
      const name = publicName(property);
      if (name !== undefined && !isTag(type, property) && !found.has(name)) found.set(name, property);
    }
  }
  return found;
}

// ── outcomes of a call form ────────────────────────────────────────────────────────────────────────────────────────

type Codes = string[] | "untyped" | null;
interface OutcomeFacts {
  reasons: Map<string, Codes>;
  lostRetry: Set<string>;
}
type Outcomes = Map<string, OutcomeFacts>;

function mergeCodes(old: Codes | undefined, next: Codes): Codes {
  if (old === undefined) return next;
  if (old === "untyped" || next === "untyped") return "untyped";
  if (old === null || next === null) return old ?? next;
  return [...old, ...next.filter((code) => !old.includes(code))];
}
function addOutcome(outcomes: Outcomes, name: string): OutcomeFacts {
  const existing = outcomes.get(name);
  if (existing !== undefined) return existing;
  const created: OutcomeFacts = { reasons: new Map(), lostRetry: new Set() };
  outcomes.set(name, created);
  return created;
}
function addReasons(facts: OutcomeFacts, reasonType: ts.Type): void {
  for (const raw of membersOf(resolved(reasonType))) {
    for (const reason of membersOf(resolved(raw))) {
      const kind = kindOf(reason);
      if (kind === undefined) continue;
      const name = pascalOfKind(kind);
      let codes: Codes = null;
      if (CODED.has(name)) codes = literals(propertyType(reason, "code") ?? checker.getStringType());
      if (name === "CallerTransactionFailed") codes = literals(propertyType(reason, "cause") ?? checker.getStringType());
      facts.reasons.set(name, mergeCodes(facts.reasons.get(name), codes));
      if (name === "LostReply") {
        const retry = literals(propertyType(reason, "retry") ?? checker.getStringType());
        if (retry !== "untyped") for (const value of retry) facts.lostRetry.add(value);
      }
    }
  }
}
/** One answer type: an outcome, a pseudo outcome of the model, or nothing. */
function addAnswer(outcomes: Outcomes, answer: ts.Type): void {
  if ((answer.flags & ts.TypeFlags.TypeParameter) !== 0) {
    addOutcome(outcomes, "@declared");
    return;
  }
  if ((answer.flags & ts.TypeFlags.Conditional) !== 0) {
    addOutcome(outcomes, "@signal_answers");
    return;
  }
  if (checker.isArrayType(answer) || checker.isTupleType(answer) || (ts.getObjectFlags(answer) & ts.ObjectFlags.Mapped) !== 0) {
    addOutcome(outcomes, "@member_answers");
    return;
  }
  const kind = kindOf(answer);
  if (kind === undefined || !outcomeKinds.has(kind)) return;
  const facts = addOutcome(outcomes, pascalOfKind(kind));
  const reasonType = answer.getProperty("reason") ?? (kind === "ERR" ? answer.getProperty("error") : undefined);
  if (reasonType !== undefined) addReasons(facts, checker.getNonNullableType(checker.getTypeOfSymbol(reasonType)));
}
/** The answer of a wait member (`ChangeOf.end(run)`, a `WaitMember<A>`): the type `A` that it stands for. */
function memberAnswer(type: ts.Type): ts.Type {
  if ((type.flags & ts.TypeFlags.Object) === 0 || !checker.isTypeAssignableTo(type, probeType("waitMember"))) return type;
  const phantom = checker.getPropertiesOfType(type).find((p) => p.escapedName.toString().startsWith("__@phantom"));
  return phantom === undefined ? type : withoutUndefined(checker.getTypeOfSymbol(phantom));
}
/** The members of an optional property's type without `undefined` (`getNonNullableType` would turn a type parameter
 * `E` into `E & {}`). */
function withoutUndefined(type: ts.Type): ts.Type {
  const kept = membersOf(type).filter((member) => (member.flags & ts.TypeFlags.Undefined) === 0);
  return kept.length === 1 ? (kept[0] as ts.Type) : checker.getUnionType(kept);
}
/** The type that a promise holds (`Promise<T>` gives `T`; `getAwaitedType` would give `Awaited<E>` for a type
 * parameter `E`), or the type itself. */
function unwrapPromise(type: ts.Type): ts.Type {
  return checker.getPromisedTypeOfPromise(type) ?? type;
}
function outcomesOfTypes(types: readonly ts.Type[], family: string): Outcomes {
  const outcomes: Outcomes = new Map();
  for (const type of types) {
    for (const member of membersOf(unwrapPromise(type))) {
      const answer = family === "member" ? memberAnswer(member) : member;
      for (const one of membersOf(answer)) addAnswer(outcomes, one);
    }
  }
  return outcomes;
}
function outcomesJson(outcomes: Outcomes): Record<string, unknown> {
  const json: Record<string, unknown> = {};
  for (const [name, facts] of outcomes) {
    const reasons: Record<string, Codes> = {};
    for (const [reason, codes] of facts.reasons) reasons[reason] = codes;
    json[name] = facts.lostRetry.size > 0 ? { reasons, lost_retry: [...facts.lostRetry].sort() } : { reasons };
  }
  return json;
}

// ── overload groups ────────────────────────────────────────────────────────────────────────────────────────────────

const typeText = (symbol: ts.Symbol | undefined): string =>
  symbol === undefined ? "" : checker.typeToString(checker.getTypeOfSymbol(symbol));
/** The overloads of a call that serve the target kind of its id (the last part of a three-part id). */
function servesTarget(callId: string, signature: ts.Signature): boolean {
  const [, verb = "", target = ""] = callId.split(".");
  const parameters = signature.getParameters();
  const first = typeText(parameters[0]);
  const rest = parameters.slice(1).map((parameter) => `${parameter.name}: ${typeText(parameter)}`).join(" ");
  const withToken = /after: ChangeToken/.test(rest);
  if (["wait_change", "wait_published"].includes(verb) && withToken !== (target === "after_token")) return false;
  switch (target) {
    case "task":
      return /Task(RunRef|Definition)/.test(first);
    case "durable":
      return /Durable/.test(first);
    case "graph":
      return /Graph/.test(first);
    case "durable_step":
      return /Durable/.test(first) && /step: number/.test(rest);
    case "graph_node":
      return /Graph/.test(first) && /node: string/.test(rest);
    case "run":
      return parameters.length === 1;
    case "workflow":
      return !/Task/.test(first);
    default:
      return true;
  }
}

// ── the facts ──────────────────────────────────────────────────────────────────────────────────────────────────────

interface FormFacts {
  readonly call: string;
  readonly owner: string;
  readonly member: string;
  readonly form: string;
  readonly key: boolean | null;
  readonly outcomes: Record<string, unknown>;
}
const forms: FormFacts[] = [];
const notFound: string[] = [];
/** Every `MAYBE_…` answer of a call form, with the call id that gave it (for the repeat facts). */
const maybeAnswers: { readonly call: string; readonly type: ts.Type }[] = [];

function collectMaybes(callId: string, types: readonly ts.Type[]): void {
  for (const type of types) {
    for (const member of membersOf(unwrapPromise(type))) {
      const kind = kindOf(member);
      if (kind !== undefined && kind.startsWith("MAYBE_")) maybeAnswers.push({ call: callId, type: member });
    }
  }
}

function memberType(owner: string, member: string): ts.Type | undefined {
  const property = ownerProperties(owner).get(member);
  return property === undefined ? undefined : checker.getTypeOfSymbol(property);
}

/** The forms of one call on one owner: one per overload group, per held verb, or per key form. */
function addForms(call: ModelCall, owner: string, member: string): void {
  const type = memberType(owner, member);
  if (type === undefined) {
    notFound.push(`${call.id}: ${owner}.${member}`);
    return;
  }
  const signatures = type.getCallSignatures();
  if (signatures.length === 0) {
    forms.push({ call: call.id, owner, member, form: "", key: null, outcomes: outcomesJson(outcomesOfTypes([type], call.family)) });
    return;
  }
  if (call.per_verb === true) {
    for (const signature of signatures) {
      const parameterType = checker.getTypeOfSymbol(signature.getParameters()[0] ?? fail(call.id, "no parameter"));
      const typeName = parameterType.getSymbol()?.name ?? "";
      const verb = heldTypeToVerb.get(typeName) ?? fail(call.id, `the parameter type ${typeName} is no held verb`);
      forms.push({
        call: call.id, owner, member, form: verb, key: null,
        outcomes: outcomesJson(outcomesOfTypes([signature.getReturnType()], call.family)),
      });
    }
    return;
  }
  if (typeof call.lost_reply === "object") {
    for (const [key, probe] of [[true, `keyed_${owner}_${member}`], [false, `unkeyed_${owner}_${member}`]] as const) {
      const answer = probeType(probe);
      collectMaybes(call.id, [answer]);
      forms.push({ call: call.id, owner, member, form: "", key, outcomes: outcomesJson(outcomesOfTypes([answer], call.family)) });
    }
    return;
  }
  const group = signatures.filter((signature) => servesTarget(call.id, signature)).map((s) => s.getReturnType());
  if (group.length === 0) {
    notFound.push(`${call.id}: ${owner}.${member} has no overload for its target`);
    return;
  }
  collectMaybes(call.id, group);
  forms.push({ call: call.id, owner, member, form: "", key: null, outcomes: outcomesJson(outcomesOfTypes(group, call.family)) });
}

const languageForms = formsFile.form ?? [];
const surfaceOwners = (surface: string): string[] => (formsFile.surface[surface] ?? "").split(" ").filter((o) => o !== "");
const repeatCalls = calls.filter((call) => call.repeat_of !== undefined);
for (const call of calls) {
  if (call.repeat_of !== undefined) continue;
  const recorded = languageForms.filter((form) => form.call === call.id);
  if (recorded.some((form) => form.kind === "feature")) continue;
  const ownerForm = recorded.find((form) => form.kind === "owner");
  const owners = ownerForm?.owners ?? [...new Set(call.surfaces.flatMap(surfaceOwners))];
  const named = recorded.find((form) => form.names !== undefined && form.kind !== "owner");
  for (const owner of owners) {
    if (named === undefined) {
      addForms(call, owner, camel(call.name));
      continue;
    }
    for (const name of named.names ?? []) {
      addForms(call, owner, name);
    }
  }
}

// ── repeat ─────────────────────────────────────────────────────────────────────────────────────────────────────────

const repeatableType = probeType("repeatable");
const repeatPhantom = checker
  .getPropertiesOfType(repeatableType)
  .find((property) => property.escapedName.toString().startsWith("__@"));
if (repeatPhantom === undefined) fail("Repeatable", "no symbol-keyed property for the outcome of the repeat");
const repeatFacts = new Map<string, { maybe: string; retry: string; repeatable: boolean }>();
const repeatOutcomes = new Map<string, ts.Type[]>();
const onNoWaitApp = (callId: string): boolean => callId.startsWith("no_wait_app.");
/** The model call of the repeat of a lost call: by the surface of the first call and the Maybe kind, and for a rerun by
 * the target of the first call. */
function repeatCallOf(maybe: string, firstCall: string): ModelCall | undefined {
  const candidates = repeatCalls.filter(
    (call) => call.repeat_of === maybe && onNoWaitApp(call.id) === onNoWaitApp(firstCall),
  );
  if (candidates.length <= 1) return candidates[0];
  const target = firstCall.split(".")[2] === "task" ? "task" : "workflow";
  return candidates.find((call) => call.id.endsWith(`_${target}`));
}
for (const { call, type } of maybeAnswers) {
  const maybe = pascalOfKind(kindOf(type) ?? "");
  const reason = propertyType(type, "reason");
  if (reason === undefined) continue;
  const retries = new Set<string>();
  for (const member of membersOf(reason)) {
    if (kindOf(member) !== "LOST_REPLY") continue;
    const retry = literals(propertyType(member, "retry") ?? checker.getStringType());
    if (retry !== "untyped") for (const value of retry) retries.add(value);
  }
  if (retries.size !== 1) continue;
  const retry = [...retries][0] ?? "";
  const repeatable = checker.isTypeAssignableTo(type, repeatableType);
  const key = `${maybe} ${retry}`;
  const before = repeatFacts.get(key);
  repeatFacts.set(key, { maybe, retry, repeatable: (before?.repeatable ?? false) || repeatable });
  if (!repeatable) continue;
  const repeatCall = repeatCallOf(maybe, call);
  const outcome = checker.getPropertiesOfType(type).find((p) => p.escapedName === repeatPhantom.escapedName);
  if (repeatCall === undefined || outcome === undefined) continue;
  const list = repeatOutcomes.get(repeatCall.id) ?? [];
  list.push(withoutUndefined(checker.getTypeOfSymbol(outcome)));
  repeatOutcomes.set(repeatCall.id, list);
}
for (const call of repeatCalls) {
  const types = repeatOutcomes.get(call.id);
  for (const owner of [...new Set(call.surfaces.flatMap(surfaceOwners))]) {
    if (memberType(owner, camel(call.name)) === undefined) {
      notFound.push(`${call.id}: ${owner}.${camel(call.name)}`);
      continue;
    }
    if (types === undefined) {
      notFound.push(`${call.id}: no repeatable ${call.repeat_of} answer on any call form`);
      continue;
    }
    const answer = probeExports.get(`repeat_${owner}_${call.repeat_of}`);
    const answers = answer === undefined ? types : [answer];
    forms.push({ call: call.id, owner, member: camel(call.name), form: "", key: null, outcomes: outcomesJson(outcomesOfTypes(answers, call.family)) });
  }
}

// ── held answers: each heldAnswer form, beyond the answers that every form shares ──────────────────────────────────

const heldAnswers: Record<string, { type: string; fields: string[]; outcomes: Record<string, unknown> }> = {};
const heldAnswer = calls.find((call) => call.per_verb === true);
const heldAnswerType = heldAnswer === undefined ? undefined : memberType(surfaceOwners("app")[0] ?? "", camel(heldAnswer.name));
if (heldAnswerType !== undefined) {
  const perVerb = heldAnswerType.getCallSignatures().map((signature) => {
    const parameterType = checker.getTypeOfSymbol(signature.getParameters()[0] ?? fail("heldAnswer", "no parameter"));
    const typeName = parameterType.getSymbol()?.name ?? "";
    const fields = checker
      .getPropertiesOfType(parameterType)
      .filter((property) => property.valueDeclaration !== undefined && ts.isPropertySignature(property.valueDeclaration))
      .flatMap((property) => publicName(property) ?? [])
      .filter((member) => member !== "kind" && !member.startsWith("["))
      .map(snake);
    return { typeName, fields, outcomes: outcomesOfTypes([signature.getReturnType()], "read") };
  });
  const shared = [...(perVerb[0]?.outcomes.keys() ?? [])].filter((name) => perVerb.every((v) => v.outcomes.has(name)));
  for (const { typeName, fields, outcomes } of perVerb) {
    const verb = heldTypeToVerb.get(typeName);
    if (verb === undefined) continue;
    for (const name of shared) outcomes.delete(name);
    heldAnswers[verb] = { type: typeName, fields, outcomes: outcomesJson(outcomes) };
  }
}

// ── catalogs, enums, reason types, outcome types, records, unions, members ─────────────────────────────────────────

const catalogs: Record<string, string[] | "untyped" | null> = {};
for (const name of CATALOGS) catalogs[name] = aliasLiterals(name) ?? null;
const enums: Record<string, string[] | "untyped" | null> = {};
for (const name of [...Object.keys(recordsFile.enum ?? {}), "OutcomeKind"]) enums[name] = aliasLiterals(name) ?? null;

const reasonTypes: Record<string, { retry: string; code: string | null }> = {};
for (const unionName of ["Reason", "RunEndReason"]) {
  const symbol = exported(unionName);
  const union = symbol === undefined ? undefined : declaredType(symbol);
  if (union === undefined) {
    notFound.push(`reason union ${unionName}`);
    continue;
  }
  for (const member of membersOf(union)) {
    const generic = member.getSymbol() === undefined ? member : (declaredType(member.getSymbol() as ts.Symbol) ?? member);
    const kind = kindOf(generic);
    if (kind === undefined) continue;
    const retryType = generic.getProperty("retry");
    const codeType = generic.getProperty("code");
    const retry = retryType === undefined ? undefined : checker.getTypeOfSymbol(retryType);
    const code = codeType === undefined ? undefined : checker.getTypeOfSymbol(codeType);
    reasonTypes[pascalOfKind(kind)] = {
      retry: retry === undefined ? "untyped" : retry.isStringLiteral() ? retry.value : "BY_CALL",
      code: code !== undefined && code.isStringLiteral() ? code.value : null,
    };
  }
}

function hasOutcomeMark(type: ts.Type): boolean {
  return checker.getPropertiesOfType(type).some((property) => {
    const declaration = property.valueDeclaration;
    const name = declaration === undefined ? undefined : ts.getNameOfDeclaration(declaration);
    if (name === undefined || !ts.isComputedPropertyName(name)) return false;
    const value = checker.getNonNullableType(checker.getTypeOfSymbol(property));
    return value.isStringLiteral() && value.value === "perennial.Result";
  });
}
const outcomeTypes = new Set<string>();
for (const symbol of exportsByName.values()) {
  if ((symbol.flags & ts.SymbolFlags.Interface) === 0) continue;
  const type = declaredType(symbol);
  if (type === undefined || !hasOutcomeMark(type)) continue;
  const kind = kindOf(type);
  if (kind !== undefined) outcomeTypes.add(pascalOfKind(kind));
}

const records: Record<string, string[]> = {};
const discriminants: Record<string, Record<string, string>> = {};
for (const name of Object.keys(recordsFile.record ?? {})) {
  const symbol = exported(name);
  const type = symbol === undefined ? undefined : declaredType(symbol);
  if (type === undefined) continue;
  const fields: string[] = [];
  for (const property of checker.getPropertiesOfType(type)) {
    const member = publicName(property);
    if (member === undefined || member.startsWith("[")) continue;
    if (member === "kind" && unionVariantRecords.has(name) && isTag(type, property)) continue;
    if (member === "text" && textVariantRecords.has(name)) continue;
    if (discriminantFields.get(name)?.has(member) === true) {
      const valueType = checker.getTypeOfSymbol(property);
      if (valueType.isStringLiteral()) discriminants[name] = { ...discriminants[name], [snake(member)]: valueType.value };
      continue;
    }
    if (property.valueDeclaration !== undefined && ts.isMethodDeclaration(property.valueDeclaration)) continue;
    if (property.valueDeclaration !== undefined && ts.isMethodSignature(property.valueDeclaration)) continue;
    fields.push(snake(member));
  }
  records[name] = fields;
}
const unions: Record<string, string[]> = {};
for (const name of Object.keys(recordsFile.union ?? {})) {
  const symbol = exported(name);
  const type = symbol === undefined ? undefined : declaredType(symbol);
  if (type === undefined) continue;
  // Source order when the alias is written as a union of type references; else the checker's order.
  const declaration = symbol?.declarations?.find(ts.isTypeAliasDeclaration);
  const variants =
    declaration !== undefined && ts.isUnionTypeNode(declaration.type)
      ? declaration.type.types.map((node) => checker.getTypeFromTypeNode(node))
      : membersOf(type);
  unions[name] = variants.map(
    (member) => kindOf(member) ?? variantKindByName.get(member.aliasSymbol?.name ?? member.symbol?.name ?? "") ?? "?",
  );
}

const members: Record<string, string[]> = {};
for (const owner of new Set(Object.values(formsFile.surface).flatMap((value) => value.split(" ")))) {
  if (owner !== "<module>" && exported(owner) === undefined) {
    notFound.push(`surface type ${owner}`);
    continue;
  }
  members[owner] = [...ownerProperties(owner).keys()].sort();
}

// ── text forms: every variant of a union with a text form has a `text` member of type string ──────────────────────

const textForms: Record<string, boolean> = {};
for (const name of textVariantRecords) {
  const symbol = exported(name);
  const type = symbol === undefined ? undefined : declaredType(symbol);
  const text = type === undefined ? undefined : type.getProperty("text");
  textForms[name] = text !== undefined && (checker.getTypeOfSymbol(text).flags & ts.TypeFlags.String) !== 0;
}

// ── the end reasons inside the Found value of app.step, by the kind of the definition ──────────────────────────────

/** The type names of a model definition list (`Task or DatabaseStepTask`) as the parameter type names of a definition. */
const definitionTypeNames = (definition: string): Set<string> =>
  new Set(definition.split(/\s+or\s+|,\s*/).filter((word) => word !== "").map((word) => `${word}Definition`));
/** The base names of the types of a parameter (`TaskDefinition<I, O, E> | DatabaseStepTaskDefinition<I, O, E>`). */
function parameterTypeNames(signature: ts.Signature, index: number): Set<string> {
  const parameter = signature.getParameters()[index];
  if (parameter === undefined) return new Set();
  return new Set(
    membersOf(checker.getTypeOfSymbol(parameter)).map((member) => member.aliasSymbol?.name ?? member.symbol?.name ?? "?"),
  );
}
const foundValues: Record<string, Record<string, Codes>> = {};
for (const [key, value] of modelFoundValues) {
  const wanted = definitionTypeNames(value.definition);
  const reasons = new Map<string, Codes>();
  for (const callId of value.calls) {
    const call = calls.find((candidate) => candidate.id === callId);
    if (call === undefined) continue;
    for (const owner of new Set(call.surfaces.flatMap(surfaceOwners))) {
      const type = memberType(owner, camel(call.name));
      for (const signature of type?.getCallSignatures() ?? []) {
        const names = parameterTypeNames(signature, 2);
        if (names.size !== wanted.size || ![...names].every((name) => wanted.has(name))) continue;
        for (const answer of membersOf(unwrapPromise(signature.getReturnType()))) {
          if (kindOf(answer) !== "FOUND") continue;
          const step = propertyType(answer, "value");
          const outcome = step === undefined ? undefined : step.getProperty("outcome");
          if (outcome === undefined) continue;
          const ends: Outcomes = new Map();
          for (const member of membersOf(withoutUndefined(checker.getTypeOfSymbol(outcome)))) addAnswer(ends, member);
          for (const [name, codes] of ends.get("NotCompleted")?.reasons ?? []) {
            reasons.set(name, mergeCodes(reasons.get(name), codes));
          }
        }
      }
    }
  }
  foundValues[key] = Object.fromEntries(reasons);
}

const facts = {
  language: "typescript",
  entry: ENTRY,
  forms,
  members,
  catalogs,
  enums,
  reason_types: reasonTypes,
  outcome_types: [...outcomeTypes].sort(),
  records,
  discriminants,
  unions,
  held_answers: heldAnswers,
  found_values: foundValues,
  text_forms: textForms,
  repeat: [...repeatFacts.values()].sort((a, b) => `${a.maybe} ${a.retry}`.localeCompare(`${b.maybe} ${b.retry}`)),
  not_found: notFound,
};
process.stdout.write(`${JSON.stringify(facts, null, 1)}\n`);
