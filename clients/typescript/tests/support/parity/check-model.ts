// Compares the real client (`horsies/src/index.ts`) with the model (`../../../model/`), through
// the TypeScript compiler: what `tsc` gives as the type of each call, not the text of the file.
//
// `tools/check_parity.py` has no TypeScript adapter yet (it exits 2 for `--language typescript`); this script is the
// TypeScript side of that check, for the lead to fold into it. For each call of the model, on each surface that
// `surfaces.ts` declares, it checks:
// - the call exists (the model name in camelCase; `app.transaction` is `app.inTransaction`, a decided TypeScript form);
// - per target overload, the outcome kinds equal the model outcomes;
// - the reason kinds of each failure outcome equal the model reasons;
// - the `retry` of `LostReply` in each `MAYBE_…` outcome of a call with a fixed lost-reply value;
// - the code sets of `TRANSIENT_ERROR`, `DEPLOY_ERROR` and `INVALID_CALL` equal `model/generated/code-sets.toml`.
// It does not check: calls on module functions and namespace constants (`Horsies.create`, `parseLostCall`, the id
// parsers), the parameter names, the repeat (`app.repeat` is one generic signature; `../shape` and the programs check
// it), and the families "value", "progress", "builder", "member" and "durable_wait".
//
// Run from this folder: `bun check-model.ts`. Exit 0: no difference. Exit 1: differences (each printed).

import ts from "../../../node_modules/.bun/typescript@6.0.3/node_modules/typescript/lib/typescript.js";
import { readFileSync, readdirSync } from "node:fs";

const V10 = new URL("../../../../../../../roadmap/durable-execution/redesign/api/v10/", import.meta.url).pathname;
const HERE = new URL("./", import.meta.url).pathname;

/** Calls whose TypeScript member has another name: a decided form of the TypeScript client. */
const RENAMED: Record<string, string> = { "app.transaction": "inTransaction" };

/** Calls that live on a namespace constant or a module function, not on a surface object. */
const NOT_ON_A_SURFACE = new Set(["app.create", "test_runtime.create"]);
const CHECKED_FAMILIES = new Set(["write", "read", "wait", "command", "step", "work_or_fail", "answer"]);

const CODED: Record<string, string> = {
  TRANSIENT_ERROR: "TransientError",
  DEPLOY_ERROR: "DeployError",
  INVALID_CALL: "InvalidCall",
};

const parsed = ts.getParsedCommandLineOfConfigFile(`${HERE}tsconfig.json`, {}, {
  ...ts.sys,
  onUnRecoverableConfigFileDiagnostic: (d) => {
    throw new Error(ts.flattenDiagnosticMessageText(d.messageText, "\n"));
  },
});

if (parsed === undefined) throw new Error("no tsconfig.json");

const program = ts.createProgram({ rootNames: parsed.fileNames, options: parsed.options });
const checker = program.getTypeChecker();
const surfacesFile = program.getSourceFile(`${HERE}surfaces.ts`);

if (surfacesFile === undefined) throw new Error("no surfaces.ts");

const surfaces = new Map<string, ts.Type>();

for (const statement of surfacesFile.statements) {
  if (!ts.isVariableStatement(statement)) continue;

  for (const declaration of statement.declarationList.declarations) {
    surfaces.set(declaration.name.getText(), checker.getTypeAtLocation(declaration.name));
  }
}

const screaming = (name: string): string => name.replace(/(?<!^)(?=[A-Z])/g, "_").toUpperCase();

const camel = (name: string): string =>
  name
    .split("_")
    .map((part, index) => (index === 0 ? part : part.charAt(0).toUpperCase() + part.slice(1)))
    .join("");

const membersOf = (type: ts.Type): readonly ts.Type[] => (type.isUnion() ? type.types : [type]);

const literalsOf = (type: ts.Type): string[] =>
  membersOf(type).flatMap((member) => (member.isStringLiteral() ? [member.value] : []));

function propertyLiterals(type: ts.Type, property: string): string[] {
  const symbol = type.getProperty(property);

  return symbol === undefined ? [] : literalsOf(checker.getTypeOfSymbol(symbol));
}

interface ModelCall {
  readonly id: string;
  readonly name: string;
  readonly family: string;
  readonly surfaces: readonly string[];
  readonly outcomes?: readonly (string | { readonly name: string; readonly reasons?: readonly string[] })[];
  readonly lost_reply?: string | object;
  readonly groups: Record<string, readonly string[]>;
}

const calls: ModelCall[] = [];

for (const file of readdirSync(`${V10}model`).filter((name) => name.startsWith("calls-"))) {
  const document = Bun.TOML.parse(readFileSync(`${V10}model/${file}`, "utf8")) as {
    call?: Omit<ModelCall, "groups">[];
    reason_group?: Record<string, readonly string[]>;
  };

  for (const call of document.call ?? []) calls.push({ ...call, groups: document.reason_group ?? {} });
}

const codeSets = (Bun.TOML.parse(readFileSync(`${V10}model/generated/code-sets.toml`, "utf8")) as {
  call: Record<string, Record<string, readonly string[]>>;
}).call;

/** The overloads of a call that serve its target kind (the last part of the call id). */
function servesTarget(callId: string, signature: ts.Signature): boolean {
  const [, verb = "", target = ""] = callId.split(".");
  const parameters = signature.getParameters();
  const first = parameters[0] === undefined ? "" : checker.typeToString(checker.getTypeOfSymbol(parameters[0]));

  const rest = parameters
    .slice(1)
    .map((parameter) => checker.typeToString(checker.getTypeOfSymbol(parameter)))
    .join(" ");

  const withToken = /after: ChangeToken/.test(rest);

  if (["wait_change", "wait_published"].includes(verb) && withToken !== (target === "after_token")) return false;

  switch (target) {
    case "task":
      return /Task(RunRef|Definition)|AnyTaskRunRef/.test(first);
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

const differences: string[] = [];
let checkedCalls = 0;

for (const call of calls) {
  if (!CHECKED_FAMILIES.has(call.family) || call.name === "repeat" || NOT_ON_A_SURFACE.has(call.id)) continue;

  for (const surfaceName of call.surfaces) {
    const surface = surfaces.get(surfaceName);

    if (surface === undefined) continue;
    const member = RENAMED[call.id] ?? camel(call.name);
    const property = surface.getProperty(member);
    const subject = `${call.id} on ${surfaceName}.${member}`;

    if (property === undefined) {
      differences.push(`[missing call] ${subject}`);
      continue;
    }

    checkedCalls += 1;

    const answers = checker
      .getTypeOfSymbol(property)
      .getCallSignatures()
      .filter((signature) => servesTarget(call.id, signature))
      .flatMap((signature) => membersOf(checker.getAwaitedType(signature.getReturnType()) ?? signature.getReturnType()));

    if (answers.length === 0) {
      differences.push(`[missing overload] ${subject}`);
      continue;
    }

    const kinds = new Set(answers.flatMap((answer) => propertyLiterals(answer, "kind")));
    const modelOutcomes = (call.outcomes ?? []).filter((o) => !(typeof o === "string" ? o : o.name).startsWith("@"));
    const expected = new Set(modelOutcomes.map((o) => screaming(typeof o === "string" ? o : o.name)));
    // A declared error of a step or a wait is a type parameter, so it has no literal kind here.
    const extra = [...kinds].filter((kind) => !expected.has(kind));
    const missing = [...expected].filter((kind) => !kinds.has(kind));

    if (call.outcomes !== undefined && (extra.length > 0 || missing.length > 0)) {
      differences.push(`[outcomes] ${subject}: TypeScript extra [${extra}], missing [${missing}]`);
    }

    for (const outcome of modelOutcomes) {
      if (typeof outcome === "string" || outcome.reasons === undefined) continue;
      const outcomeKind = screaming(outcome.name);

      const expectedReasons = new Set(
        outcome.reasons.flatMap((reason) =>
          reason.startsWith("@") ? (call.groups[reason.slice(1)] ?? []).map(screaming) : [screaming(reason)],
        ),
      );

      const reasonTypes = answers
        .filter((answer) => propertyLiterals(answer, "kind").includes(outcomeKind))
        .flatMap((answer) => {
          const field = answer.getProperty("reason") ?? answer.getProperty("error");

          return field === undefined ? [] : membersOf(checker.getTypeOfSymbol(field));
        });

      const reasonKinds = new Set(reasonTypes.flatMap((reason) => propertyLiterals(reason, "kind")));
      const extraReasons = [...reasonKinds].filter((kind) => !expectedReasons.has(kind));
      const missingReasons = [...expectedReasons].filter((kind) => !reasonKinds.has(kind));

      if (extraReasons.length > 0 || missingReasons.length > 0) {
        differences.push(`[reasons] ${subject} ${outcomeKind}: TypeScript extra [${extraReasons}], missing [${missingReasons}]`);
      }

      if (outcomeKind.startsWith("MAYBE_") && typeof call.lost_reply === "string") {
        const retries = new Set(
          reasonTypes.filter((reason) => propertyLiterals(reason, "kind").includes("LOST_REPLY")).flatMap((reason) => propertyLiterals(reason, "retry")),
        );

        if (retries.size !== 1 || !retries.has(call.lost_reply)) {
          differences.push(`[lost reply] ${subject}: TypeScript [${[...retries]}], model ${call.lost_reply}`);
        }
      }

      // The code sets of the coded classes of this failure outcome.
      const sets = codeSets[call.id];

      if (sets === undefined) continue;

      for (const reason of reasonTypes) {
        const className = CODED[propertyLiterals(reason, "kind")[0] ?? ""];

        if (className === undefined) continue;
        const codes = new Set(propertyLiterals(reason, "code"));
        const modelCodes = new Set(sets[className] ?? []);
        const extraCodes = [...codes].filter((code) => !modelCodes.has(code));
        const missingCodes = [...modelCodes].filter((code) => !codes.has(code));

        if (extraCodes.length > 0 || missingCodes.length > 0) {
          differences.push(`[codes] ${subject} ${outcomeKind} ${className}: TypeScript extra [${extraCodes}], missing [${missingCodes}]`);
        }
      }
    }
  }
}

for (const difference of differences) console.log(difference);

console.log(`typescript: ${calls.length} model calls; ${checkedCalls} call forms checked; ${differences.length} differences`);

process.exit(differences.length === 0 ? 0 : 1);
