/* oxlint-disable anti-slop/require-readable-spacing, anti-slop/require-safety-comment-for-type-assertion, anti-slop/no-runtime-typeof -- adapted from the check of the API folder; its layout is kept so that a diff against it stays readable. */

// The model parity check of the v10 API, run against the real client. Adapted from the check of the API folder
// (`api/v10/tests/typescript/parity/check-model.ts`): it compares what the TypeScript compiler gives as the type of
// each call of the client with the model (`api/v10/model/`): the call exists, the outcome kinds of each overload, the
// reason kinds of each failure outcome, the lost-reply retry value, the code sets of the coded classes.
//
// `checkModelParity(options)` returns the differences; `tests/unit/surface_v10.test.ts` runs it.

import { spawnSync } from "node:child_process";
import { mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";

import ts from "@typescript/typescript6";

export interface ModelParityResult {
  readonly modelCalls: number;
  readonly checkedCalls: number;
  readonly differences: readonly string[];
}

const RENAMED: Record<string, string> = { "app.transaction": "inTransaction" };
const NOT_ON_A_SURFACE = new Set(["app.create", "test_runtime.create"]);
const CHECKED_FAMILIES = new Set(["write", "read", "wait", "command", "step", "work_or_fail", "answer"]);
const CODED: Record<string, string> = {
  TRANSIENT_ERROR: "TransientError",
  DEPLOY_ERROR: "DeployError",
  INVALID_CALL: "InvalidCall",
};

/** Reads TOML files of a folder through Python (`tomllib`); one parsed document per file. */
function readTomlFiles(folder: string, files: readonly string[]): readonly unknown[] {
  const script = "import json,sys,tomllib\nprint(json.dumps([tomllib.load(open(f,'rb')) for f in sys.argv[1:]]))";
  const res = spawnSync("python3", ["-I", "-c", script, ...files.map((file) => path.join(folder, file))], {
    encoding: "utf8",
    maxBuffer: 64 * 1024 * 1024,
  });

  if (res.status !== 0) {
    throw new Error(`could not read the model: ${res.stderr}`);
  }

  // SAFETY: the script prints one JSON array.
  return JSON.parse(res.stdout) as unknown[];
}

/** Compares the client types (`clientIndex`) with the model under `v10Root`. */
export function checkModelParity(options: {
  readonly v10Root: string;
  readonly clientIndex: string;
  readonly nodeTypesRoot: string;
}): ModelParityResult {
  const workDir = mkdtempSync(path.join(os.tmpdir(), "horsies-parity-"));

  try {
    return runCheck(options.v10Root.endsWith("/") ? options.v10Root : `${options.v10Root}/`, workDir, options);
  } finally {
    rmSync(workDir, { recursive: true, force: true });
  }
}

function runCheck(
  V10: string,
  workDir: string,
  options: { readonly clientIndex: string; readonly nodeTypesRoot: string },
): ModelParityResult {
  const HERE = `${workDir}/`;

  writeFileSync(`${HERE}surfaces.ts`, readFileSync(`${V10}tests/typescript/parity/surfaces.ts`, "utf8"), "utf8");
  writeFileSync(
    `${HERE}tsconfig.json`,
    JSON.stringify({
      compilerOptions: {
        target: "ES2022",
        lib: ["ES2022", "ESNext.Disposable"],
        module: "ESNext",
        moduleResolution: "Bundler",
        types: ["node"],
        typeRoots: [options.nodeTypesRoot],
        noEmit: true,
        strict: true,
        exactOptionalPropertyTypes: true,
        skipLibCheck: true,
        allowImportingTsExtensions: true,
        paths: { horsies: [options.clientIndex], pg: [`${V10}typescript/pg.d.ts`] },
      },
      files: ["surfaces.ts"],
    }),
    "utf8",
  );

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
const callFiles = readdirSync(`${V10}model`).filter((name) => name.startsWith("calls-"));
const documents = readTomlFiles(`${V10}model`, callFiles) as {
  call?: Omit<ModelCall, "groups">[];
  reason_group?: Record<string, readonly string[]>;
}[];
for (const document of documents) {
  for (const call of document.call ?? []) calls.push({ ...call, groups: document.reason_group ?? {} });
}
const codeSets = (
  readTomlFiles(`${V10}model/generated`, ["code-sets.toml"])[0] as {
    call: Record<string, Record<string, readonly string[]>>;
  }
).call;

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

return { modelCalls: calls.length, checkedCalls, differences };
}
