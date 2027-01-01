// The rules of README.md (`perennial/no-dropped-result`, `@typescript-eslint/switch-exhaustiveness-check`) on the
// client's own code: every file of the projects `perennial/tsconfig.json` (the package source), `tests/tsconfig.json`
// (the tests), `examples/tsconfig.json` and `examples/showcase/tsconfig.json` (the examples), with one change for the boundary parsers (`BOUNDARY_PARSERS`). Run on Node from any folder, after
// `bun install --frozen-lockfile` in `clients/typescript/` (ci/unit.sh):
//
//   node eslint-plugin/lint-client.ts
//
// Exit status: 0 when no file gets a report; 1 when a file gets a report; 2 when a file does not lint (a fatal
// message of ESLint, as for a parse error) or a project's file list does not read.

import { fileURLToPath } from "node:url";

import { ESLint, type Linter } from "eslint";
import ts from "typescript";

import perennial from "./src/index.ts";
import { lintConfig } from "./lint-config.ts";
import { MADE_UP_FACT_ALLOWED } from "./made-up-fact-allowed.ts";

import type { ThrowBoundary } from "./src/only-defects-thrown.ts";

const WORKSPACE_DIR = fileURLToPath(new URL("../", import.meta.url));

/** The projects of the client's own code, relative to the workspace folder. */
const CLIENT_PROJECTS: readonly string[] = [
  "perennial/tsconfig.json",
  "tests/tsconfig.json",
  "examples/tsconfig.json",
  "examples/showcase/tsconfig.json",
];

/**
 * The boundary parsers of the client. Each one switches on a value of a set that the client does not own (a JSON
 * value, a `typeof` result, the platform and CPU of the host, a TypeScript syntax
 * kind), names the members that it reads, and takes the others in `default`: a refusal, or the next reader, which gets
 * the narrowed rest. In these files a `default` makes a switch exhaustive. `oxlint.config.ts` has overrides for some
 * of the same files, for the same reason.
 */
const BOUNDARY_PARSERS: readonly string[] = [
  "perennial/src/_catalog/events.ts",
  "perennial/src/_catalog/wire_common.ts",
  "perennial/src/native/load.ts",
  "perennial/src/engine/schema.ts",
];

/** The modules that decode answers of the core or read the dictionaries of the bridge: `perennial/no-made-up-fact` runs on
 * each of them, with the sites of `made-up-fact-allowed.ts`. A module is in the list when its entry exists there. */
const MADE_UP_FACT_MODULES: readonly string[] = Object.keys(MADE_UP_FACT_ALLOWED);

/**
 * The functions of the client's source that may throw something other than a `PerennialDefect`. Each one has a reason
 * that no result can carry.
 */
const THROW_BOUNDARIES: readonly ThrowBoundary[] = [
  {
    file: "engine/json_text.ts",
    function: "scalarTextWithin",
    reason: "throws again what is not the `RangeError` of a text past the longest string of the runtime.",
  },
  {
    file: "native/call/addon.ts",
    function: "addonOrThrow",
    reason:
      "throws the `CoreError`/`CoreDefect` of the thrown-errors contract that the native bridge shares (`thrown-errors.ts`): the call could not use the core in this process.",
  },
  {
    file: "native/call/defect.ts",
    function: "raiseDefect",
    reason:
      "throws the `CoreDefect` of the native bridge after the defect rule has reported it; in a worker process the throw is not reached.",
  },
  {
    file: "native/call/envelope.ts",
    function: "envelopeValue",
    reason:
      "throws the `CoreError` or `CoreDefect` that an addon call answered, after the defect rule.",
  },
  {
    file: "engine/app.ts",
    function: "loggedCodecCall",
    reason:
      "throws on to the core what the value codec of the app threw: the core records the refusal, and the log has the error itself.",
  },
  {
    file: "native/load.ts",
    function: "unreachable",
    reason:
      "throws the `ClientDefect` (a `CoreDefect` of the native bridge) at the end of an exhaustive switch.",
  },
  {
    file: "native/platform-open/bun.ts",
    function: "openPlatformPackage",
    reason:
      "throws the `ClientDefect` (a `CoreDefect` of the native bridge) at the end of an exhaustive switch.",
  },
  {
    file: "tools/command-line.ts",
    function: "parseToolFlags",
    reason:
      "rethrows an error of the flag parser that is not a usage refusal; it can only be a defect.",
  },
  {
    file: "tools/docs.ts",
    function: "packageVersionOf",
    reason:
      "rethrows an error of the manifest read that is not an I/O refusal; it can only be a defect.",
  },
  {
    file: "tools/files.ts",
    function: "ioCauseOf",
    reason:
      "rethrows a caught value that is not an I/O error with a code; it can only be a defect.",
  },
  {
    file: "engine/json_text.ts",
    function: "numberOfLiteral",
    reason:
      "throws the private `JsonRefused` of the JSON reader: the reader has no recursion and no callback, so the refusal leaves its loop by a throw, and `parseJsonTextInPieces` is the only caller that answers it as a result.",
  },
  {
    file: "engine/json_text.ts",
    function: "expect",
    reason:
      "throws the private `JsonRefused` of the JSON reader: the reader has no recursion and no callback, so the refusal leaves its loop by a throw, and `parseJsonTextInPieces` is the only caller that answers it as a result.",
  },
  {
    file: "engine/json_text.ts",
    function: "number",
    reason:
      "throws the private `JsonRefused` of the JSON reader: the reader has no recursion and no callback, so the refusal leaves its loop by a throw, and `parseJsonTextInPieces` is the only caller that answers it as a result.",
  },
  {
    file: "engine/json_text.ts",
    function: "hex4",
    reason:
      "throws the private `JsonRefused` of the JSON reader: the reader has no recursion and no callback, so the refusal leaves its loop by a throw, and `parseJsonTextInPieces` is the only caller that answers it as a result.",
  },
  {
    file: "engine/json_text.ts",
    function: "skipEscape",
    reason:
      "throws the private `JsonRefused` of the JSON reader: the reader has no recursion and no callback, so the refusal leaves its loop by a throw, and `parseJsonTextInPieces` is the only caller that answers it as a result.",
  },
  {
    file: "engine/json_text.ts",
    function: "skipString",
    reason:
      "throws the private `JsonRefused` of the JSON reader: the reader has no recursion and no callback, so the refusal leaves its loop by a throw, and `parseJsonTextInPieces` is the only caller that answers it as a result.",
  },
  {
    file: "engine/json_text.ts",
    function: "readMemberKey",
    reason:
      "throws the private `JsonRefused` of the JSON reader: the reader has no recursion and no callback, so the refusal leaves its loop by a throw, and `parseJsonTextInPieces` is the only caller that answers it as a result.",
  },
  {
    file: "engine/json_text.ts",
    function: "addValue",
    reason:
      "throws the private `JsonRefused` of the JSON reader: the reader has no recursion and no callback, so the refusal leaves its loop by a throw, and `parseJsonTextInPieces` is the only caller that answers it as a result.",
  },
  {
    file: "engine/json_text.ts",
    function: "closesAfterValue",
    reason:
      "throws the private `JsonRefused` of the JSON reader: the reader has no recursion and no callback, so the refusal leaves its loop by a throw, and `parseJsonTextInPieces` is the only caller that answers it as a result.",
  },
  {
    file: "engine/json_text.ts",
    function: "readDocument",
    reason:
      "throws the private `JsonRefused` of the JSON reader: the reader has no recursion and no callback, so the refusal leaves its loop by a throw, and `parseJsonTextInPieces` is the only caller that answers it as a result.",
  },
  {
    file: "engine/json_text.ts",
    function: "parseJsonTextInPieces",
    reason:
      "rethrows an error of the reader that is not a `JsonRefused`; it can only be a defect.",
  },
  {
    file: "engine/schema.ts",
    function: "parseStoredJsonInPieces",
    reason:
      "rethrows an error of the text decoder that does not say that the bytes are no UTF-8 text; it can only be a defect.",
  },
  {
    file: "tools/bin.ts",
    function: "run",
    reason:
      "rethrows what a child host raised while it ran: the frame of a boot failure is only for a child that does not serve yet.",
  },
  {
    file: "tools/bin.ts",
    function: "runLiveCheck",
    reason: "rethrows the error of the live check after the close of the app, so that a close that also fails does not replace it.",
  },
  {
    file: "engine/caller_tx.ts",
    function: "constructor",
    reason:
      "rethrows what the core raised in the middle of a call, after it marked the transaction as one that can only roll back.",
  },
  {
    file: "engine/caller_tx.ts",
    function: "#answerRead",
    reason:
      "rethrows the defect of an answer that the client cannot read, after it marked the transaction as one that can only roll back.",
  },
  {
    file: "engine/caller_tx.ts",
    function: "commitTransaction",
    reason:
      "rethrows the error of the user's driver for a COMMIT that the database refused, after the rollback.",
  },
  {
    file: "engine/caller_tx.ts",
    function: "jsonTextOfParam",
    reason:
      "refuses a database step parameter that has no JSON form with the error class of a failed statement, as `encodeStepParam` does.",
  },
  {
    file: "engine/caller_tx.ts",
    function: "encodeStepParam",
    reason:
      "refuses a database step parameter with the error class that a driver uses; the step connection works like the driver of the user.",
  },
  {
    file: "engine/caller_tx.ts",
    function: "query",
    reason:
      "rethrows what the statement of the user raised, as the driver does.",
  },
  {
    file: "engine/caller_tx.ts",
    function: "send",
    reason:
      "rethrows an error that is not a refusal of the call (`DurationNotWholeMicroseconds` is answered); it can only be a defect.",
  },
  {
    file: "engine/caller_tx.ts",
    function: "start",
    reason:
      "rethrows an error that is not a refusal of the call (`DurationNotWholeMicroseconds` is answered); it can only be a defect.",
  },
  {
    file: "engine/caller_tx.ts",
    function: "signalOrStart",
    reason:
      "rethrows an error that is not a refusal of the call (`DurationNotWholeMicroseconds` is answered); it can only be a defect.",
  },
  {
    file: "engine/caller_tx.ts",
    function: "rerun",
    reason:
      "rethrows an error that is not a refusal of the call (`DurationNotWholeMicroseconds` is answered); it can only be a defect.",
  },
  {
    file: "engine/caller_tx.ts",
    function: "sendBatch",
    reason:
      "rethrows an error that is not a refusal of the call (`DurationNotWholeMicroseconds` is answered); it can only be a defect.",
  },
  {
    file: "engine/caller_tx.ts",
    function: "startBatch",
    reason:
      "rethrows an error that is not a refusal of the call (`DurationNotWholeMicroseconds` is answered); it can only be a defect.",
  },
  {
    file: "engine/caller_tx.ts",
    function: "runInTransaction",
    reason:
      "rolls the transaction back and rethrows the error of the body of the user.",
  },
  {
    file: "engine/caller_tx.ts",
    function: "notBegun",
    reason:
      "rethrows the failure of the user's driver when it is no passing fault of the database (a permission or syntax failure of `BEGIN`).",
  },
  {
    file: "engine/context.ts",
    function: "handleUnanswered",
    reason:
      "throws `PerennialSuspendSignal`: it unwinds the durable body of the user at a wait that the core has not answered yet. A value cannot return through the frames of user code.",
  },
  {
    file: "engine/context.ts",
    function: "decodedOrUnreadable",
    reason:
      "throws `UnreadableRecordSignal`: it unwinds the durable body to the wrapper, which reports an unreadable recorded value through the wake-up end as RECORD_UNREADABLE.",
  },
  {
    file: "engine/context.ts",
    function: "#requireOpenWakeUp",
    reason:
      "throws the kept `UnreadableRecordSignal` or defect again: a body can catch the first throw, and no later call may reach the core.",
  },
  {
    file: "engine/context.ts",
    function: "#endCall",
    reason:
      "throws a `PerennialSuspendSignal`, an `UnreadableRecordSignal` or the end that an earlier call kept as they are, and otherwise the defect of the refused call after it kept that defect as the end of the wake-up.",
  },
  {
    file: "engine/context.ts",
    function: "record",
    reason:
      "rethrows the error of the function `compute` of the user after the failure is recorded.",
  },
  {
    file: "engine/units.ts",
    function: "durationToMicros",
    reason:
      "throws `DurationNotWholeMicroseconds` to the two chokepoints (`wholeMicrosOrRefusal`, `encodingDurations`), which answer it as `DURATION_NOT_WHOLE_MICROSECONDS`; no throw leaves a call.",
  },
  {
    file: "engine/units.ts",
    function: "wholeMicrosOrRefusal",
    reason:
      "rethrows an error that is not `DurationNotWholeMicroseconds`; it can only be a defect.",
  },
  {
    file: "engine/units.ts",
    function: "encodingDurations",
    reason:
      "rethrows an error that is not `DurationNotWholeMicroseconds`; it can only be a defect.",
  },
];

/** The config of README.md for the client's projects, and the rule option of the boundary parsers. Pure. */
function clientConfig(): Linter.Config[] {
  return [
    ...lintConfig({ kind: "projects", rootDir: WORKSPACE_DIR, tsconfigFiles: CLIENT_PROJECTS }),
    ...MADE_UP_FACT_MODULES.map((module): Linter.Config => ({
      files: [`perennial/src/${module}`],
      rules: { "perennial/no-made-up-fact": ["error", { allowed: [...(MADE_UP_FACT_ALLOWED[module] ?? [])] }] },
    })),
    {
      files: ["perennial/src/**/*.ts"],
      plugins: { perennial },
      rules: { "perennial/only-defects-thrown": ["error", { defectClass: "PerennialDefect", boundaries: [...THROW_BOUNDARIES] }] },
    },
    {
      files: [...BOUNDARY_PARSERS],
      rules: {
        "@typescript-eslint/switch-exhaustiveness-check": ["error", { considerDefaultExhaustiveForUnions: true }],
        // These files switch over sets that the client does not own, so a `default` that returns a value is their way to
        // take the members that they do not read.
        "perennial/no-default-value-on-closed-union": "off",
      },
    },
    {
      // The registration calls of `bun:test` (`test`, `describe`) return a promise that the runner awaits, and the tests
      // narrow a value with `!` after an assertion on it.
      files: ["tests/**"],
      rules: {
        "@typescript-eslint/no-floating-promises": "off",
        "@typescript-eslint/no-non-null-assertion": "off",
        "@typescript-eslint/no-explicit-any": "off",
      },
    },
  ];
}

/** The file list of a project, or the text of the diagnostics that stop its read. */
type ProjectRead = { readonly kind: "read"; readonly files: readonly string[] } | { readonly kind: "refused"; readonly text: string };

/** The outcome of the lint run. */
type Verdict = { readonly kind: "clean" } | { readonly kind: "reported" } | { readonly kind: "notLinted"; readonly text: string };

function diagnosticText(diagnostic: ts.Diagnostic): string {
  return ts.flattenDiagnosticMessageText(diagnostic.messageText, "\n");
}

/** The files of the project `tsconfigFile`, as the compiler reads it. Effects: reads the config and its folders. */
function projectFiles(tsconfigFile: string): ProjectRead {
  const unrecoverable: ts.Diagnostic[] = [];

  const host: ts.ParseConfigFileHost = {
    ...ts.sys,
    onUnRecoverableConfigFileDiagnostic: (diagnostic) => {
      unrecoverable.push(diagnostic);
    },
  };

  const parsed = ts.getParsedCommandLineOfConfigFile(`${WORKSPACE_DIR}${tsconfigFile}`, undefined, host);
  const diagnostics = [...unrecoverable, ...(parsed?.errors ?? [])];

  if (parsed === undefined || diagnostics.length > 0) {
    return { kind: "refused", text: `${tsconfigFile}: ${diagnostics.map(diagnosticText).join("; ")}` };
  }

  return { kind: "read", files: parsed.fileNames };
}

/** The verdict of the lint results: a fatal message first, then any report. Pure. */
function verdictOf(results: readonly ESLint.LintResult[]): Verdict {
  const fatal = results.flatMap((result) => result.messages.filter((message) => message.fatal === true).map((message) => `${result.filePath}: ${message.message}`));

  if (fatal.length > 0) {
    return { kind: "notLinted", text: fatal.join("\n") };
  }

  return results.some((result) => result.messages.length > 0) ? { kind: "reported" } : { kind: "clean" };
}

/** Lint `files` with the rules, in the client's projects. Effects: reads the files; writes the reports to stdout. */
async function lintClient(files: readonly string[]): Promise<Verdict> {
  const eslint = new ESLint({ cwd: WORKSPACE_DIR, overrideConfigFile: true, overrideConfig: clientConfig() });
  const results = await eslint.lintFiles([...files]);
  const formatter = await eslint.loadFormatter("stylish");

  process.stdout.write(await formatter.format(results));

  return verdictOf(results);
}

async function main(): Promise<number> {
  const reads = CLIENT_PROJECTS.map(projectFiles);
  const refusals = reads.flatMap((read) => (read.kind === "refused" ? [read.text] : []));

  if (refusals.length > 0) {
    process.stderr.write(`${refusals.join("\n")}\n`);

    return 2;
  }

  const files = reads.flatMap((read) => (read.kind === "read" ? read.files : []));
  const verdict = await lintClient(files);

  switch (verdict.kind) {
    case "clean":
      process.stdout.write(`${files.length} files, no report\n`);

      return 0;
    case "reported":
      return 1;
    case "notLinted":
      process.stderr.write(`${verdict.text}\n`);

      return 2;
  }
}

process.exitCode = await main();
