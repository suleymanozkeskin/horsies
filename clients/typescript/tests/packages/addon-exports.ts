// The exports of the addon that a published build must have, the test-only exports that it must not have, and the
// checks of a loaded export object.

/**
 * The exports that only a build with the cargo feature `test-probes` registers (`bridge/Cargo.toml`,
 * `bridge/src/call/callback_probe.rs`, `bridge/src/logging/forwarder_probe.rs`). A published build has none of them.
 */
export const TEST_ONLY_EXPORTS: readonly string[] = ["probeCallback", "probePanicLogForwarder", "probeReadTaskChildCore"];

/**
 * The functions of the addon that the client calls through `BridgeAddon` (`perennial/src/engine/bridge.ts`): a build that lacks
 * one cannot serve the package.
 */
export const REQUIRED_EXPORTS: readonly string[] = [
  "createCoreClient",
  "createTestRuntime",
  "createWebHandler",
  "checkDefinitionsStatic",
  "serveChild",
  "childMode",
  "baselineSqlFileTexts",
];

/** The test-only exports that the export object of a loaded addon has. Pure. */
export function testOnlyExportsIn(exports: object): readonly string[] {
  return TEST_ONLY_EXPORTS.filter((name) => name in exports);
}

/** The required exports that the export object of a loaded addon lacks, or has as a value that is not a function. Pure. */
export function missingExportsIn(exports: object): readonly string[] {
  return REQUIRED_EXPORTS.filter((name) => !(name in exports) || typeof (exports as Record<string, unknown>)[name] !== "function");
}

/**
 * The test-only export names that the bytes of an addon file hold. A build registers each export under its name, so a
 * build with the feature holds the name as text. Pure.
 */
export function testOnlyNamesInBytes(bytes: Uint8Array): readonly string[] {
  const buffer = Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);

  return TEST_ONLY_EXPORTS.filter((name) => buffer.includes(name, 0, "latin1"));
}

/**
 * The problem of the answer of `baselineSqlFileTexts()`, the call of the check that starts no core and connects to no
 * database: `none` when the answer is a value that is a non-empty array of texts. Pure.
 */
export function baselineAnswerProblem(answer: unknown): string | "none" {
  if (typeof answer !== "object" || answer === null || !("kind" in answer)) {
    return "baselineSqlFileTexts() did not answer with an envelope";
  }

  if (answer.kind !== "value") {
    return `baselineSqlFileTexts() threw: ${JSON.stringify(answer)}`;
  }

  const value = "value" in answer ? answer.value : undefined;

  return Array.isArray(value) && value.length > 0 && value.every((file) => typeof file === "string")
    ? "none"
    : "baselineSqlFileTexts() gave no baseline file";
}
