// The outcomes of errors_reference_typescript.py, on small copies of the types, the catalog, the model and the page.
import { describe, expect, test } from "bun:test";
import { spawnSync } from "node:child_process";
import { mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

const SCRIPT = fileURLToPath(new URL("./errors_reference_typescript.py", import.meta.url));

const UNIONS = [
  "TransientCode", "DeployCode", "InvalidCallCode", "CallerTransactionCode", "CheckProblemCode", "BuiltInCode",
  "WorkflowFailureCause", "CancelCause", "DeadlineCause", "QuarantineReason", "ReasonCode",
];

// One union holds a doc comment with a semicolon and a quoted word, as the client's types do.
const TYPES = UNIONS.map((name) => `export type ${name} =\n  /** The "${name}" case; a comment. */\n  "${name.toUpperCase()}_A";\n`).join("");

const CATALOG = `export const PROCESS_LOSS_CODES: ReadonlyArray<BuiltInCode> = Object.freeze([
  BuiltInCode.BUILTINCODE_A,
]);
`;

// The text that the program holds TypeScript words for.
const FEED_GAP = "feed.acknowledge_and_read: retention dropped unread events; resume from lowest_position.";

const MODEL = `[reason.Some]
code = "REASONCODE_A"
retry = "NEVER"
meaning = "The meaning of the model. v3 decision: a note for the author."

[reason.FeedGap]
code = "FEED_GAP"
retry = "NEVER"
meaning = "${FEED_GAP}"
`;

const table = (name) => `| Code | Meaning |\n|------|---------|\n| \`${name.toUpperCase()}_A\` | A. |\n`;

const PAGE = `# Errors Reference
### Failure Codes (\`BuiltInCode\`)
${table("BuiltInCode")}
\`PROCESS_LOSS_CODES\` has the six codes.

### Workflow Failure Causes (\`WorkflowFailureCause\`)
${table("WorkflowFailureCause")}
### Cancel Causes (\`CancelCause\`)
${table("CancelCause")}
### Deadline Causes (\`DeadlineCause\`)
${table("DeadlineCause")}
### Quarantine Reasons (\`QuarantineReason\`)
${table("QuarantineReason")}
## Reasons of Calls
| Reason | Code | \`retry\` | Meaning |
|--------|------|---------|---------|
| \`Some\` | \`REASONCODE_A\` | \`NEVER\` | An old meaning. |
| \`FeedGap\` | from another list | \`NEVER\` | An old meaning. |
### The Coded Reasons
- \`TransientError\` (0 codes): old.
- \`DeployError\` (0 codes): old.
- \`InvalidCall\` (0 codes): old.
- \`CallerTransactionFailed\` old.

## Configuration Problems

The codes of \`CheckProblemCode\` (9 codes):

\`OLD_CODE\`.
`;

function run(mode, page, types = TYPES, { catalog = CATALOG, model = MODEL } = {}) {
  const folder = mkdtempSync(join(tmpdir(), "perennial-errors-page-"));
  const typesPath = join(folder, "types.ts");
  const pagePath = join(folder, "errors.md");
  const catalogPath = join(folder, "catalog.ts");
  const modelPath = join(folder, "reasons.toml");

  writeFileSync(typesPath, types);
  writeFileSync(pagePath, page);
  writeFileSync(catalogPath, catalog);
  writeFileSync(modelPath, model);

  const files = ["--types", typesPath, "--page", pagePath, "--catalog", catalogPath, "--reasons", modelPath];
  const done = spawnSync("python3", ["-I", SCRIPT, mode, ...files], { encoding: "utf8" });

  return { status: done.status, stderr: done.stderr, page: readFileSync(pagePath, "utf8") };
}

describe("errors_reference_typescript.py", () => {
  test("--write writes each list and count, and --check then accepts the page", () => {
    const written = run("--write", PAGE);

    expect(written.status).toBe(0);
    expect(written.page).toContain("- `TransientError` (1 codes, retry `LATER`): `TRANSIENTCODE_A`.");
    expect(written.page).toContain("The codes of `CheckProblemCode` (1 codes):\n\n`CHECKPROBLEMCODE_A`.");
    expect(run("--check", written.page).status).toBe(0);
  });

  test("--write writes the number and the names of the process loss codes, and names a lost attempt outside the set", () => {
    const types = TYPES.replace('"BUILTINCODE_A";', '"BUILTINCODE_A" | "ATTEMPT_LOST_LATER";');
    const written = run("--write", PAGE, types).page;

    expect(written).toContain("`PROCESS_LOSS_CODES` holds the 1 codes of an attempt");
    expect(written).toContain("cause the loss: `BUILTINCODE_A`. `ATTEMPT_LOST_LATER` is not in it");
    expect(written).not.toContain("the six codes");
  });

  test("a catalog without the list of the process loss codes stops the program", () => {
    const stopped = run("--check", PAGE, TYPES, { catalog: "" });

    expect(stopped.status).toBe(2);
    expect(stopped.stderr).toContain("PROCESS_LOSS_CODES");
  });

  test("--write takes the meaning of a reason from the model, or its TypeScript words", () => {
    const written = run("--write", PAGE).page;

    expect(written).toContain("| `Some` | `REASONCODE_A` | `NEVER` | The meaning of the model. |");
    expect(written).toContain("feed.acknowledgeAndRead: retention dropped unread events; resume from lowestPosition. |");
  });

  test("--write takes the retry condition of a reason from the model, and --check refuses another one", () => {
    const model = MODEL.replace('code = "FEED_GAP"\nretry = "NEVER"', 'code = "FEED_GAP"\nretry = "AFTER_CALL_CHANGE"')
      .replace('code = "REASONCODE_A"\nretry = "NEVER"', 'code = "REASONCODE_A"\nretry = "BY_CALL"');
    const stale = run("--write", PAGE).page;

    expect(run("--check", stale, TYPES, { model }).status).toBe(1);

    const written = run("--write", stale, TYPES, { model }).page;

    expect(written).toContain("| `FeedGap` | from another list | `AFTER_CALL_CHANGE` |");
    expect(written).toContain("| `REASONCODE_A` | `SAME_CALL_AGAIN`, `ONLY_AS_REPEAT` or `SAME_CALL_READS_THE_STATE` |");
    expect(run("--check", written, TYPES, { model }).status).toBe(0);
  });

  test("--check refuses a meaning that was changed on the page", () => {
    const changed = run("--write", PAGE).page.replace("The meaning of the model.", "Another meaning.");
    const checked = run("--check", changed);

    expect(checked.status).toBe(1);
    expect(checked.stderr).toContain("run --write");
  });

  test("a new text of the model for a reason with TypeScript words is reported, also by --write", () => {
    const model = MODEL.replace(FEED_GAP, "The feed has a gap.");
    const written = run("--write", PAGE, TYPES, { model });

    expect(written.status).toBe(1);
    expect(written.stderr).toContain("FeedGap: the model has another meaning now");
  });

  test("a reason of the model with no row on the page stops the program", () => {
    const model = `${MODEL}\n[reason.New]\nretry = "NEVER"\nmeaning = "A new one."\n`;
    const stopped = run("--check", PAGE, TYPES, { model });

    expect(stopped.status).toBe(2);
    expect(stopped.stderr).toContain("['New']");
  });

  test("--check refuses a list that differs from its union, and writes nothing", () => {
    const checked = run("--check", PAGE);

    expect(checked.status).toBe(1);
    expect(checked.page).toBe(PAGE);
    expect(checked.stderr).toContain("run --write");
  });

  test("--check refuses a table that lacks a code of its union", () => {
    const written = run("--write", PAGE).page;
    const types = TYPES.replace('"CANCELCAUSE_A";', '"CANCELCAUSE_A" | "CANCELCAUSE_B";');
    const checked = run("--check", written, types);

    expect(checked.status).toBe(1);
    expect(checked.stderr).toContain("CancelCause: the table lacks ['CANCELCAUSE_B']");
  });

  test("a member that is no quoted code stops the program, so no code is missing with no sign", () => {
    const stopped = run("--write", PAGE, TYPES.replace('"CANCELCAUSE_A";', '"CANCELCAUSE_A" | OtherCauses;'));

    expect(stopped.status).toBe(2);
    expect(stopped.stderr).toContain("OtherCauses");
    expect(stopped.page).toBe(PAGE);
  });

  test("a line comment with a semicolon does not cut a union short", () => {
    const types = TYPES.replace('"CANCELCAUSE_A";', '"CANCELCAUSE_A" // one; two\n  | "CANCELCAUSE_B";');
    const written = run("--write", PAGE, types);

    expect(written.stderr).toContain("CancelCause: the table lacks ['CANCELCAUSE_B']");
  });

  test("a union that is not there stops the program", () => {
    const stopped = run("--check", PAGE, TYPES.replace("export type DeployCode", "type Gone"));

    expect(stopped.status).toBe(2);
    expect(stopped.stderr).toContain("DeployCode");
  });
});
