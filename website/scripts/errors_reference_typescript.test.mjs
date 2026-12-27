// The outcomes of errors_reference_typescript.py, on small copies of the types and of the page.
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

const table = (name) => `| Code | Meaning |\n|------|---------|\n| \`${name.toUpperCase()}_A\` | A. |\n`;

const PAGE = `# Errors Reference
### Failure Codes (\`BuiltInCode\`)
${table("BuiltInCode")}
### Workflow Failure Causes (\`WorkflowFailureCause\`)
${table("WorkflowFailureCause")}
### Cancel Causes (\`CancelCause\`)
${table("CancelCause")}
### Deadline Causes (\`DeadlineCause\`)
${table("DeadlineCause")}
### Quarantine Reasons (\`QuarantineReason\`)
${table("QuarantineReason")}
## Reasons of Calls
| Reason | Code |
|--------|------|
| \`Some\` | \`REASONCODE_A\` | A. |
### The Coded Reasons
- \`TransientError\` (0 codes): old.
- \`DeployError\` (0 codes): old.
- \`InvalidCall\` (0 codes): old.
- \`CallerTransactionFailed\` old.

## Configuration Problems

The codes of \`CheckProblemCode\` (9 codes):

\`OLD_CODE\`.
`;

function run(mode, page, types = TYPES) {
  const folder = mkdtempSync(join(tmpdir(), "perennial-errors-page-"));
  const typesPath = join(folder, "types.ts");
  const pagePath = join(folder, "errors.md");

  writeFileSync(typesPath, types);
  writeFileSync(pagePath, page);

  const done = spawnSync("python3", ["-I", SCRIPT, mode, "--types", typesPath, "--page", pagePath], { encoding: "utf8" });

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
