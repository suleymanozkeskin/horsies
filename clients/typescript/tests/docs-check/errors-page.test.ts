import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

import { describe, expect, test } from "bun:test";

import { codeUnions, errorsPageDifferences } from "./errors-page.ts";

const PAGE = readFileSync(
  fileURLToPath(new URL("../../../../website/src/content/docs/typescript/tasks/errors.md", import.meta.url)),
  "utf8",
);

const TYPES = readFileSync(fileURLToPath(new URL("../../horsies/src/api/types.ts", import.meta.url)), "utf8");

/** The page with one edit; the text to replace must stand in it once. */
function pageWith(before: string, after: string): string {
  expect(PAGE.split(before).length - 1).toBe(1);

  return PAGE.replace(before, () => after);
}

describe("the errors page of the TypeScript docs", () => {
  test("lists every code of the client's unions, and their numbers", () => {
    expect(errorsPageDifferences(PAGE, TYPES)).toEqual([]);
  });

  test("a code that the page lacks is reported", () => {
    const page = pageWith("| `TASK_STUCK` |", "| TASK_STUCK |");

    expect(errorsPageDifferences(page, TYPES)).toEqual(["BuiltInCode: the page lacks TASK_STUCK"]);
  });

  test("a reason whose code the page lacks is reported", () => {
    const page = pageWith("| `FeedGap` | `FEED_GAP` |", "| `FeedGap` | from a call catalog |");

    expect(errorsPageDifferences(page, TYPES)).toEqual(["ReasonCode: the page lacks FEED_GAP"]);
  });

  test("a new check code of the client is reported, with the number", () => {
    const count = codeUnions(TYPES).get("CheckProblemCode")?.length ?? 0;
    const types = TYPES.replace("export type CheckProblemCode =", '$&\n  | "NEW_CODE"');

    expect(errorsPageDifferences(PAGE, types)).toEqual([
      "CheckProblemCode: the page lacks NEW_CODE",
      `CheckProblemCode: the page says ${count} codes, the client has ${count + 1}`,
    ]);
  });

  test("a code that the client does not have is reported", () => {
    const page = pageWith("`NODE_ID_REPEATED`, ", "`NODE_ID_REPEATED`, `OLD_CODE`, ");

    expect(errorsPageDifferences(page, TYPES)).toEqual(["CheckProblemCode: the client does not have OLD_CODE"]);
  });

  test("a code that stands twice is reported", () => {
    const page = pageWith("`NODE_ID_REPEATED`, ", "`NODE_ID_REPEATED`, `NODE_ID_REPEATED`, ");

    expect(errorsPageDifferences(page, TYPES)).toEqual(["CheckProblemCode: the page repeats NODE_ID_REPEATED"]);
  });

  test("a list without its number is reported", () => {
    const count = codeUnions(TYPES).get("TransientCode")?.length ?? 0;
    const page = pageWith(`(${count} codes, retry \`LATER\`)`, "(retry `LATER`)");

    expect(errorsPageDifferences(page, TYPES)).toEqual(["TransientCode: the page names no number of codes"]);
  });

  test("a heading that the page does not have is reported", () => {
    const page = pageWith("### Cancel Causes (`CancelCause`)", "### Cancel Causes");

    expect(errorsPageDifferences(page, TYPES)).toEqual([
      'CancelCause: the page has no heading "### Cancel Causes (`CancelCause`)"',
    ]);
  });

  test("a list item that the page does not have is reported", () => {
    const page = pageWith("- `CallerTransactionFailed` carries", "- The caller transaction carries");

    expect(errorsPageDifferences(page, TYPES)).toEqual([
      "CallerTransactionCode: the page has no list item for CallerTransactionFailed",
    ]);
  });

  test("a union that the client does not have is reported", () => {
    const types = TYPES.replace("export type DeadlineCause =", "export type RenamedCause =");

    expect(errorsPageDifferences(PAGE, types)).toEqual([
      "DeadlineCause: the client has no union of text codes with this name",
    ]);
  });
});
