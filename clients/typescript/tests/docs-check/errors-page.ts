// The errors reference page of the TypeScript docs against the code unions of the client: each list of codes on
// `website/src/content/docs/typescript/tasks/errors.md`, and each number of codes that the page names, is the closed
// union of `horsies/src/api/types.ts` with the same name. The Python page has the same check in
// `website/scripts/errors_reference.py`.

import ts from "@typescript/typescript6";

/** Where the page shows the codes of one union. */
type CodePlace =
  /** The first column of the table under the heading. */
  | { readonly kind: "TABLE"; readonly heading: string }
  /** The second column of the table under the heading, after the name of the reason; a row whose code comes from
   * another list has words there. */
  | { readonly kind: "REASON_TABLE"; readonly heading: string }
  /** The codes after the colon of one list item, with their number in parentheses. */
  | { readonly kind: "COUNTED_ITEM"; readonly heading: string; readonly label: string }
  /** The codes after the colon of one list item that names no number. */
  | { readonly kind: "ITEM"; readonly heading: string; readonly label: string }
  /** The paragraph under the heading that holds only codes; the text of the section names their number. */
  | { readonly kind: "COUNTED_PARAGRAPH"; readonly heading: string };

/** The unions that the page lists in full, and the place of each. */
const LISTED_UNIONS: ReadonlyMap<string, CodePlace> = new Map<string, CodePlace>([
  ["BuiltInCode", { kind: "TABLE", heading: "### Failure Codes (`BuiltInCode`)" }],
  ["WorkflowFailureCause", { kind: "TABLE", heading: "### Workflow Failure Causes (`WorkflowFailureCause`)" }],
  ["CancelCause", { kind: "TABLE", heading: "### Cancel Causes (`CancelCause`)" }],
  ["DeadlineCause", { kind: "TABLE", heading: "### Deadline Causes (`DeadlineCause`)" }],
  ["QuarantineReason", { kind: "TABLE", heading: "### Quarantine Reasons (`QuarantineReason`)" }],
  ["ReasonCode", { kind: "REASON_TABLE", heading: "## Reasons of Calls" }],
  ["TransientCode", { kind: "COUNTED_ITEM", heading: "### The Coded Reasons", label: "TransientError" }],
  ["DeployCode", { kind: "COUNTED_ITEM", heading: "### The Coded Reasons", label: "DeployError" }],
  ["InvalidCallCode", { kind: "COUNTED_ITEM", heading: "### The Coded Reasons", label: "InvalidCall" }],
  ["CallerTransactionCode", { kind: "ITEM", heading: "### The Coded Reasons", label: "CallerTransactionFailed" }],
  ["CheckProblemCode", { kind: "COUNTED_PARAGRAPH", heading: "## Configuration Problems" }],
]);

/** What a place of the page holds. */
type PlaceText =
  | { readonly kind: "FOUND"; readonly codes: readonly string[]; readonly number: NamedNumber }
  | { readonly kind: "NOT_FOUND"; readonly missing: string };

/** The number of codes that a place names in words. */
type NamedNumber =
  | { readonly kind: "NAMED"; readonly count: number }
  | { readonly kind: "MISSING" }
  | { readonly kind: "NOT_EXPECTED" };

/** The members of each exported union of text literals in `source`, by the name of the type. */
export function codeUnions(source: string): ReadonlyMap<string, readonly string[]> {
  const file = ts.createSourceFile("types.ts", source, ts.ScriptTarget.ES2022, false, ts.ScriptKind.TS);
  const unions = new Map<string, readonly string[]>();

  for (const statement of file.statements) {
    if (!ts.isTypeAliasDeclaration(statement)) continue;
    const members = ts.isUnionTypeNode(statement.type) ? statement.type.types : [statement.type];

    const codes = members.flatMap((member) =>
      ts.isLiteralTypeNode(member) && ts.isStringLiteral(member.literal) ? [member.literal.text] : [],
    );

    if (codes.length === members.length) unions.set(statement.name.text, codes);
  }

  return unions;
}

/** One line per difference between the code lists of the page and the unions of the client; no line when they agree. */
export function errorsPageDifferences(page: string, typesSource: string): readonly string[] {
  const unions = codeUnions(typesSource);

  return [...LISTED_UNIONS].flatMap(([union, place]) => {
    const codes = unions.get(union);

    if (codes === undefined) return [`${union}: the client has no union of text codes with this name`];

    return placeDifferences(union, codes, readPlace(page, place));
  });
}

function placeDifferences(union: string, codes: readonly string[], found: PlaceText): readonly string[] {
  if (found.kind === "NOT_FOUND") return [`${union}: the page has no ${found.missing}`];
  const differences: string[] = [];
  const lacking = codes.filter((code) => !found.codes.includes(code));
  const unknown = found.codes.filter((code) => !codes.includes(code));
  const repeated = found.codes.filter((code, at) => found.codes.indexOf(code) !== at);

  if (lacking.length > 0) differences.push(`${union}: the page lacks ${lacking.join(", ")}`);

  if (unknown.length > 0) differences.push(`${union}: the client does not have ${unknown.join(", ")}`);

  if (repeated.length > 0) differences.push(`${union}: the page repeats ${repeated.join(", ")}`);

  if (found.number.kind === "MISSING") differences.push(`${union}: the page names no number of codes`);

  if (found.number.kind === "NAMED" && found.number.count !== codes.length) {
    differences.push(`${union}: the page says ${found.number.count} codes, the client has ${codes.length}`);
  }

  return differences;
}

function readPlace(page: string, place: CodePlace): PlaceText {
  const section = sectionLines(page, place.heading);

  if (section === undefined) return { kind: "NOT_FOUND", missing: `heading "${place.heading}"` };

  switch (place.kind) {
    case "TABLE": {
      const codes = section.flatMap((line) => /^\| `([A-Z0-9_]+)` \|/.exec(line)?.[1] ?? []);

      return { kind: "FOUND", codes, number: { kind: "NOT_EXPECTED" } };
    }

    case "REASON_TABLE": {
      const codes = section.flatMap((line) => /^\| `[A-Za-z]+` \| `([A-Z0-9_]+)` \|/.exec(line)?.[1] ?? []);

      return { kind: "FOUND", codes, number: { kind: "NOT_EXPECTED" } };
    }

    case "COUNTED_ITEM":
    case "ITEM": {
      const item = section.find((line) => line.startsWith(`- \`${place.label}\``));

      if (item === undefined) return { kind: "NOT_FOUND", missing: `list item for ${place.label}` };
      const number: NamedNumber = place.kind === "ITEM" ? { kind: "NOT_EXPECTED" } : namedNumber(item);

      return { kind: "FOUND", codes: codesIn(item.slice(item.indexOf(":") + 1)), number };
    }

    case "COUNTED_PARAGRAPH": {
      const list = section.find((line) => /^`[A-Z0-9_]+`(, `[A-Z0-9_]+`)*\.?$/.test(line));

      if (list === undefined) return { kind: "NOT_FOUND", missing: `paragraph of codes under "${place.heading}"` };

      return { kind: "FOUND", codes: codesIn(list), number: namedNumber(section.join("\n")) };
    }
  }
}

/** The lines under a heading, up to the next heading of any level. */
function sectionLines(page: string, heading: string): readonly string[] | undefined {
  const lines = page.split("\n");
  const start = lines.indexOf(heading);

  if (start < 0) return undefined;
  const rest = lines.slice(start + 1);
  const end = rest.findIndex((line) => line.startsWith("#"));

  return end < 0 ? rest : rest.slice(0, end);
}

function codesIn(text: string): readonly string[] {
  return [...text.matchAll(/`([A-Z][A-Z0-9_]+)`/g)].flatMap((match) => match[1] ?? []);
}

function namedNumber(text: string): NamedNumber {
  const digits = /\((\d+) codes/.exec(text)?.[1];

  return digits === undefined ? { kind: "MISSING" } : { kind: "NAMED", count: Number(digits) };
}
