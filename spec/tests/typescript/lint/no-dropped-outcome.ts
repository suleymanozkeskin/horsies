// The check of `perennial/no-dropped-result` over the shape test N3, with the v10 types.
//
// The client's ESLint rule (`clients/typescript/eslint-plugin/src/no-dropped-result.ts`) reports an expression
// statement that is not an assignment and whose value, or awaited value, carries the outcome mark: a property whose key
// is a `unique symbol` and whose type is the text `"perennial.Result"` (`src/result-brand.ts`, `isBrandProperty`). It
// reads only the mark (no fallback on `kind: "OK"`). It also reports `void <outcome>`: `void` hides an
// outcome from the type checker, never from the run-time rule, so `ignore(...)` is the one discard. Its message names
// `ignore(...)`. ESLint and its parser are not installed here, so this script applies the same test with the TypeScript
// compiler API to the file and the types that the rule would see.
//
// Run from this folder:
// - `bun no-dropped-outcome.ts`: the check of N3. Exit 0: every line marked `// expect: ANY` in N3 is reported, and no
//   other line. Exit 1: a difference.
// - `bun no-dropped-outcome.ts <tsconfig>`: every file of that project. Exit 0: no statement drops an outcome.

import ts from "../../../typescript/node_modules/typescript/lib/typescript.js";

const MARK = "perennial.Result";
const SHAPE_DIR = new URL("../shape/", import.meta.url).pathname;
const PROJECT = process.argv[2];
const CONFIG = PROJECT ?? `${SHAPE_DIR}tsconfig.n3.json`;
const FILE = `${SHAPE_DIR}n3-dropped-outcome.ts`;

/** The key of `property` is a `unique symbol` and its type, without `undefined`, is the mark text. */
function isMarkProperty(checker: ts.TypeChecker, property: ts.Symbol): boolean {
  const declaration = property.valueDeclaration;
  if (declaration === undefined) return false;
  const name = ts.getNameOfDeclaration(declaration);
  if (name === undefined || !ts.isComputedPropertyName(name)) return false;
  const keyType = checker.getTypeAtLocation(name.expression);
  if ((keyType.flags & ts.TypeFlags.UniqueESSymbol) === 0) return false;
  const valueType = checker.getNonNullableType(checker.getTypeOfSymbol(property));
  return valueType.isStringLiteral() && valueType.value === MARK;
}

/** A member of `type` (the type, or a member of its union) has the mark. */
function carriesMark(checker: ts.TypeChecker, type: ts.Type): boolean {
  const members = type.isUnion() ? type.types : [type];
  return members.some((member) => checker.getPropertiesOfType(member).some((p) => isMarkProperty(checker, p)));
}

/** "outcome", "promised outcome" or "none", as the rule's `heldResultOf`. */
function heldOutcome(checker: ts.TypeChecker, type: ts.Type): "outcome" | "promised outcome" | "none" {
  if (carriesMark(checker, type)) return "outcome";
  const awaited = checker.getAwaitedType(type);
  if (awaited !== undefined && awaited !== type && carriesMark(checker, awaited)) return "promised outcome";
  return "none";
}

const parsed = ts.getParsedCommandLineOfConfigFile(CONFIG, {}, {
  ...ts.sys,
  onUnRecoverableConfigFileDiagnostic: (d) => {
    throw new Error(ts.flattenDiagnosticMessageText(d.messageText, "\n"));
  },
});
if (parsed === undefined) {
  console.error(`no config at ${CONFIG}`);
  process.exit(2);
}
const program = ts.createProgram({ rootNames: parsed.fileNames, options: parsed.options });
const checker = program.getTypeChecker();
/** The expression whose value a statement drops: the operand of `void <expression>`, else the expression. */
function droppedValue(expression: ts.Expression): { readonly value: ts.Expression; readonly byVoid: boolean } {
  const bare = ts.skipParentheses(expression);
  return ts.isVoidExpression(bare)
    ? { value: ts.skipParentheses(bare.expression), byVoid: true }
    : { value: bare, byVoid: false };
}

/** The lines of `source` whose statement drops an outcome, with the rule's message. */
function droppedLines(source: ts.SourceFile): Map<number, string> {
  const found = new Map<number, string>();
  function visit(node: ts.Node): void {
    if (ts.isExpressionStatement(node)) {
      const { value, byVoid } = droppedValue(node.expression);
      const isAssignment = ts.isBinaryExpression(value) && value.operatorToken.kind === ts.SyntaxKind.EqualsToken;
      if (!isAssignment) {
        const held = heldOutcome(checker, checker.getTypeAtLocation(value));
        if (held !== "none") {
          const line = source.getLineAndCharacterOfPosition(node.getStart()).line + 1;
          const how = byVoid ? "dropped with void" : "dropped";
          found.set(
            line,
            `${how} ${held}: ${node.getText().slice(0, 70)} (look at it, or drop it with ignore(...))`,
          );
        }
      }
    }
    ts.forEachChild(node, visit);
  }
  visit(source);
  return found;
}

if (PROJECT !== undefined) {
  let total = 0;
  for (const source of program.getSourceFiles()) {
    if (source.isDeclarationFile || source.fileName.includes("/node_modules/")) continue;
    for (const [line, text] of droppedLines(source)) {
      total += 1;
      console.log(`${source.fileName}:${line}  ${text}`);
    }
  }
  console.log(`${total} dropped outcomes`);
  process.exit(total === 0 ? 0 : 1);
}

const source = program.getSourceFile(FILE);
if (source === undefined) {
  console.error(`no source file ${FILE}`);
  process.exit(2);
}
const reported = droppedLines(source);
for (const [line, text] of reported) console.log(`n3-dropped-outcome.ts:${line}  ${text}`);
const expected = new Set<number>();
source.getFullText().split("\n").forEach((text, index) => {
  if (text.includes("// expect: ANY")) expected.add(index + 1);
});
const missing = [...expected].filter((line) => !reported.has(line));
const unexpected = [...reported.keys()].filter((line) => !expected.has(line));
console.log(`expected ${expected.size}, reported ${reported.size}, missing [${missing}], unexpected [${unexpected}]`);
process.exit(missing.length === 0 && unexpected.length === 0 ? 0 : 1);
