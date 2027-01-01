// Each public call of the durable context has its whole body in one `try` that ends in `#endCall` with the name of the call.
// So no part of a call can throw a refusal that a `catch` of the body hides.

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";

import ts from "@typescript/typescript6";

const SOURCE = new URL("../../perennial/src/engine/context.ts", import.meta.url);

/** The methods that only read a field of the context: they refuse nothing. */
const FIELD_READS: ReadonlySet<string> = new Set(["origin", "rootOrigin"]);

/** The private methods that do the work of two public calls each: they have the guard, and get the name of the call. */
const SHARED_CALLS: ReadonlySet<string> = new Set(["#send", "#start"]);

/** The methods of the context class that have a body, by name. */
function methodsOfTheContext(): ReadonlyMap<string, readonly ts.Statement[]> {
  const file = ts.createSourceFile("context.ts", readFileSync(SOURCE, "utf8"), ts.ScriptTarget.Latest, true);
  const context = file.statements.filter(ts.isClassDeclaration).find((found) => found.name?.text === "DurableWorkflowContext");

  assert.ok(context !== undefined, "the test did not find the context class");

  return new Map(
    context.members.filter(ts.isMethodDeclaration).flatMap((method) => (method.body === undefined ? [] : [[method.name.getText(), method.body.statements] as const])),
  );
}

/** Whether `statements` end in a `try` whose `catch` ends the call `name` (the text of the argument). Only declarations
 * of variables may stand before the `try`. */
function hasTheGuard(statements: readonly ts.Statement[], name: string): boolean {
  const last = statements.at(-1);

  return (
    last !== undefined &&
    ts.isTryStatement(last) &&
    statements.slice(0, -1).every(ts.isVariableStatement) &&
    last.tryBlock.statements[0]?.getText() === "this.#requireOpenWakeUp();" &&
    last.catchClause?.block.statements.at(-1)?.getText() === `return this.#endCall(${name}, thrown);`
  );
}

/** Whether `statements` are one `return` of a shared call that gets the name `name` first. */
function givesItsNameOn(statements: readonly ts.Statement[], name: string): boolean {
  const [only] = statements;

  return statements.length === 1 && [...SHARED_CALLS].some((shared) => only?.getText().startsWith(`return this.${shared}(${name}, `));
}

test("each call of the context ends in the guard with its own name", () => {
  const methods = methodsOfTheContext();
  const calls = [...methods].filter(([name]) => !name.startsWith("#") && !FIELD_READS.has(name));

  const open = calls.filter(([name, statements]) => !hasTheGuard(statements, `"ctx.${name}"`) && !givesItsNameOn(statements, `"ctx.${name}"`));

  assert.ok(calls.length > 30, `the test found ${calls.length} calls only`);
  assert.deepEqual(open.map(([name]) => name), []);

  for (const shared of SHARED_CALLS) {
    assert.ok(hasTheGuard(methods.get(shared) ?? [], "call"), shared);
  }
});
