// The rule `no-dropped-result`: an expression statement whose value is a Perennial `Result`, an array or a tuple of Results, or a
// `Promise` of one of these, is an error. The statement drops the value, so the caller never reads which error the call gave.
//
// Passes:
// - `ignore(outcome)`: the one deliberate discard. It returns `void`, and its argument is not a statement.
// - A call that gives no outcome (`ctx.publish`, `output.write`).
// - An assignment (`r = await app.send(...)`): the value is stored.
// - A value that is used (`const r = ...`, `return ...`, an argument): that is not an expression statement.
//
// `@typescript-eslint/no-floating-promises` refuses a `Promise` that is not awaited, of any type. This rule refuses
// a `Result` that is dropped, awaited or not.
//
// The rule needs type information: the parser of typescript-eslint with `parserOptions.projectService` (or
// `parserOptions.project`). Without it, `getParserServices` throws, and ESLint stops the lint with "Error while loading
// rule 'perennial/no-dropped-result': You have used a rule which requires type information, but don't have
// parserOptions set to generate type information for this file".

import { AST_NODE_TYPES, ESLintUtils, type TSESLint, type TSESTree } from "@typescript-eslint/utils";

import { heldResultOf } from "./result-brand.ts";

/** The page that documents the rules of this package. */
const RULE_DOCS_URL = "https://github.com/suleymanozkeskin/perennial/tree/main/clients/typescript/eslint-plugin#no-dropped-result";

/** The ids of the messages that the rule reports. */
export type DroppedResultMessage = "droppedResult" | "droppedPromisedResult" | "voidedResult";

const createRule = ESLintUtils.RuleCreator(() => RULE_DOCS_URL);

/** The rule `no-dropped-result`. */
export const noDroppedResult: TSESLint.RuleModule<DroppedResultMessage, []> = createRule({
  name: "no-dropped-result",
  meta: {
    type: "problem",
    docs: {
      description: "Refuse an expression statement that drops a Perennial Result or a Promise of one",
    },
    messages: {
      droppedResult:
        "This statement drops a Perennial outcome. Read its `kind`, or discard it with `ignore(...)`.",
      droppedPromisedResult:
        "This statement drops a Promise of a Perennial outcome. Await it and read its `kind`, or discard it with `ignore(await ...)`.",
      voidedResult:
        "`void` hides a Perennial outcome from this rule, never from the run-time rule. Read its `kind`, or discard it with `ignore(...)`.",
    },
    schema: [],
  },
  defaultOptions: [],
  create(context) {
    const services = ESLintUtils.getParserServices(context);
    const checker = services.program.getTypeChecker();

    return {
      ExpressionStatement(statement: TSESTree.ExpressionStatement): void {
        if (statement.expression.type === AST_NODE_TYPES.AssignmentExpression) {
          return;
        }

        const dropped =
          statement.expression.type === AST_NODE_TYPES.UnaryExpression && statement.expression.operator === "void"
            ? statement.expression.argument
            : statement.expression;

        const isVoided = dropped !== statement.expression;
        const held = heldResultOf(checker, services.getTypeAtLocation(dropped));

        if (isVoided && held !== "noResult") {
          context.report({ node: statement, messageId: "voidedResult" });

          return;
        }

        switch (held) {
          case "noResult":
            return;
          case "result":
            context.report({ node: statement, messageId: "droppedResult" });

            return;
          case "promisedResult":
            context.report({ node: statement, messageId: "droppedPromisedResult" });

            return;
          default: {
            const unreachable: never = held;

            return unreachable;
          }
        }
      },
    };
  },
});
