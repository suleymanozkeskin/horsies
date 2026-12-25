// The rule `implement-return-type`: the body that `implement` gives to a definition has a written return type.
//
// Without it, TypeScript infers the return type of the body. A declared error that a step of the body gets later is then
// reported on the `implement` line, far from the `return` that has it.
//
// The rule reads types. A call is a call of `implement` when its value has the mark of a horsies implementation: a
// property whose key is a `unique symbol` and whose type is the text `"TaskImplementation"` or
// `"WorkflowImplementation"`. It reads no name of a function or of an import. The body is the second argument. A body
// that is a function has its signature declared where it is written, also when it is a name; the rule asks for a return
// type there. A graph body is an object, and the rule does not look at it.

import { AST_NODE_TYPES, ESLintUtils, type TSESLint, type TSESTree } from "@typescript-eslint/utils";
import ts from "typescript";

/** The page that documents the rules of this package. */
const RULE_DOCS_URL = "https://github.com/suleymanozkeskin/horsies/tree/main/clients/typescript/eslint-plugin#implement-return-type";

/** The marks of the implementation types of horsies. */
const IMPLEMENTATION_MARKS: ReadonlySet<string> = new Set(["TaskImplementation", "WorkflowImplementation"]);

/** The ids of the messages that the rule reports. */
export type ImplementReturnTypeMessage = "missingReturnType";

const createRule = ESLintUtils.RuleCreator(() => RULE_DOCS_URL);

/** Whether `type` has the mark of a horsies implementation. A union has it when each member has it. */
function isImplementation(checker: ts.TypeChecker, type: ts.Type, node: ts.Node): boolean {
  const members = type.isUnion() ? type.types : [type];

  return members.every((member) =>
    member.getProperties().some((property) => {
      if (!property.getName().startsWith("__@")) {
        return false;
      }

      const mark = checker.getTypeOfSymbolAtLocation(property, node);

      return mark.isStringLiteral() && IMPLEMENTATION_MARKS.has(mark.value);
    }),
  );
}

/** Whether a signature of `body` is declared with no return type. A value with no call signature is no function body. */
function lacksReturnType(body: ts.Type): boolean {
  return body.getCallSignatures().some((signature) => {
    const declaration = signature.getDeclaration() as ts.SignatureDeclaration | undefined;

    return declaration !== undefined && declaration.type === undefined;
  });
}

/** The rule `implement-return-type`. */
export const implementReturnType: TSESLint.RuleModule<ImplementReturnTypeMessage, []> = createRule<[], ImplementReturnTypeMessage>({
  name: "implement-return-type",
  meta: {
    type: "problem",
    docs: {
      description: "Require a written return type on the body that `implement` gives to a definition",
    },
    messages: {
      missingReturnType:
        "Write the return type of this body (for example `Promise<TaskResult<O, E>>` or `Promise<WorkflowResult<O, E>>`). Without it, a new declared error is reported on the `implement` line, not on the `return` that has it.",
    },
    schema: [],
  },
  defaultOptions: [],
  create(context) {
    const services = ESLintUtils.getParserServices(context);
    const checker = services.program.getTypeChecker();

    return {
      CallExpression(call: TSESTree.CallExpression): void {
        const body = call.arguments[1];

        if (call.arguments.length !== 2 || body === undefined || body.type === AST_NODE_TYPES.SpreadElement) {
          return;
        }

        const node = services.esTreeNodeToTSNodeMap.get(call);

        if (!isImplementation(checker, services.getTypeAtLocation(call), node)) {
          return;
        }

        if (lacksReturnType(services.getTypeAtLocation(body))) {
          context.report({ node: body, messageId: "missingReturnType" });
        }
      },
    };
  },
});
