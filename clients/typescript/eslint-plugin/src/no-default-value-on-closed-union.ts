// The rule `no-default-value-on-closed-union`: a `switch` over a closed union has no `default` that returns a value.
//
// A closed union is a union of text, number, boolean or enum literals (`"A" | "B"`), or one such literal. The members are
// the closed list. A `default` that returns a value gives a member that is added later the answer of the old ones, and
// nothing fails to compile. The rule refuses the `default` that returns a value. A `default` that ends with
// `const unreachable: never = x; return unreachable;`, that throws, or that returns nothing is allowed: the first two stop a
// new member at compile time or at run time, and `@typescript-eslint/switch-exhaustiveness-check` names the members that
// the `case`s miss.
//
// A switch over a set that the client does not own (the result of `typeof`, a platform name, a JSON value kind) is the
// job of the config: it turns the rule off for the files that read such sets.
//
// The rule needs type information: the parser of typescript-eslint with `parserOptions.projectService` or `project`.

import { AST_NODE_TYPES, ESLintUtils, type TSESLint, type TSESTree } from "@typescript-eslint/utils";
import ts from "typescript";

/** The page that documents the rules of this package. */
const RULE_DOCS_URL = "https://github.com/suleymanozkeskin/perennial/tree/main/clients/typescript/eslint-plugin#no-default-value-on-closed-union";

/** The ids of the messages that the rule reports. */
export type DefaultValueMessage = "defaultReturnsValue";

const createRule = ESLintUtils.RuleCreator(() => RULE_DOCS_URL);

/** The flags of the types that count as members of a closed union. */
const MEMBER_FLAGS: ts.TypeFlags =
  ts.TypeFlags.StringLiteral |
  ts.TypeFlags.NumberLiteral |
  ts.TypeFlags.BooleanLiteral |
  ts.TypeFlags.EnumLiteral |
  ts.TypeFlags.Undefined |
  ts.TypeFlags.Null;

/** True when `type` is one literal member, or a union of literal members only. Pure. */
export function isClosedUnion(type: ts.Type): boolean {
  if (type.isUnion()) {
    return type.types.every((member) => (member.flags & MEMBER_FLAGS) !== 0);
  }

  return (type.flags & MEMBER_FLAGS) !== 0;
}

/** The `return` statements of `statements` that return a value, without those of nested functions. Pure. */
function valueReturns(statements: readonly TSESTree.Node[]): TSESTree.ReturnStatement[] {
  const found: TSESTree.ReturnStatement[] = [];
  const pending: TSESTree.Node[] = [...statements];

  while (pending.length > 0) {
    const node = pending.pop();

    if (node === undefined) {
      continue;
    }

    switch (node.type) {
      case AST_NODE_TYPES.ReturnStatement:
        if (node.argument !== null) {
          found.push(node);
        }

        break;
      case AST_NODE_TYPES.BlockStatement:
        pending.push(...node.body);

        break;
      case AST_NODE_TYPES.IfStatement:
        pending.push(node.consequent);

        if (node.alternate !== null) {
          pending.push(node.alternate);
        }

        break;
      default:
        break;
    }
  }

  return found;
}

/** The rule `no-default-value-on-closed-union`. */
export const noDefaultValueOnClosedUnion: TSESLint.RuleModule<DefaultValueMessage, []> = createRule({
  name: "no-default-value-on-closed-union",
  meta: {
    type: "problem",
    docs: {
      description: "Refuse a default clause that returns a value in a switch over a closed union",
    },
    messages: {
      defaultReturnsValue:
        "This `default` returns a value for a closed union, so a member that is added later gets this answer. Name every member, and end with `const unreachable: never = ...`.",
    },
    schema: [],
  },
  defaultOptions: [],
  create(context) {
    const services = ESLintUtils.getParserServices(context);

    return {
      SwitchStatement(statement: TSESTree.SwitchStatement): void {
        const defaultClause = statement.cases.find((clause) => clause.test === null);

        if (defaultClause === undefined || !isClosedUnion(services.getTypeAtLocation(statement.discriminant))) {
          return;
        }

        for (const returned of valueReturns(defaultClause.consequent)) {
          if (returned.argument === null) {
            continue;
          }

          const returnedType = services.getTypeAtLocation(returned.argument);

          if ((returnedType.flags & ts.TypeFlags.Never) === 0) {
            context.report({ node: returned, messageId: "defaultReturnsValue" });
          }
        }

      },
    };
  },
});
