// The rule `only-defects-thrown`: a `throw` of library code throws one class, `PerennialDefect` (or a class that
// extends it). A function that can fail returns a result; only a defect throws, and a defect crashes loud with a
// subject and a cause.
//
// A `throw` of any other value is an error, except in a named boundary function. A boundary is an option of the rule:
// a file suffix, the name of the enclosing function or method, and the reason that the function must throw.
//
// The rule needs type information, as `no-dropped-result` does. It reads the type of the thrown value and walks the
// base classes of that type. A thrown value of a type that does not name its class (`unknown` in a `catch`, a
// union) is not a defect: a rethrow belongs in a boundary.

import { AST_NODE_TYPES, ESLintUtils, type TSESLint, type TSESTree } from "@typescript-eslint/utils";
import ts from "typescript";

/** The page that documents the rules of this package. */
const RULE_DOCS_URL = "https://github.com/suleymanozkeskin/perennial/tree/main/clients/typescript/eslint-plugin#only-defects-thrown";

/** The most base classes that the rule follows from one thrown type. A longer chain is not a defect class. */
const MAX_CLASS_CHAIN_DEPTH = 32;

/** A function that may throw something other than a defect, and why. */
export interface ThrowBoundary {
  /** The end of the path of the file, with `/` as the separator. */
  readonly file: string;
  /** The name of the enclosing function, method or arrow function variable. */
  readonly function: string;
  /** What the function throws, and why it cannot return it. */
  readonly reason: string;
}

/** The options of the rule. */
export interface OnlyDefectsThrownOptions {
  /** The name of the defect class. A thrown value of this class or of a class that extends it is allowed. */
  readonly defectClass: string;
  readonly boundaries: readonly ThrowBoundary[];
}

/** The ids of the messages that the rule reports. */
export type OnlyDefectsThrownMessage = "notADefect";

const createRule = ESLintUtils.RuleCreator(() => RULE_DOCS_URL);

/** Whether `type` is the class `defectClass` or extends it, within `MAX_CLASS_CHAIN_DEPTH` base classes. */
export function extendsDefectClass(checker: ts.TypeChecker, type: ts.Type, defectClass: string, depth = 0): boolean {
  if (depth > MAX_CLASS_CHAIN_DEPTH) {
    return false;
  }

  if (type.isUnion()) {
    return type.types.every((member) => extendsDefectClass(checker, member, defectClass, depth + 1));
  }

  if (type.symbol?.getName() === defectClass) {
    return true;
  }

  if (!type.isClassOrInterface()) {
    // SAFETY: a type that is not a class or interface is a type reference when it has a `target`; the check below reads it.
    const target = (type as ts.TypeReference).target;

    return target !== undefined && target !== type && extendsDefectClass(checker, target, defectClass, depth + 1);
  }

  return checker.getBaseTypes(type).some((base) => extendsDefectClass(checker, base, defectClass, depth + 1));
}

/** The name of a method or a property key: the text of an identifier, or `#name` for a private one. `undefined` for a
 * computed or literal key, which names no function. */
function keyName(key: TSESTree.Node): string | undefined {
  switch (key.type) {
    case AST_NODE_TYPES.Identifier:
      return key.name;
    case AST_NODE_TYPES.PrivateIdentifier:
      return `#${key.name}`;
    default:
      return undefined;
  }
}

/** The name of the function that holds `node`, or `<module>` for a throw outside every function. The `parent` of the
 * program node is `null`, so the walk ends at `null` as well as at `undefined`. */
function enclosingFunctionName(node: TSESTree.Node): string {
  let current: TSESTree.Node | null | undefined = node.parent;

  while (current !== undefined && current !== null) {
    switch (current.type) {
      case AST_NODE_TYPES.FunctionDeclaration:
        if (current.id !== null) {
          return current.id.name;
        }

        break;
      case AST_NODE_TYPES.FunctionExpression:
      case AST_NODE_TYPES.ArrowFunctionExpression: {
        const holder: TSESTree.Node = current.parent;

        if (
          holder.type === AST_NODE_TYPES.MethodDefinition ||
          holder.type === AST_NODE_TYPES.Property ||
          holder.type === AST_NODE_TYPES.PropertyDefinition
        ) {
          const name = keyName(holder.key);

          if (name !== undefined) {
            return name;
          }
        }

        if (holder.type === AST_NODE_TYPES.VariableDeclarator && holder.id.type === AST_NODE_TYPES.Identifier) {
          return holder.id.name;
        }

        break;
      }

      default:
        break;
    }

    current = current.parent;
  }

  return "<module>";
}

/** The rule `only-defects-thrown`. */
export const onlyDefectsThrown: TSESLint.RuleModule<OnlyDefectsThrownMessage, [OnlyDefectsThrownOptions]> = createRule<[OnlyDefectsThrownOptions], OnlyDefectsThrownMessage>({
  name: "only-defects-thrown",
  meta: {
    type: "problem",
    docs: {
      description: "Refuse a throw of any class but the defect class, outside the named boundary functions",
    },
    messages: {
      notADefect:
        "This throws a value that is not a {{defectClass}} (in `{{function}}`). Return a result for an expected failure, throw a {{defectClass}} with a subject and a cause for a defect, or name this function as a boundary.",
    },
    schema: [
      {
        type: "object",
        properties: {
          defectClass: { type: "string" },
          boundaries: {
            type: "array",
            items: {
              type: "object",
              properties: { file: { type: "string" }, function: { type: "string" }, reason: { type: "string" } },
              required: ["file", "function", "reason"],
              additionalProperties: false,
            },
          },
        },
        required: ["defectClass", "boundaries"],
        additionalProperties: false,
      },
    ],
  },
  defaultOptions: [{ defectClass: "PerennialDefect", boundaries: [] }],
  create(context, [options]) {
    const services = ESLintUtils.getParserServices(context);
    const checker = services.program.getTypeChecker();
    const filePath = context.filename.replaceAll("\\", "/");

    return {
      ThrowStatement(statement: TSESTree.ThrowStatement): void {
        const thrown = services.getTypeAtLocation(statement.argument);

        if (extendsDefectClass(checker, thrown, options.defectClass)) {
          return;
        }

        const holder = enclosingFunctionName(statement);
        const isBoundary = options.boundaries.some((b) => filePath.endsWith(b.file) && b.function === holder);

        if (isBoundary) {
          return;
        }

        context.report({ node: statement, messageId: "notADefect", data: { defectClass: options.defectClass, function: holder } });
      },
    };
  },
});
