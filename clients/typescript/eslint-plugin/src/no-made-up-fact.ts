// The rule `no-made-up-fact`: a literal that stands in for a value that the core did not give is an error.
//
// The rule refuses, in the files that the config names (the modules that decode answers of the core):
// - `x ?? <literal>` and `x || <literal>`;
// - `x === undefined ? <literal> : y`, `x == null ? <literal> : y`, `x !== undefined ? y : <literal>` (and the `!=` and
//   `=== null` forms);
// - `typeof x === "string" ? x : <literal>` (a `typeof` test of a value, with the `!==` form): a helper that reads a field
//   and falls back to a literal when the type is not the expected one;
// - `return new Date(<literals>)`: the epoch as the answer of a function.
//
// A literal is a text, a number, a bigint, a boolean, a template text without placeholders, an empty array, an empty
// object, a negative number, and `new Date(<literals>)`. The values `null` and `undefined` are no literal: a rule about
// a missing value is not broken by naming a missing value.
//
// A fact that the core always gives is a defect when it is missing. A fact that may be absent has its own variant. Neither
// is a literal. A site that stays names its text and its reason in the option `allowed`: a documented default of the API
// is no made-up fact. The reason is part of the entry, and a text that matches no site is reported, so the list only
// shrinks.
//
// A spread of a conditional that has an empty object (`...(x !== null ? { key: x } : {})`) is the way to write an optional
// property, and the rule does not report it.
//
// The rule reads the syntax only. It needs no type information.

import { AST_NODE_TYPES, ESLintUtils, type TSESLint, type TSESTree } from "@typescript-eslint/utils";

/** The page that documents the rules of this package. */
const RULE_DOCS_URL = "https://github.com/suleymanozkeskin/perennial/tree/main/clients/typescript/eslint-plugin#no-made-up-fact";

/** The shortest reason that an allowed entry may give, in characters. A reason is a sentence, not a tag. */
const MIN_REASON_LENGTH = 20;

/** The ids of the messages that the rule reports. */
export type MadeUpFactMessage = "madeUpFact" | "staleAllowedEntry" | "shortReason";

/** One site that stays: the source text of the expression with each run of white space as one space, and why it stays. */
export interface AllowedMadeUpFact {
  readonly text: string;
  readonly reason: string;
}

/** The options of the rule: the sites of this file that stay. */
export interface MadeUpFactOptions {
  readonly allowed?: readonly AllowedMadeUpFact[];
}

const createRule = ESLintUtils.RuleCreator(() => RULE_DOCS_URL);

/** True when `node` is a literal that can replace a missing value. Pure. */
export function isLiteralFact(node: TSESTree.Node): boolean {
  switch (node.type) {
    case AST_NODE_TYPES.Literal:
      return node.value !== null;
    case AST_NODE_TYPES.TemplateLiteral:
      return node.expressions.length === 0;
    case AST_NODE_TYPES.ArrayExpression:
      return node.elements.length === 0;
    case AST_NODE_TYPES.ObjectExpression:
      return node.properties.length === 0;
    case AST_NODE_TYPES.UnaryExpression:
      return node.operator === "-" && node.argument.type === AST_NODE_TYPES.Literal;
    case AST_NODE_TYPES.NewExpression:
      return node.callee.type === AST_NODE_TYPES.Identifier && node.callee.name === "Date" && node.arguments.every(isLiteralFact);
    default:
      return false;
  }
}

/** True when `node` is `undefined` or `null`. Pure. */
function isMissingValue(node: TSESTree.Node): boolean {
  return (node.type === AST_NODE_TYPES.Identifier && node.name === "undefined") || (node.type === AST_NODE_TYPES.Literal && node.value === null);
}

/** True when one side of `test` is `typeof <expression>`. Pure. */
function isTypeofTest(test: TSESTree.BinaryExpression): boolean {
  return [test.left, test.right].some((side) => side.type === AST_NODE_TYPES.UnaryExpression && side.operator === "typeof");
}

/** What `typeof x === "T"` asks: `present` for a type name, `missing` for `"undefined"`; the `!==` forms invert. Pure. */
function askedByTypeof(test: TSESTree.BinaryExpression): "missing" | "present" | "other" {
  const named = [test.left, test.right].find((side) => side.type === AST_NODE_TYPES.Literal && (side.raw.startsWith('"') || side.raw.startsWith("'")));
  const equal = test.operator === "===" || test.operator === "==";
  const unequal = test.operator === "!==" || test.operator === "!=";

  if (named === undefined || !(equal || unequal)) {
    return "other";
  }

  const isUndefinedName = named.type === AST_NODE_TYPES.Literal && named.value === "undefined";
  const namesPresence = equal !== isUndefinedName;

  return namesPresence ? "present" : "missing";
}

/**
 * What a chain of tests asks. In `a !== undefined && b > 0 ? x : <literal>` the literal is taken when one test of the `&&`
 * chain fails, so the chain asks `present` when any of its tests asks `present`. In `a === undefined || b ? <literal> : x`
 * the literal is taken when one test of the `||` chain holds, so the chain asks `missing` when any of its tests asks
 * `missing`. Any other chain (`??`, or tests that ask nothing about presence) asks `other`. Pure.
 */
function askedByLogicalChain(test: TSESTree.LogicalExpression): "missing" | "present" | "other" {
  const wanted = test.operator === "&&" ? "present" : test.operator === "||" ? "missing" : "other";

  if (wanted === "other") {
    return "other";
  }

  const asks = (operand: TSESTree.Expression): "missing" | "present" | "other" => askedPresence(operand);

  return asks(test.left) === wanted || asks(test.right) === wanted ? wanted : "other";
}

/** What a conditional test asks: whether a value is missing (`missing`), is there (`present`), or something else. Pure. */
function askedPresence(test: TSESTree.Expression): "missing" | "present" | "other" {
  if (test.type === AST_NODE_TYPES.LogicalExpression) {
    return askedByLogicalChain(test);
  }

  if (test.type !== AST_NODE_TYPES.BinaryExpression) {
    return "other";
  }

  if (isTypeofTest(test)) {
    return askedByTypeof(test);
  }

  const comparesMissing = isMissingValue(test.right) || isMissingValue(test.left);

  if (!comparesMissing) {
    return "other";
  }

  switch (test.operator) {
    case "===":
    case "==":
      return "missing";
    case "!==":
    case "!=":
      return "present";
    default:
      return "other";
  }
}

/** The literal that a conditional puts in the place of a missing value, or `undefined` when it has none. Pure. */
function literalOfMissingBranch(node: TSESTree.ConditionalExpression): TSESTree.Node | undefined {
  const asked = askedPresence(node.test);

  switch (asked) {
    case "missing":
      return isLiteralFact(node.consequent) ? node.consequent : undefined;
    case "present":
      return isLiteralFact(node.alternate) ? node.alternate : undefined;
    case "other":
      return undefined;
  }
}

/**
 * True for `...(x !== null ? { key: x } : {})`: the empty object of a spread leaves the property out, so it makes up no
 * value. This is the way to write an optional property. Pure.
 */
function isOptionalPropertySpread(node: TSESTree.ConditionalExpression, literal: TSESTree.Node): boolean {
  return node.parent.type === AST_NODE_TYPES.SpreadElement && literal.type === AST_NODE_TYPES.ObjectExpression;
}

/** The rule `no-made-up-fact`. */
export const noMadeUpFact: TSESLint.RuleModule<MadeUpFactMessage, [MadeUpFactOptions]> = createRule<[MadeUpFactOptions], MadeUpFactMessage>({
  name: "no-made-up-fact",
  meta: {
    type: "problem",
    docs: {
      description: "Refuse a literal that stands in for a value that the core did not give",
    },
    messages: {
      madeUpFact:
        "A literal stands in for a missing value. A fact that the core always gives is a defect when it is missing; a fact that may be absent has its own variant.",
      staleAllowedEntry: "The allowed entry {{text}} matches no site of this file. Remove it.",
      shortReason: "The allowed entry {{text}} needs a reason of at least {{minimum}} characters.",
    },
    schema: [
      {
        type: "object",
        properties: {
          allowed: {
            type: "array",
            items: {
              type: "object",
              properties: { text: { type: "string" }, reason: { type: "string" } },
              required: ["text", "reason"],
              additionalProperties: false,
            },
          },
        },
        additionalProperties: false,
      },
    ],
  },
  defaultOptions: [{}],
  create(context, [options]) {
    const allowed = options.allowed ?? [];
    const usedTexts = new Set<string>();
    const sourceCode = context.sourceCode;

    function reportUnlessAllowed(site: TSESTree.Node): void {
      const text = sourceCode.getText(site).replace(/\s+/g, " ");
      const entry = allowed.find((candidate) => candidate.text === text);

      if (entry !== undefined) {
        usedTexts.add(entry.text);

        return;
      }

      context.report({ node: site, messageId: "madeUpFact" });
    }

    return {
      LogicalExpression(node: TSESTree.LogicalExpression): void {
        if ((node.operator === "??" || node.operator === "||") && isLiteralFact(node.right)) {
          reportUnlessAllowed(node);
        }
      },
      NewExpression(node: TSESTree.NewExpression): void {
        if (node.parent.type === AST_NODE_TYPES.ReturnStatement && isLiteralFact(node)) {
          reportUnlessAllowed(node);
        }
      },
      ConditionalExpression(node: TSESTree.ConditionalExpression): void {
        const literal = literalOfMissingBranch(node);

        if (literal === undefined || isOptionalPropertySpread(node, literal)) {
          return;
        }

        reportUnlessAllowed(node);
      },
      "Program:exit"(program: TSESTree.Program): void {
        for (const entry of allowed) {
          if (entry.reason.length < MIN_REASON_LENGTH) {
            context.report({ node: program, messageId: "shortReason", data: { text: entry.text, minimum: String(MIN_REASON_LENGTH) } });
          }

          if (!usedTexts.has(entry.text)) {
            context.report({ node: program, messageId: "staleAllowedEntry", data: { text: entry.text } });
          }
        }
      },
    };
  },
});
