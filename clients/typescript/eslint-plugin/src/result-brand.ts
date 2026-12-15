// The brand of the horsies `Result` type, read from the type checker.
//
// horsies marks each member of its `Result` union (`Ok`, `Err`) with an optional property whose key is a
// `unique symbol` and whose type is the text literal `"horsies.Result"` (`horsies/src/wire/result.ts`). This module
// reads that structure. It does not read the name of a type, of a method or of an import, so it finds the brand in
// every copy of horsies that a project installs.

import ts from "typescript";

/**
 * The type of the brand property: equal to the brand of `horsies/src/wire/result.ts`. The tests lint the client's
 * own `Result` type, so a change of the brand in the client fails them.
 */
const RESULT_BRAND = "horsies.Result";

/**
 * The horsies `Result` that a value holds:
 * - `result`: the value is a `Result`, a union with a `Result` member, or an array or tuple whose element type is
 *   one of these (`Result[]`, `[Result, Result]`, `PromiseSettledResult<Result>[]`), to the depth
 *   `MAX_COLLECTION_DEPTH`. A settled member counts through its fulfilled shape; the rule never reads its `value`.
 * - `promisedResult`: the value is a `Promise` (or another thenable) whose awaited value is a `Result`.
 * - `noResult`: neither.
 */
export type HeldResult = "result" | "promisedResult" | "noResult";

/** The key of `property` is a `unique symbol` and its type, without `undefined`, is the brand literal. Pure. */
function isBrandProperty(checker: ts.TypeChecker, property: ts.Symbol): boolean {
  const declaration = property.valueDeclaration;

  if (declaration === undefined) {
    return false;
  }

  const name = ts.getNameOfDeclaration(declaration);

  if (name === undefined || !ts.isComputedPropertyName(name)) {
    return false;
  }

  const keyType = checker.getTypeAtLocation(name.expression);

  if ((keyType.flags & ts.TypeFlags.UniqueESSymbol) === 0) {
    return false;
  }

  const valueType = checker.getNonNullableType(checker.getTypeOfSymbol(property));

  return valueType.isStringLiteral() && valueType.value === RESULT_BRAND;
}

/** The deepest nesting of arrays and tuples that the rule reads for a `Result` (`Result[][]` is depth 2). */
const MAX_COLLECTION_DEPTH = 3;

/** The text literal of the `kind` property on a horsies v9 `Ok<T>`. */
const V9_OK_KIND = "OK";

/** The text literals of `kind` on horsies v9 configuration problem results. */
const V9_CONFIG_PROBLEM_KINDS = new Set(["INVALID_CONFIG", "LIVE_CHECK_PROBLEMS"]);

/** Whether a property has boolean literal type `expected`. Pure. */
function hasBooleanLiteralProperty(checker: ts.TypeChecker, type: ts.Type, name: string, expected: boolean): boolean {
  const symbol = type.getProperty(name);

  if (symbol === undefined) {
    return false;
  }

  const propType = checker.getTypeOfSymbol(symbol);

  return (propType.flags & ts.TypeFlags.BooleanLiteral) !== 0 && checker.typeToString(propType) === String(expected);
}

/** Whether `type` matches the structural shape of horsies v9 `Ok<T>`: `{ ok: true; kind: "OK"; value: T }`. Pure. */
function isV9OkType(checker: ts.TypeChecker, type: ts.Type): boolean {
  if (!hasBooleanLiteralProperty(checker, type, "ok", true)) {
    return false;
  }

  const kindSymbol = type.getProperty("kind");
  const valueSymbol = type.getProperty("value");

  if (kindSymbol === undefined || valueSymbol === undefined) {
    return false;
  }

  const kindType = checker.getTypeOfSymbol(kindSymbol);

  return kindType.isStringLiteral() && kindType.value === V9_OK_KIND;
}

/** Whether `type` matches the structural shape of a horsies v9 `Refusal` member. Pure. */
function isV9RefusalType(checker: ts.TypeChecker, type: ts.Type): boolean {
  if (!hasBooleanLiteralProperty(checker, type, "ok", false)) {
    return false;
  }

  const kindSymbol = type.getProperty("kind");
  const codeSymbol = type.getProperty("code");
  const retrySymbol = type.getProperty("retry");
  const subjectSymbol = type.getProperty("subject");
  const detailSymbol = type.getProperty("detail");

  if (
    kindSymbol === undefined ||
    codeSymbol === undefined ||
    retrySymbol === undefined ||
    subjectSymbol === undefined ||
    detailSymbol === undefined
  ) {
    return false;
  }

  const kindType = checker.getTypeOfSymbol(kindSymbol);

  return kindType.isStringLiteral();
}

/** Whether `type` matches the structural shape of horsies v9 `InvalidConfig` / `LiveCheckProblems`. Pure. */
function isV9ConfigProblemType(checker: ts.TypeChecker, type: ts.Type): boolean {
  if (!hasBooleanLiteralProperty(checker, type, "ok", false)) {
    return false;
  }

  const kindSymbol = type.getProperty("kind");
  const problemsSymbol = type.getProperty("problems");

  if (kindSymbol === undefined || problemsSymbol === undefined) {
    return false;
  }

  const kindType = checker.getTypeOfSymbol(kindSymbol);

  return kindType.isStringLiteral() && V9_CONFIG_PROBLEM_KINDS.has(kindType.value);
}

/** The type has the brand property or a horsies v9 result marker. Pure. */
function hasBrandProperty(checker: ts.TypeChecker, type: ts.Type): boolean {
  return (
    checker.getPropertiesOfType(type).some((property) => isBrandProperty(checker, property)) ||
    isV9OkType(checker, type) ||
    isV9RefusalType(checker, type) ||
    isV9ConfigProblemType(checker, type)
  );
}

/** The text type of the `status` property that marks a fulfilled member of `Promise.allSettled`. */
const FULFILLED_STATUS = "fulfilled";

/**
 * The type of the `value` property of a fulfilled settled member (`{ status: "fulfilled"; value: T }`), the shape of
 * `PromiseFulfilledResult<T>`, or none. The rule reads the shape, not a name. Pure.
 */
function fulfilledValueType(checker: ts.TypeChecker, type: ts.Type): ts.Type | undefined {
  const status = type.getProperty("status");
  const value = type.getProperty("value");

  if (status === undefined || value === undefined) {
    return undefined;
  }

  const statusType = checker.getTypeOfSymbol(status);

  return statusType.isStringLiteral() && statusType.value === FULFILLED_STATUS ? checker.getTypeOfSymbol(value) : undefined;
}

/** The element types of an array or a tuple type, or none for any other type. Pure. */
function elementTypesOf(checker: ts.TypeChecker, type: ts.Type): readonly ts.Type[] {
  if (!checker.isArrayType(type) && !checker.isTupleType(type)) {
    return [];
  }

  // SAFETY: the checker builds an array type and a tuple type as a `TypeReference`, and `isArrayType` / `isTupleType` returned true.
  return checker.getTypeArguments(type as ts.TypeReference);
}

/** `type` is a fulfilled settled member whose value carries the brand (`PromiseSettledResult<Result>`). Pure. */
function settledCarriesBrand(checker: ts.TypeChecker, type: ts.Type, depth: number): boolean {
  const value = fulfilledValueType(checker, type);

  return value !== undefined && depth < MAX_COLLECTION_DEPTH && carriesBrand(checker, value, depth + 1);
}

/** A member of `type` (the type itself, or a member of its union) has the brand property, or is a collection of such. Pure. */
function carriesBrand(checker: ts.TypeChecker, type: ts.Type, depth: number = 0): boolean {
  const members = type.isUnion() ? type.types : [type];

  return members.some(
    (member) =>
      hasBrandProperty(checker, member) ||
      settledCarriesBrand(checker, member, depth) ||
      (depth < MAX_COLLECTION_DEPTH && elementTypesOf(checker, member).some((element) => carriesBrand(checker, element, depth + 1))),
  );
}

/** The horsies `Result` that a value of `type` holds. Pure. */
export function heldResultOf(checker: ts.TypeChecker, type: ts.Type): HeldResult {
  if (carriesBrand(checker, type)) {
    return "result";
  }

  const awaited = checker.getAwaitedType(type);

  if (awaited !== undefined && awaited !== type && carriesBrand(checker, awaited)) {
    return "promisedResult";
  }

  return "noResult";
}
