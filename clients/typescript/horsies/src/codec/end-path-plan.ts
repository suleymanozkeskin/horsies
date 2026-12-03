// The plan of the end path of a result: where the sliced walker goes on by itself, and where it gives a value whole
// to the library codec and reads it back.
//
// The position of a kind (an exhaustive match, so a new kind fails the build here):
// - `plainLeaf`: `null`, `boolean`, `int`, `string`. Written by the walker (a long string in chunks). The read-back of
//   such a value cannot refuse and cannot change the text, so there is none.
// - `walked`: `nullable`, `array`, `record`, and an `object` with no defaulted member. The walker goes through the
//   container in slices; each position below is decided by its own kind.
// - `unit`: every other kind. One call of the writer writes the value, then its text is read back: parsed, decoded in
//   the worker form and in the stored form, written again, and compared. An `object` with a defaulted member is a
//   unit: the worker form of its decode runs the default function.
//
// `readBackOf` says whether a whole kind has a read-back anywhere: it is `skipped` exactly when no position below the
// kind is a unit. Only identity kinds skip.

import type { ArrayKind, Kind, NullableKind, ObjectKind, RecordKind } from "../wire/kinds.ts";
import { unreachable } from "../wire/unreachable.ts";

/** How the walker handles a value of a kind. */
export type EndPathPosition = "plainLeaf" | "walked" | "unit";

/** Whether the end path reads a kind back. */
export type ReadBackRule = "skipped" | "kept";

/** A kind with the way the walker handles it; the walked kinds carry their own node type. */
export type Classified =
  | { readonly position: "plainLeaf"; readonly kind: Kind }
  | { readonly position: "unit"; readonly kind: Kind }
  | { readonly position: "nullable"; readonly kind: NullableKind }
  | { readonly position: "array"; readonly kind: ArrayKind }
  | { readonly position: "record"; readonly kind: RecordKind }
  | { readonly position: "object"; readonly kind: ObjectKind };

/** How the walker handles `kind`. The one place that decides it. Pure. */
export function classify(kind: Kind): Classified {
  switch (kind.node) {
    case "null":
    case "boolean":
    case "int":
    case "string":
      return { position: "plainLeaf", kind };
    case "nullable":
      return { position: "nullable", kind };
    case "array":
      return { position: "array", kind };
    case "record":
      return { position: "record", kind };
    case "object":
      return kind.members.some((member) => member.presence.mode === "defaulted")
        ? { position: "unit", kind }
        : { position: "object", kind };
    case "bigint":
    case "float":
    case "uuid":
    case "decimal":
    case "instant":
    case "offsetDateTime":
    case "plainDateTime":
    case "plainDate":
    case "plainTime":
    case "literal":
    case "union":
    case "taggedUnion":
    case "tuple":
    case "json":
    case "taskOutcome":
    case "conversion":
    case "checked":
    case "lazy":
      return { position: "unit", kind };
    default:
      return unreachable(kind, "classify");
  }
}

/** The position of `kind`: a plain leaf, a walked container, or a unit. Pure. */
export function positionOf(kind: Kind): EndPathPosition {
  const classified = classify(kind);

  switch (classified.position) {
    case "plainLeaf":
      return "plainLeaf";
    case "unit":
      return "unit";
    case "nullable":
    case "array":
    case "record":
    case "object":
      return "walked";
    default:
      return unreachable(classified, "positionOf");
  }
}

const RULES = new WeakMap<Kind, ReadBackRule>();

/** The read-back rule of `kind`: `skipped` for an identity kind, `kept` for every kind with a unit below it. Pure. */
export function readBackOf(kind: Kind): ReadBackRule {
  const known = RULES.get(kind);

  if (known !== undefined) {
    return known;
  }

  const rule = ruleOf(classify(kind));

  RULES.set(kind, rule);

  return rule;
}

function ruleOf(classified: Classified): ReadBackRule {
  switch (classified.position) {
    case "plainLeaf":
      return "skipped";
    case "unit":
      return "kept";
    case "nullable":
      return readBackOf(classified.kind.inner);
    case "array":
      return readBackOf(classified.kind.item);
    case "record":
      return readBackOf(classified.kind.value);
    case "object":
      return classified.kind.members.every((member) => readBackOf(member.kind) === "skipped") ? "skipped" : "kept";
    default:
      return unreachable(classified, "ruleOf");
  }
}
