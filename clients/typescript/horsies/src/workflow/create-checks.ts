// The checks of the app's graph workflow builder list at `Horsies.create`. They are TypeScript code, so they run on
// every thread, and they need no addon: each list entry, its parameters, its check cases rule, and one build with all
// spec checks for a builder with no parameters.

import { HorsiesErrorCode } from "../_catalog/error_codes.ts";
import type { QueueSetup } from "../config/queues.ts";
import { refusal, type HorsiesError } from "../app/refusal.ts";
import { thrownFacts } from "../native/call/thrown-facts.ts";
import type { ContractLookup } from "../send/send.ts";
import { runBuild } from "./builder.ts";
import { checkBuild } from "./checks.ts";
import { builderRecord } from "./define.ts";
import { unreachable } from "../wire/unreachable.ts";
import type { SpecFinding } from "./findings.ts";
import { type ListedBuilder, listedBuilderOf, type WorkflowRegistry, workflowRegistry } from "./registry.ts";

/** What the create checks read: the builder list, and the app's checked tasks and queues. */
export type BuildersAtCreate = {
  readonly builders: readonly object[];
  readonly tasks: ContractLookup;
  readonly queues: QueueSetup;
};

/** The registry of every builder that passed its own checks, and every refusal in list order. */
export type BuildersChecked = { readonly registry: WorkflowRegistry; readonly refusals: readonly HorsiesError[] };

/** The name of the list in `Horsies.create`, the first part of every place in a refusal of the list. */
const BUILDER_LIST_MEMBER = "graphWorkflowBuilders";

/**
 * The place of a listed builder in a refusal: `graphWorkflowBuilders[1] nightly`; only `graphWorkflowBuilders[1]`
 * when the name breaks a name rule, so a refusal never carries a name that is too long or not well-formed. Pure.
 */
export function builderPath(index: number, name: string): string {
  const check = nameCheck(name);

  switch (check.kind) {
    case "valid":
      return `${BUILDER_LIST_MEMBER}[${index}] ${name}`;
    case "empty":
    case "loneSurrogate":
    case "tooLong":
      return `${BUILDER_LIST_MEMBER}[${index}]`;
    default:
      return unreachable(check, "builderPath");
  }
}

/** A spec finding as a refusal under the place `path`. Pure. */
export function findingRefusal(path: string, found: SpecFinding): HorsiesError {
  return refusal(found.code, `${path} ${found.place}`, found.detail, found.help);
}

/**
 * The create checks of the builder list, in list order: the builder name (`HRS-001` empty, `HRS-033` not storable,
 * `HRS-017` used by an earlier entry), the parameters (`HRS-105`), the check cases rule (`HRS-027`), and for a builder
 * with no parameters one build with every spec check. Effects: the builds of the builders with no parameters.
 */
export function checkBuildersAtCreate(input: BuildersAtCreate): BuildersChecked {
  const listed: { readonly index: number; readonly entry: ListedBuilder }[] = [];
  const refusals: HorsiesError[] = [];
  const names = new Map<string, object>();

  input.builders.forEach((builder, index) => {
    const record = builderRecord(builder);
    const path = builderPath(index, record.name);
    const own = recordRefusals(path, builder, names);
    const entry = listedBuilderOf(builder);

    if (!entry.ok) {
      own.push(
        ...entry.error.map((refused) =>
          refusal(
            HorsiesErrorCode.TASK_STRICT_SIGNATURE_VIOLATION,
            path,
            `${paramsContractPlace(refused.path)}: ${refused.detail} [${refused.rule}]`,
            [],
          ),
        ),
      );
    }

    refusals.push(...own);

    if (entry.ok && own.length === 0) {
      listed.push({ index, entry: entry.value });
    }
  });

  const registry = workflowRegistry(
    listed.map((item) => item.entry),
    input.tasks,
    input.queues,
  );

  for (const { index, entry } of listed) {
    if (entry.record.paramNames.length === 0) {
      refusals.push(...buildRefusals(builderPath(index, entry.record.name), entry, registry));
    }
  }

  return { registry, refusals };
}

/**
 * The place of a refusal of the parameters contract in the builder's terms: the contract's `input` is the builder's
 * `parameters`, and its `output` is the builder's `outputType` (`outputType.total`). Pure.
 */
function paramsContractPlace(path: string): string {
  if (isMemberPath(path, "input")) {
    return `parameters${path.slice("input".length)}`;
  }

  return isMemberPath(path, "output") ? `outputType${path.slice("output".length)}` : path;
}

/** Whether `path` is `member` or a path inside it (`member.total`, `member[0]`). Pure. */
function isMemberPath(path: string, member: string): boolean {
  return path === member || path.startsWith(`${member}.`) || path.startsWith(`${member}[`);
}

/**
 * The most characters (code points) of a builder name: the core stores it in `horsies_runs.name` and in
 * `horsies_runs.definition_key`, both `varchar(255)`.
 */
export const MAX_BUILDER_NAME_CHARS = 255;

/** How a builder name meets the text rules of the core's stored columns. */
type StoredTextCheck =
  | { readonly kind: "valid" }
  | { readonly kind: "empty" }
  | { readonly kind: "loneSurrogate" }
  | { readonly kind: "tooLong"; readonly chars: number; readonly maxChars: number };

/** A name that is not empty but that the core cannot store. */
type UnstorableText = Extract<StoredTextCheck, { readonly kind: "loneSurrogate" | "tooLong" }>;

/** The first text rule that `text` breaks, or `valid`: not blank, well-formed, at most `maxChars` code points. Pure. */
function storedTextCheck(text: string, maxChars: number): StoredTextCheck {
  if (text.trim() === "") {
    return { kind: "empty" };
  }

  if (!text.isWellFormed()) {
    return { kind: "loneSurrogate" };
  }

  // A text of at most maxChars UTF-16 units has at most that many code points.
  const chars = text.length <= maxChars ? text.length : [...text].length;

  return chars <= maxChars ? { kind: "valid" } : { kind: "tooLong", chars, maxChars };
}

/** `HRS-033` for a builder name that the core cannot store. The refusal does not carry the name. Pure. */
function unstorableNameRefusal(path: string, check: UnstorableText): HorsiesError {
  switch (check.kind) {
    case "loneSurrogate":
      return refusal(HorsiesErrorCode.WORKFLOW_INVALID_DEFINITION_CONFIG, path, "the builder name holds a lone surrogate", [
        "give the builder name as well-formed UTF-16: each surrogate in a pair",
      ]);
    case "tooLong":
      return refusal(
        HorsiesErrorCode.WORKFLOW_INVALID_DEFINITION_CONFIG,
        path,
        `the builder name has ${String(check.chars)} characters; the most is ${String(check.maxChars)}`,
        [],
      );
    default:
      return unreachable(check, "unstorableNameRefusal");
  }
}

/** The text check of a builder name. Pure. */
function nameCheck(name: string): StoredTextCheck {
  return storedTextCheck(name, MAX_BUILDER_NAME_CHARS);
}

/**
 * The refusals of a builder name: an empty name is `HRS-001`; a name with a lone surrogate (the spec data text cannot
 * carry it) or with more than `MAX_BUILDER_NAME_CHARS` characters (the stored column cannot hold it) is `HRS-033`; a
 * valid name that an earlier entry has is `HRS-017`. Records a valid new name in `names`.
 */
function nameRefusals(path: string, builder: object, name: string, names: Map<string, object>): readonly HorsiesError[] {
  const check = nameCheck(name);

  switch (check.kind) {
    case "valid":
      return uniqueNameRefusals(path, builder, name, names);
    case "empty":
      return [refusal(HorsiesErrorCode.WORKFLOW_NO_NAME, path, "a builder name must not be empty", [])];
    case "loneSurrogate":
    case "tooLong":
      return [unstorableNameRefusal(path, check)];
    default:
      return unreachable(check, "nameRefusals");
  }
}

/**
 * `HRS-017` for a builder name that an earlier entry has (another builder, or the same builder listed twice): a child
 * graph node and a stored run find their builder by the name. Else records the name. Effects: writes `names`.
 */
function uniqueNameRefusals(path: string, builder: object, name: string, names: Map<string, object>): readonly HorsiesError[] {
  const first = names.get(name);

  if (first === undefined) {
    names.set(name, builder);

    return [];
  }

  const detail = first === builder ? "the builder is listed twice" : `another builder has the name "${name}"`;

  return [refusal(HorsiesErrorCode.WORKFLOW_DUPLICATE_DEFINITION_KEY, path, detail, ["give each builder its own name"])];
}

/** The refusals of a record: the name, its uniqueness, the check cases rule. Effects: writes `names`. */
function recordRefusals(path: string, builder: object, names: Map<string, object>): HorsiesError[] {
  const record = builderRecord(builder);
  const refusals: HorsiesError[] = [...nameRefusals(path, builder, record.name, names)];

  if (record.paramNames.length > 0 && record.checkCases.length === 0) {
    refusals.push(
      refusal(HorsiesErrorCode.WORKFLOW_CHECK_CASES_REQUIRED, path, "a builder with parameters declares check cases", [
        "add checkCases: one inputs value per case that check builds",
      ]),
    );
  }

  return refusals;
}

/** The refusals of one build with no parameters: a throw or a thenable (`HRS-029`), then every spec finding. */
export function buildRefusals(
  path: string,
  entry: ListedBuilder,
  registry: WorkflowRegistry,
  params: object = {},
): readonly HorsiesError[] {
  const run = runBuild(entry.record.build, params);

  switch (run.kind) {
    case "threw": {
      const facts = thrownFacts(run.cause);

      return [
        refusal(HorsiesErrorCode.WORKFLOW_CHECK_BUILDER_EXCEPTION, path, `the build threw ${facts.name}: ${facts.message}`, [
          "a build returns { output } and never throws",
        ]),
      ];
    }

    case "thenable":
      return [
        refusal(HorsiesErrorCode.WORKFLOW_CHECK_BUILDER_EXCEPTION, path, "the build returned a thenable; a build is sync", []),
      ];
    case "returned": {
      const checked = checkBuild(entry.record, run, registry.view);

      return checked.ok ? [] : checked.error.map((found) => findingRefusal(path, found));
    }

    default: {
      const unexpected: never = run;

      throw new TypeError(`buildRefusals: a run outside its type: ${String(unexpected)}`);
    }
  }
}
