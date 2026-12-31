// Who reaches the web UI, and the verdicts that the core asks for one request.

import { PerennialDefect } from "../defect.ts";
import type { NativeWebVerdict } from "./bridge.ts";
import { err, ok } from "./results.ts";
import { brand } from "./types.ts";
import type { AccessRuleFailed, Err, Ok, WebAccess as WebAccessType, WebAccessApi, WebAccessLevel, WebAccessRequest } from "./types.ts";

type Callers =
  | { readonly kind: "CHECKED_BY_RULE"; readonly rule: (request: WebAccessRequest) => Promise<Ok<WebAccessLevel> | Err<AccessRuleFailed>> }
  | { readonly kind: "OPEN_TO_EVERY_CALLER"; readonly hosts: readonly string[] };

/** The callers of each value that `WebAccess` built. */
const CALLERS_OF = new WeakMap<WebAccessType, Callers>();

const accessOf = (callers: Callers): WebAccessType => {
  const access: WebAccessType = Object.freeze({ [brand]: "WebAccess" as const });

  CALLERS_OF.set(access, callers);

  return access;
};

/** Whether `hosts`, from a program that no compiler may have read, is a list of texts. A text alone is none, although it can
 * be spread into its letters. Pure. */
function isListOfTexts(hosts: readonly string[] | undefined): hosts is readonly string[] {
  return Array.isArray(hosts) && hosts.every((host) => String(host) === host);
}

export const WebAccess: WebAccessApi = Object.freeze({
  checkedBy(rule: (request: WebAccessRequest) => Promise<Ok<WebAccessLevel> | Err<AccessRuleFailed>>) {
    if (!(rule instanceof Function)) {
      throw new PerennialDefect("WebAccess.checkedBy", `rule is ${String(rule)}; it is an async function of one WebAccessRequest`);
    }

    return accessOf({ kind: "CHECKED_BY_RULE", rule });
  },
  openToEveryCaller(options: { readonly hosts: readonly string[] }) {
    // A program with no type check can give no options.
    const given: { readonly hosts: readonly string[] } | undefined = options;
    const hosts = given?.hosts;

    if (!isListOfTexts(hosts)) {
      throw new PerennialDefect(
        "WebAccess.openToEveryCaller",
        `hosts is ${JSON.stringify(hosts)}; it is a list of host names, such as ["localhost"]`,
      );
    }

    return accessOf({ kind: "OPEN_TO_EVERY_CALLER", hosts: Object.freeze([...hosts]) });
  },
});

/** The callers that `access` names. Defect: a value that `WebAccess` did not build, such as none in a program with no type
 * check. */
export function webCallersOf(access: WebAccessType): Callers {
  const callers = CALLERS_OF.get(access);

  if (callers === undefined) {
    throw new PerennialDefect("ops.webUi", "access: expected WebAccess.checkedBy(rule) or WebAccess.openToEveryCaller({ hosts })");
  }

  return callers;
}

/** The hosts that the web UI serves. `null`: every host, because a rule decides about each request. Pure. */
export function servedHostsOf(callers: Callers): readonly string[] | null {
  switch (callers.kind) {
    case "CHECKED_BY_RULE":
      return null;
    case "OPEN_TO_EVERY_CALLER":
      return callers.hosts;
  }
}

const LEVELS: ReadonlyMap<unknown, WebAccessLevel> = new Map(
  (["NO_ACCESS", "VIEW", "VIEW_AND_COMMAND"] as const).map((level) => [level, level]),
);

/** What the caller of `request` may do, or the failure of the rule. An error that the rule throws is a defect of the app and
 * goes to the server. Defect: an answer that is neither `ok` with a `WebAccessLevel` nor `err` with a cause. */
async function levelOf(callers: Callers, request: WebAccessRequest): Promise<Ok<WebAccessLevel> | Err<AccessRuleFailed>> {
  switch (callers.kind) {
    case "OPEN_TO_EVERY_CALLER":
      return ok("VIEW_AND_COMMAND");
    case "CHECKED_BY_RULE": {
      const answer = await callers.rule(request);
      // A program with no type check can answer another value.
      const given: Ok<WebAccessLevel> | Err<AccessRuleFailed> | undefined | null = answer;

      if (given?.kind === "OK" && LEVELS.has(given.value)) {
        return given;
      }

      if (given?.kind === "ERR") {
        const failure: unknown = given.error;

        if (failure !== null && typeof failure === "object" && "cause" in failure && typeof failure.cause === "string") {
          return err({ cause: failure.cause });
        }
      }

      throw new PerennialDefect(
        "ops.webUi",
        `the rule of WebAccess.checkedBy answered ${JSON.stringify(answer)}; it answers ok(level) or err({ cause })`,
      );
    }
  }
}

export interface WebVerdicts {
  readonly view: NativeWebVerdict;
  readonly act: NativeWebVerdict;
}

/** The verdicts for a request of a route that needs `need`, from a caller of the level `level`. A command needs the level
 * and a web UI that allows commands. Defect: a need that this client does not know. Pure. */
export function webVerdictsOf(need: string, level: WebAccessLevel, allowCommands: boolean): WebVerdicts {
  const view = level === "NO_ACCESS" ? "REFUSED" : "ALLOWED";

  switch (need) {
    case "PUBLIC":
      return { view: "NOT_ASKED", act: "NOT_ASKED" };
    case "VIEW":
      return { view, act: "NOT_ASKED" };
    case "VIEW_REPORT_ACT":
    case "VIEW_AND_ACT":
      if (view === "REFUSED") {
        return { view, act: "NOT_ASKED" };
      }

      return { view, act: allowCommands && level === "VIEW_AND_COMMAND" ? "ALLOWED" : "REFUSED" };
    default:
      throw new PerennialDefect("webUi.handle", `core fact unknown: a route needs the access ${JSON.stringify(need)}`);
  }
}

/** The verdicts for `request` on a route that needs `need`, or the failure of the rule. The rule is not asked for a public
 * route. */
export async function askVerdicts(
  callers: Callers,
  need: string,
  allowCommands: boolean,
  request: WebAccessRequest,
): Promise<Ok<WebVerdicts> | Err<AccessRuleFailed>> {
  const level = need === "PUBLIC" ? ok<WebAccessLevel>("NO_ACCESS") : await levelOf(callers, request);

  return level.kind === "OK" ? ok(webVerdictsOf(need, level.value, allowCommands)) : level;
}

/** `headers` with each name in lower case. Names that differ only in case are one name, and its values are joined as HTTP
 * joins them: a cookie with `; `, another one with `, `. So a request with two hosts names no host that a web UI serves. */
export function headersByLowerName(headers: ReadonlyMap<string, string>): ReadonlyMap<string, string> {
  const found = new Map<string, string>();

  for (const [name, value] of headers) {
    const lower = name.toLowerCase();
    const before = found.get(lower);

    found.set(lower, before === undefined ? value : `${before}${lower === "cookie" ? "; " : ", "}${value}`);
  }

  return found;
}
