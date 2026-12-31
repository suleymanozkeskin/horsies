// Who reaches the web UI, and the verdicts that the core asks for one request.

import { PerennialDefect } from "../defect.ts";
import type { NativeWebVerdict } from "./bridge.ts";
import { brand } from "./types.ts";
import type { WebAccess as WebAccessType, WebAccessApi, WebAccessLevel, WebAccessRequest } from "./types.ts";

type Callers =
  | { readonly kind: "CHECKED_BY_RULE"; readonly rule: (request: WebAccessRequest) => Promise<WebAccessLevel> }
  | { readonly kind: "OPEN_TO_EVERY_CALLER"; readonly hosts: readonly string[] };

interface WebAccessInternal extends WebAccessType {
  readonly _callers: Callers;
}

const accessOf = (callers: Callers): WebAccessType => {
  const access: WebAccessInternal = { [brand]: "WebAccess", _callers: Object.freeze(callers) };

  return Object.freeze(access);
};

export const WebAccess: WebAccessApi = Object.freeze({
  checkedBy: (rule: (request: WebAccessRequest) => Promise<WebAccessLevel>) => accessOf({ kind: "CHECKED_BY_RULE", rule }),
  openToEveryCaller: (options: { readonly hosts: readonly string[] }) =>
    accessOf({ kind: "OPEN_TO_EVERY_CALLER", hosts: Object.freeze([...options.hosts]) }),
});

/** Whether `value` was built by `WebAccess`. Pure. */
function isBuiltWebAccess(value: WebAccessType | undefined): value is WebAccessInternal {
  return typeof value === "object" && value !== null && "_callers" in value;
}

/** The callers that `access` names. Defect: a value that `WebAccess` did not build, such as none in a program with no type
 * check. */
export function webCallersOf(access: WebAccessType | undefined): Callers {
  if (!isBuiltWebAccess(access)) {
    throw new PerennialDefect("ops.webUi", "access: expected WebAccess.checkedBy(rule) or WebAccess.openToEveryCaller({ hosts })");
  }

  return access._callers;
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

const LEVELS: Readonly<Record<WebAccessLevel, true>> = { NO_ACCESS: true, VIEW: true, VIEW_AND_COMMAND: true };

/** What the caller of `request` may do. An error of the rule goes to the server. Defect: an answer that is no
 * `WebAccessLevel`. */
async function levelOf(callers: Callers, request: WebAccessRequest): Promise<WebAccessLevel> {
  switch (callers.kind) {
    case "OPEN_TO_EVERY_CALLER":
      return "VIEW_AND_COMMAND";
    case "CHECKED_BY_RULE": {
      const level: unknown = await callers.rule(request);

      if (typeof level !== "string" || !Object.hasOwn(LEVELS, level)) {
        throw new PerennialDefect("ops.webUi", `the rule of WebAccess.checkedBy answered ${String(level)}, which is no WebAccessLevel`);
      }

      // SAFETY: `level` is a key of `LEVELS`, whose keys are exactly the levels.
      return level as WebAccessLevel;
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

/** The verdicts for `request` on a route that needs `need`. The rule is not asked for a public route. */
export async function askVerdicts(
  callers: Callers,
  need: string,
  allowCommands: boolean,
  request: WebAccessRequest,
): Promise<WebVerdicts> {
  const level = need === "PUBLIC" ? "NO_ACCESS" : await levelOf(callers, request);

  return webVerdictsOf(need, level, allowCommands);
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
