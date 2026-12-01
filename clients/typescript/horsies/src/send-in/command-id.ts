// The command id of a command of the `_in` family: the canonical text of a UUIDv7 (the core's `CommandId`), with the
// kind of its command, so `app.commandResult` reads the answer of that kind:
// - a task send, with the read form of the task's contract, so the answer gives a typed handle of the task. Only
//   `taskSendCommandId` (a send) and `parseTaskSendCommandId` (`app.parseCommandId`) make one;
// - a rerun. Only `rerunCommandId` (a rerun) and `parseRerunCommandId` (`app.parseRerunCommandId`) make one.
// The two kinds are distinct types (`CommandId<TaskSendApplied, TaskSendRefused>`, `RerunCommandId`), so a typed
// caller cannot pass one where the other is due; a value that this module did not make is a defect: `TypeError`.

import { isUuidText } from "../codec/values.ts";
import type { ReadForm } from "../read/handle.ts";
import { err, ok, type Result } from "../wire/result.ts";
import type { RerunApplied, RerunRefused } from "../rerun/types.ts";
import type { CommandId, TaskSendApplied, TaskSendRefused } from "./types.ts";

/** Why a text is not a command id. Names the rule, never the text (the core's `CommandIdInvalid`). */
export type CommandIdInvalid =
  /** The text does not read as a UUID. */
  | { readonly kind: "notAUuid" }
  /** The text reads as a UUID, and it is not the canonical text: lower-case, hyphenated, 36 characters. */
  | { readonly kind: "notCanonical" }
  /** The UUID is not of version 7. */
  | { readonly kind: "notVersion7"; readonly version: number };

/**
 * The other forms of a UUID text that the core's reader takes (`Uuid::try_parse`): simple, braced, URN, in either
 * case.
 */
const OTHER_UUID_FORM = /^(?:urn:uuid:)?\{?[0-9a-f]{8}-?[0-9a-f]{4}-?[0-9a-f]{4}-?[0-9a-f]{4}-?[0-9a-f]{12}\}?$/iu;

/** The position of the version digit in the canonical UUID text. */
const VERSION_DIGIT_POSITION = 14;

/** The version of a command id: a UUIDv7. */
const COMMAND_ID_VERSION = 7;

/** The radix of the version digit. */
const HEX_RADIX = 16;

/** The kind of the command of an id: a task send with the read form of its task, or a rerun. */
export type CommandKind = { readonly kind: "taskSend"; readonly readForm: ReadForm } | { readonly kind: "rerun" };

/**
 * The command id of a command of `kind`. The type-only brand of `CommandId` is not a member at run time, so the class
 * gives the rest of the interface, and `commandIdOf` types it.
 */
class MadeCommandId {
  readonly text: string;
  readonly #kind: CommandKind;

  constructor(text: string, kind: CommandKind) {
    this.text = text;
    this.#kind = kind;
    Object.freeze(this);
  }

  toString(): string {
    return this.text;
  }

  /** The kind of the command of `id`, or none for a value that this module did not make. */
  static kindOf(id: object): CommandKind | undefined {
    return #kind in id ? id.#kind : undefined;
  }
}

/** The typed command id of `text`, a command of `kind`. Pure. */
function commandIdOf<A, R>(text: string, kind: CommandKind): CommandId<A, R> {
  // SAFETY: `commandTypes` is a type-only key, and this module is the one maker of command ids; the class gives `text`
  // and `toString`, and the answer types are the type parameters of the caller, which names the command's kind.
  return new MadeCommandId(text, kind) as unknown as CommandId<A, R>;
}

/** The command id of a send whose task id the core minted as a UUIDv7. Pure. */
export function taskSendCommandId<O, E extends string>(
  text: string,
  readForm: ReadForm,
): CommandId<TaskSendApplied<O, E>, TaskSendRefused> {
  return commandIdOf(text, Object.freeze({ kind: "taskSend", readForm }));
}

/** The command id of a refused send of a task of `readForm`: it is never applied. Pure. */
export function refusedCommandId(text: string, readForm: ReadForm): CommandId<never, TaskSendRefused> {
  return commandIdOf(text, Object.freeze({ kind: "taskSend", readForm }));
}

/** The kind of every rerun command id. */
const RERUN_KIND: CommandKind = Object.freeze({ kind: "rerun" });

/** The command id of a rerun, the id of its new task, which the core minted as a UUIDv7. Pure. */
export function rerunCommandId(text: string): CommandId<RerunApplied, RerunRefused> {
  return commandIdOf(text, RERUN_KIND);
}

/** The command id of a refused rerun: it is never applied. Pure. */
export function refusedRerunCommandId(text: string): CommandId<never, RerunRefused> {
  return commandIdOf(text, RERUN_KIND);
}

/** `text` when it is the canonical text of a UUIDv7, or why it is not a command id. Pure. */
function commandIdText(text: string): Result<string, CommandIdInvalid> {
  if (!isUuidText(text)) {
    return err(Object.freeze({ kind: OTHER_UUID_FORM.test(text) ? "notCanonical" : "notAUuid" }));
  }

  const version = Number.parseInt(text.charAt(VERSION_DIGIT_POSITION), HEX_RADIX);

  return version === COMMAND_ID_VERSION ? ok(text) : err(Object.freeze({ kind: "notVersion7", version }));
}

/** The typed command id of a stored `text` for a task of `readForm`, or why the text is not one. Pure. */
export function parseTaskSendCommandId<O, E extends string>(
  text: string,
  readForm: ReadForm,
): Result<CommandId<TaskSendApplied<O, E>, TaskSendRefused>, CommandIdInvalid> {
  const checked = commandIdText(text);

  return checked.ok ? ok(taskSendCommandId<O, E>(checked.value, readForm)) : checked;
}

/** The typed command id of a stored `text` of a rerun, or why the text is not one. Pure. */
export function parseRerunCommandId(text: string): Result<CommandId<RerunApplied, RerunRefused>, CommandIdInvalid> {
  const checked = commandIdText(text);

  return checked.ok ? ok(rerunCommandId(checked.value)) : checked;
}

/**
 * The kind of the command of `id`. A value that no call and no parse of this package made is a defect of the caller's
 * code (the type takes only such values): `TypeError`.
 */
export function commandKindOf(id: object): CommandKind {
  const kind = MadeCommandId.kindOf(id);

  if (kind === undefined) {
    throw new TypeError(
      "commandResult: the command id is not made by app.sendIn, app.rerunTaskIn, app.parseCommandId or app.parseRerunCommandId",
    );
  }

  return kind;
}
