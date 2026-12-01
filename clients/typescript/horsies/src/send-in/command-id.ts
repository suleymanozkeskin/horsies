// The command id of a task send: the canonical text of a UUIDv7 (the core's `CommandId`), with the read form of the
// task's contract, so `app.commandResult` gives a typed handle of the task. Only `taskSendCommandId` (a send) and
// `parseTaskSendCommandId` (`app.parseCommandId`) make one.

import { isUuidText } from "../codec/values.ts";
import type { ReadForm } from "../read/handle.ts";
import { err, ok, type Result } from "../wire/result.ts";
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

/**
 * The command id of a task send, with the read form of its task. The type-only brand of `CommandId` is not a member at
 * run time, so the class gives the rest of the interface, and `commandIdOf` types it.
 */
class TaskSendCommandId {
  readonly text: string;
  readonly #readForm: ReadForm;

  constructor(text: string, readForm: ReadForm) {
    this.text = text;
    this.#readForm = readForm;
    Object.freeze(this);
  }

  toString(): string {
    return this.text;
  }

  /** The read form of the task of `id`, or none for a value that this module did not make. */
  static readFormOf(id: object): ReadForm | undefined {
    return #readForm in id ? id.#readForm : undefined;
  }
}

/** The typed command id of `text`, a command of a task of `readForm`. Pure. */
function commandIdOf<A, R>(text: string, readForm: ReadForm): CommandId<A, R> {
  // SAFETY: `commandTypes` is a type-only key, and this module is the one maker of command ids; the class gives `text`
  // and `toString`, and the answer types are the type parameters of the caller, which names the command's kind.
  return new TaskSendCommandId(text, readForm) as unknown as CommandId<A, R>;
}

/** The command id of a send whose task id the core minted as a UUIDv7. Pure. */
export function taskSendCommandId<O, E extends string>(
  text: string,
  readForm: ReadForm,
): CommandId<TaskSendApplied<O, E>, TaskSendRefused> {
  return commandIdOf(text, readForm);
}

/** The command id of a refused send of a task of `readForm`: it is never applied. Pure. */
export function refusedCommandId(text: string, readForm: ReadForm): CommandId<never, TaskSendRefused> {
  return commandIdOf(text, readForm);
}

/** The typed command id of a stored `text` for a task of `readForm`, or why the text is not one. Pure. */
export function parseTaskSendCommandId<O, E extends string>(
  text: string,
  readForm: ReadForm,
): Result<CommandId<TaskSendApplied<O, E>, TaskSendRefused>, CommandIdInvalid> {
  if (!isUuidText(text)) {
    return err(Object.freeze({ kind: OTHER_UUID_FORM.test(text) ? "notCanonical" : "notAUuid" }));
  }

  const version = Number.parseInt(text.charAt(VERSION_DIGIT_POSITION), HEX_RADIX);

  return version === COMMAND_ID_VERSION
    ? ok(taskSendCommandId<O, E>(text, readForm))
    : err(Object.freeze({ kind: "notVersion7", version }));
}

/**
 * The read form of the task of a task-send command id. A value that no send and no `parseCommandId` made is a defect
 * of the caller's code (the type takes only such values): `TypeError`.
 */
export function readFormOfCommand(id: object): ReadForm {
  const readForm = TaskSendCommandId.readFormOf(id);

  if (readForm === undefined) {
    throw new TypeError("commandResult: the command id is not made by app.sendIn or app.parseCommandId");
  }

  return readForm;
}
