// The values of a send in a transaction that the caller owns: the command id, the `Queued` answer of the call, and the
// answers of a command (`CommandResult`). The core defines each catalog once (`core/src/core/task/send_in.rs`); the
// names here are its names.

import type { TaskId } from "../contract/ids.ts";
import type { TaskHandle } from "../read/handle.ts";
import type { CallerTransaction } from "../caller/caller.ts";

/** Type-only key of the answer types of a command id. It does not exist at run time. */
export declare const commandTypes: unique symbol;

/** The applied and refused answer types of a command. */
export type CommandTypes<A, R> = { readonly applied: A; readonly refused: R };

/**
 * The id of one command: a UUIDv7, minted at the call. For a task send it is also the id of the task that the command
 * creates. `text` is the canonical UUID text; `app.parseCommandId(task, text)` gives the typed id of a stored text. `A`
 * and `R` are the applied and refused answers of the command's kind, for the type checker only. Only the package makes
 * a command id (`app.sendIn`, `app.parseCommandId`): a plain object with `text` is not one.
 */
export interface CommandId<A, R> {
  /** The canonical UUID text: lower-case, hyphenated. */
  readonly text: string;
  /** The canonical UUID text. */
  toString(): string;
  readonly [commandTypes]: CommandTypes<A, R>;
}

/** The answer of a call in the caller's transaction: the command is recorded and not refused. */
export interface Queued<A, R> {
  readonly commandId: CommandId<A, R>;
}

/** The send created the task. Its handle reads the task. */
export interface TaskEnqueued<O, E extends string> {
  readonly kind: "taskEnqueued";
  readonly handle: TaskHandle<O, E>;
}

/** The idempotency key holds the first task of the key, with the same command; the send created no task. */
export interface TaskKeyReplayed<O, E extends string> {
  readonly kind: "taskKeyReplayed";
  readonly handle: TaskHandle<O, E>;
}

/** The applied answer of a task send. */
export type TaskSendApplied<O, E extends string> = TaskEnqueued<O, E> | TaskKeyReplayed<O, E>;

/** The idempotency key holds the task `holderTaskId` with another command. The send created no task. */
export interface TaskKeyConflict {
  readonly kind: "taskKeyConflict";
  readonly holderTaskId: TaskId;
}

/**
 * The database has no retention class `classKey` in the snapshot of the statement. The send wrote nothing, so the same
 * command can be sent in a new transaction once the class is registered.
 */
export interface TaskRetentionClassNotRegistered {
  readonly kind: "taskRetentionClassNotRegistered";
  readonly classKey: string;
}

/** The refused answer of a task send. */
export type TaskSendRefused = TaskKeyConflict | TaskRetentionClassNotRegistered;

/** The command was applied. */
export interface CommandApplied<A> {
  readonly kind: "commandApplied";
  readonly answer: A;
}

/** The command was refused; it wrote nothing but its answer. */
export interface CommandRefused<R> {
  readonly kind: "commandRefused";
  readonly refusal: R;
}

/**
 * The command is committed and not yet applied. Only a command recorded in a database apart from the horsies database
 * has this state; a send whose statement ran in the horsies database never has it.
 */
export interface CommandPending {
  readonly kind: "commandPending";
}

/**
 * No record of the command: its transaction has not committed, it rolled back, the command wrote nothing (a retention
 * class that is not registered), or its answer is past its retention.
 */
export interface CommandNotRecorded {
  readonly kind: "commandNotRecorded";
}

/** The answer of one command. */
export type CommandResult<A, R> = CommandApplied<A> | CommandRefused<R> | CommandPending | CommandNotRecorded;

/**
 * A transaction that the caller owns, on the app database `database`: the name of an `appDatabases` entry of the app.
 * The call runs one statement in it and never commits, rolls back, or changes a setting of it.
 */
export interface AppTransaction {
  readonly transaction: CallerTransaction;
  readonly database: string;
}
