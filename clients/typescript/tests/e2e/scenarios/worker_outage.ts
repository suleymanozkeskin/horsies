// A database outage of one worker, while every other client keeps its connections.
//
// `DatabaseOutage` (`helpers_i.ts`) is the outage of the whole database: no worker is left to recover another one. Here
// the worker under test reaches the database through a TCP forwarder of the scenario, and the scenario cuts the forwarder.
//
// The forwarder can also watch for one call of a SQL function that the worker sends alone, and begin the outage with the
// answer to it: the call is committed, and the worker cannot know it.

import assert from "node:assert/strict";
import { connect, createServer, type Server, type Socket } from "node:net";

const FORWARDER_HOST = "127.0.0.1";
const POSTGRES_PORT = 5432;
/** The port of a PostgreSQL URL that names none (the libpq default). */

/** The message of PostgreSQL that a call which gives one row is complete (type, length, text). It is not committed yet. */
const CALL_COMPLETE = Buffer.from("C\x00\x00\x00\x0dSELECT 1\x00", "latin1");

/** The next message of PostgreSQL after a statement that was sent alone: its transaction is committed, and none is open.
 * After a statement inside a transaction the last byte is `T`. */
const READY_WITH_NO_TRANSACTION = Buffer.from("Z\x00\x00\x00\x05I", "latin1");

/** What the worker gets of the answer to a watched commit. `LOST`: the outage begins with the answer, before the worker
 * gets it. */
export type CommitAnswer = "FORWARDED" | "LOST";

/** The next call of the SQL function `function` that the worker sends alone, so that the call commits by itself. */
export class WatchedCommit {
  readonly function: string;
  readonly answer: CommitAnswer;
  /** True once the database answered: the transaction is committed, and each later read sees what it wrote. */
  isAnswered = false;

  constructor(sqlFunction: string, answer: CommitAnswer) {
    this.function = sqlFunction;
    this.answer = answer;
  }
}

/** Finds texts one after the other in a stream that arrives in pieces. */
class TextsInOrder {
  private readonly missing: Buffer[];
  private unread: Buffer = Buffer.alloc(0);

  constructor(texts: readonly Buffer[]) {
    this.missing = [...texts];
  }

  /** Read the next piece of the stream; true once every text was found. */
  allFoundWith(piece: Buffer): boolean {
    if (this.missing.length === 0) {
      return true;
    }

    this.unread = Buffer.concat([this.unread, piece]);

    for (let wanted = this.missing[0]; wanted !== undefined; wanted = this.missing[0]) {
      const at = this.unread.indexOf(wanted);

      if (at < 0) {
        // The next piece may complete a text that begins at the end of this one.
        this.unread = this.unread.subarray(Math.max(0, this.unread.length - wanted.length));

        return false;
      }

      this.unread = this.unread.subarray(at + wanted.length);
      this.missing.shift();
    }

    return true;
  }
}

/** One connection of the worker that watches for `commit`: the call of the function, then the two messages that end it. */
class WatchingConnection {
  readonly commit: WatchedCommit;
  private readonly requests: TextsInOrder;
  private readonly answers = new TextsInOrder([CALL_COMPLETE, READY_WITH_NO_TRANSACTION]);
  private isCalled = false;

  constructor(commit: WatchedCommit) {
    this.commit = commit;
    this.requests = new TextsInOrder([Buffer.from(`perennial.${commit.function}(`)]);
  }

  noteRequest(piece: Buffer): void {
    this.isCalled = this.requests.allFoundWith(piece);
  }

  /** True for the piece of the database that says that the call is committed. */
  isAnsweredWith(piece: Buffer): boolean {
    return this.isCalled && this.answers.allFoundWith(piece);
  }
}

interface ForwarderState {
  isCut: boolean;
  watched: WatchedCommit | undefined;
}

/** Forwards each connection to `url` to the database, until `begin`; from then to `end` it ends every connection and each
 * new one at once. Only the worker that the scenario starts with `url` uses it. The forwarder keeps its port during the
 * outage. `await using` closes it at the end of its block. */
export class WorkerOutage {
  /** The database URL for the worker under test. */
  readonly url: string;
  private readonly server: Server;
  private readonly open: Set<Socket>;
  private readonly state: ForwarderState;

  private constructor(url: string, server: Server, open: Set<Socket>, state: ForwarderState) {
    this.url = url;
    this.server = server;
    this.open = open;
    this.state = state;
  }

  static async create(databaseUrl: string): Promise<WorkerOutage> {
    const database = new URL(databaseUrl);
    const port = database.port.length === 0 ? POSTGRES_PORT : Number(database.port);
    const open = new Set<Socket>();
    const state: ForwarderState = { isCut: false, watched: undefined };

    const server = createServer((fromWorker) => {
      if (state.isCut) {
        fromWorker.destroy();

        return;
      }

      const toDatabase = connect(port, database.hostname);

      for (const [socket, peer] of [[fromWorker, toDatabase], [toDatabase, fromWorker]] as const) {
        open.add(socket);
        socket.on("error", () => peer.destroy());
        socket.on("close", () => {
          open.delete(socket);
          peer.destroy();
        });
      }

      // What a connection that starts now watches for; `undefined`: no watch is open.
      const watched = state.watched;
      const watching = watched === undefined || watched.isAnswered ? undefined : new WatchingConnection(watched);

      if (watching === undefined) {
        fromWorker.pipe(toDatabase);
        toDatabase.pipe(fromWorker);

        return;
      }

      fromWorker.on("data", (piece: Buffer) => {
        watching.noteRequest(piece);
        toDatabase.write(piece);
      });
      fromWorker.on("end", () => toDatabase.end());
      toDatabase.on("data", (piece: Buffer) => {
        if (watching.isAnsweredWith(piece)) {
          watching.commit.isAnswered = true;

          if (watching.commit.answer === "LOST") {
            state.isCut = true;

            for (const socket of open) {
              socket.destroy();
            }

            return;
          }
        }

        fromWorker.write(piece);
      });
      toDatabase.on("end", () => fromWorker.end());
    });

    await new Promise<void>((resolve, reject) => {
      server.once("error", reject);
      server.listen(0, FORWARDER_HOST, resolve);
    });
    const address = server.address();

    assert.ok(address !== null && typeof address === "object", `the forwarder has no port: ${JSON.stringify(address)}`);
    database.hostname = FORWARDER_HOST;
    database.port = String(address.port);

    return new WorkerOutage(database.toString(), server, open, state);
  }

  /** End every connection of the worker and refuse new ones. */
  begin(): void {
    this.state.isCut = true;

    for (const socket of this.open) {
      socket.destroy();
    }
  }

  /** Forward new connections again. */
  end(): void {
    this.state.isCut = false;
  }

  /** Watch for the next committed call of the SQL function `sqlFunction` by the worker; it replaces an open watch.
   * Only a connection that starts after this call watches: a connection sends the text of a statement once, at its first
   * use, so an older one may never send it again. */
  watchCommit(sqlFunction: string, answer: CommitAnswer): WatchedCommit {
    const commit = new WatchedCommit(sqlFunction, answer);

    this.state.watched = commit;

    return commit;
  }

  /** End every connection and stop the forwarder. */
  async [Symbol.asyncDispose](): Promise<void> {
    this.begin();
    await new Promise<void>((resolve) => {
      this.server.close(() => {
        resolve();
      });
    });
  }
}
