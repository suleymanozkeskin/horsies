// A TCP proxy in front of PostgreSQL that loses one reply after the server committed (the test side of a lost
// reply: no product code and no fault point in the addon).
//
// The proxy reads the client's messages of the PostgreSQL wire protocol. `dropReplyOfNext(fragment)` arms one fault:
// the next client turn that executes a statement whose SQL text holds `fragment` is sent to the server and runs
// there. The proxy then holds the server's replies of that connection until the server is idle again (`ReadyForQuery`
// with status `I`: the statement committed, or the transaction that holds it committed), drops them and closes both
// sides of the connection. The client never reads the reply.
//
// Scope: a plain TCP server (no TLS: the proxy answers nothing to an SSL request, the server's `N` passes through),
// the extended and the simple query protocols, one armed fault at a time.

import { type AddressInfo, connect, createServer, type Server, type Socket } from "node:net";

/** The server that the proxy forwards to. */
export interface UpstreamServer {
  readonly host: string;
  readonly port: number;
}

/** The proxy of one test. */
export interface ReplyLossProxy {
  /** The port on 127.0.0.1 that the client connects to. */
  readonly port: number;
  /** Arms one fault for the next turn that executes a statement with `fragment` in its SQL text. */
  dropReplyOfNext(fragment: string): void;
  /** The number of replies that the proxy dropped. */
  droppedCount(): number;
  /** Closes the listener and every proxied connection. */
  stop(): Promise<void>;
}

/** The largest message of either side that the proxy buffers, in bytes. A larger length closes the connection. */
const MAX_MESSAGE_BYTES = 16 * 1024 * 1024;

/** The length of a message header on the wire: the type byte and the 32-bit length. */
const HEADER_BYTES = 5;

/** The length of a startup-phase packet header: the 32-bit length and the 32-bit code. */
const STARTUP_HEADER_BYTES = 8;

/** The request codes of the startup phase that the server answers with one raw byte. */
const SSL_REQUEST_CODE = 80_877_103;
const GSS_REQUEST_CODE = 80_877_104;

/** The status byte of `ReadyForQuery` for an idle session. */
const STATUS_IDLE = "I".charCodeAt(0);

type Held = { readonly kind: "none" } | { readonly kind: "matched"; readonly targetReady: number };

/** The state of one proxied connection. */
type ConnectionState = {
  clientBuffer: Buffer;
  serverBuffer: Buffer;
  startupDone: boolean;
  /** Raw one-byte answers that the server still owes to an SSL or GSS request. */
  rawAnswersOwed: number;
  statements: Map<string, string>;
  /** `ReadyForQuery` messages that the client's messages so far make the server send, the startup's one included. */
  readyExpected: number;
  readyReceived: number;
  held: Held;
  heldBytes: Buffer[];
};

function newState(): ConnectionState {
  return {
    clientBuffer: Buffer.alloc(0),
    serverBuffer: Buffer.alloc(0),
    startupDone: false,
    rawAnswersOwed: 0,
    statements: new Map(),
    readyExpected: 1,
    readyReceived: 0,
    held: { kind: "none" },
    heldBytes: [],
  };
}

/** The text up to the next NUL byte from `offset`, and the offset after that byte; `undefined` when there is none. Pure. */
function cstringAt(payload: Buffer, offset: number): { readonly text: string; readonly next: number } | undefined {
  const end = payload.indexOf(0, offset);

  return end < 0 ? undefined : { text: payload.toString("utf8", offset, end), next: end + 1 };
}

/** Starts a proxy on a free port of 127.0.0.1 that forwards to `upstream`. */
export async function startReplyLossProxy(upstream: UpstreamServer): Promise<ReplyLossProxy> {
  const sockets = new Set<Socket>();
  let armedFragment: string | undefined;
  let dropped = 0;

  /** Whether the client message `type` with `payload` executes a statement with the armed fragment; registers its Z count. */
  function executesArmed(state: ConnectionState, type: string, payload: Buffer): boolean {
    switch (type) {
      case "P": {
        const name = cstringAt(payload, 0);
        const sql = name === undefined ? undefined : cstringAt(payload, name.next);

        if (name !== undefined && sql !== undefined) {
          state.statements.set(name.text, sql.text);
        }

        return false;
      }

      case "B": {
        const portal = cstringAt(payload, 0);
        const statement = portal === undefined ? undefined : cstringAt(payload, portal.next);
        const sql = statement === undefined ? undefined : state.statements.get(statement.text);

        return armedFragment !== undefined && sql !== undefined && sql.includes(armedFragment);
      }

      case "Q": {
        const sql = cstringAt(payload, 0);

        return armedFragment !== undefined && sql !== undefined && sql.text.includes(armedFragment);
      }

      default:
        return false;
    }
  }

  /** Reads the whole client messages of `state.clientBuffer`; arms the connection when one matches. */
  function readClientMessages(state: ConnectionState): "ok" | "tooLarge" {
    for (;;) {
      const buffer = state.clientBuffer;

      if (!state.startupDone) {
        if (buffer.length < STARTUP_HEADER_BYTES) {
          return "ok";
        }

        const length = buffer.readUInt32BE(0);
        const code = buffer.readUInt32BE(4);

        if (length > MAX_MESSAGE_BYTES) {
          return "tooLarge";
        }

        if (buffer.length < length) {
          return "ok";
        }

        if (code === SSL_REQUEST_CODE || code === GSS_REQUEST_CODE) {
          state.rawAnswersOwed += 1;
        } else {
          state.startupDone = true;
        }

        state.clientBuffer = buffer.subarray(length);
        continue;
      }

      if (buffer.length < HEADER_BYTES) {
        return "ok";
      }

      const length = buffer.readUInt32BE(1);

      if (length > MAX_MESSAGE_BYTES) {
        return "tooLarge";
      }

      if (buffer.length < 1 + length) {
        return "ok";
      }

      const type = String.fromCharCode(buffer[0] ?? 0);
      const payload = buffer.subarray(HEADER_BYTES, 1 + length);

      if (type === "S" || type === "Q") {
        state.readyExpected += 1;
      }

      if (state.held.kind === "none" && executesArmed(state, type, payload)) {
        armedFragment = undefined;
        // The matched `B` is followed by its `S`; a matched `Q` is its own turn and counted above.
        state.held = { kind: "matched", targetReady: type === "Q" ? state.readyExpected : state.readyExpected + 1 };
      }

      state.clientBuffer = buffer.subarray(1 + length);
    }
  }

  /** Handles the whole server messages of `state.serverBuffer`: forwards them, or holds and drops them after a match. */
  function readServerMessages(state: ConnectionState, client: Socket, server: Socket): "ok" | "tooLarge" {
    for (;;) {
      const buffer = state.serverBuffer;

      if (state.rawAnswersOwed > 0 && buffer.length >= 1) {
        state.rawAnswersOwed -= 1;
        client.write(buffer.subarray(0, 1));
        state.serverBuffer = buffer.subarray(1);
        continue;
      }

      if (buffer.length < HEADER_BYTES) {
        return "ok";
      }

      const length = buffer.readUInt32BE(1);

      if (length > MAX_MESSAGE_BYTES) {
        return "tooLarge";
      }

      if (buffer.length < 1 + length) {
        return "ok";
      }

      const message = buffer.subarray(0, 1 + length);

      state.serverBuffer = buffer.subarray(1 + length);
      state.heldBytes.push(message);

      if (message[0] === "Z".charCodeAt(0)) {
        state.readyReceived += 1;

        if (state.held.kind === "matched" && state.readyReceived >= state.held.targetReady) {
          if (message[HEADER_BYTES] === STATUS_IDLE) {
            state.heldBytes = [];
            dropped += 1;
            client.destroy();
            server.destroy();

            return "ok";
          }
        }
      }

      if (state.held.kind === "none" || message[0] === "Z".charCodeAt(0)) {
        client.write(Buffer.concat(state.heldBytes));
        state.heldBytes = [];
      }
    }
  }

  function serveClient(client: Socket): void {
    const state = newState();
    const server = connect({ host: upstream.host, port: upstream.port });

    sockets.add(client);
    sockets.add(server);

    const closeBoth = (): void => {
      client.destroy();
      server.destroy();
      sockets.delete(client);
      sockets.delete(server);
    };

    client.on("data", (data: Buffer) => {
      state.clientBuffer = Buffer.concat([state.clientBuffer, data]);

      if (readClientMessages(state) === "tooLarge") {
        closeBoth();

        return;
      }

      server.write(data);
    });

    server.on("data", (data: Buffer) => {
      state.serverBuffer = Buffer.concat([state.serverBuffer, data]);

      if (readServerMessages(state, client, server) === "tooLarge") {
        closeBoth();
      }
    });

    client.on("close", closeBoth);
    server.on("close", closeBoth);
    client.on("error", closeBoth);
    server.on("error", closeBoth);
  }

  const listener: Server = createServer(serveClient);

  await new Promise<void>((resolve, reject) => {
    listener.once("error", reject);
    listener.listen(0, "127.0.0.1", () => {
      listener.off("error", reject);
      resolve();
    });
  });

  // SAFETY: a server that listens on a TCP port has an address object with a port.
  const { port } = listener.address() as AddressInfo;

  return {
    port,
    dropReplyOfNext: (fragment: string) => {
      armedFragment = fragment;
    },
    droppedCount: () => dropped,
    stop: async () => {
      for (const socket of sockets) {
        socket.destroy();
      }

      await new Promise<void>((resolve) => {
        listener.close(() => {
          resolve();
        });
      });
    },
  };
}
