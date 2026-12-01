// A test file that `teardown.test.ts` runs in its own `node --test` process: one test whose body fails while it holds
// a connected socket (as a suite holds its row session), and whose end has a step that throws before the step
// that closes the socket. The process must exit by itself: `node --test` keeps a process with an open socket alive.

import { mkdtempSync, rmSync } from "node:fs";
import { createServer, connect, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";

import { runTeardown, runThenEnd } from "../support/teardown.ts";

/** A connected client socket to a local server on a socket file; the server is closed when the client is. */
async function connectedSocket(): Promise<Socket> {
  const folder = mkdtempSync(join(tmpdir(), "horsies-ts-teardown-"));
  const path = join(folder, "server.sock");

  const server = createServer((peer) => {
    peer.on("close", () => {
      server.close();
      rmSync(folder, { recursive: true, force: true });
    });
  });

  await new Promise<void>((resolve) => server.listen(path, resolve));

  const socket = connect(path);

  await new Promise<void>((resolve) => socket.once("connect", resolve));

  return socket;
}

test("a failed body, then an end step that throws before the socket closes", async () => {
  const socket = await connectedSocket();

  await runThenEnd(
    "fixture",
    async () => {
      throw new Error("the body fails");
    },
    async () =>
      runTeardown([
        {
          subject: "stop the worker",
          run: async () => {
            throw new Error("the stop throws");
          },
        },
        {
          subject: "close the row session",
          run: async () => {
            socket.destroy();
          },
        },
      ]),
  );
});
