// A local OTLP/HTTP trace collector for live-worker tests. It answers every POST with 200, keeps the bodies, and reads
// the spans of the protobuf by hand (field numbers of `opentelemetry.proto.trace.v1`).

import { createServer } from "node:http";
import type { Server } from "node:http";
import type { AddressInfo } from "node:net";

/** The facts of one span event that the tests look at. */
export interface SpanEventFacts {
  readonly name: string;
  readonly attributes: ReadonlyMap<string, string | number>;
}

/** The facts of one span that the tests look at. */
export interface SpanFacts {
  readonly traceId: string;
  readonly spanId: string;
  readonly parentSpanId: string;
  readonly name: string;
  readonly attributes: ReadonlyMap<string, string | number>;
  readonly events: readonly SpanEventFacts[];
  /** The status code of the span: 0 unset, 1 ok, 2 error. */
  readonly statusCode: number;
}

interface ProtoField {
  readonly number: number;
  readonly wire: number;
  readonly bytes: Buffer;
  readonly varint: number;
}

function readVarint(data: Buffer, from: number): { readonly value: number; readonly next: number } {
  let shift = 0;
  let value = 0;
  let at = from;

  for (;;) {
    const byte = data[at];

    if (byte === undefined) {
      throw new Error("a varint ends past the end of the message");
    }

    at += 1;
    value += (byte & 0x7f) * 2 ** shift;

    if ((byte & 0x80) === 0) {
      return { value, next: at };
    }

    shift += 7;
  }
}

function readFields(data: Buffer): readonly ProtoField[] {
  const fields: ProtoField[] = [];
  let at = 0;

  while (at < data.length) {
    const key = readVarint(data, at);

    at = key.next;

    const number = Math.floor(key.value / 8);
    const wire = key.value % 8;

    if (wire === 0) {
      const read = readVarint(data, at);

      fields.push({ number, wire, bytes: Buffer.alloc(0), varint: read.value });
      at = read.next;
    } else if (wire === 2) {
      const length = readVarint(data, at);

      at = length.next;
      fields.push({ number, wire, bytes: data.subarray(at, at + length.value), varint: 0 });
      at += length.value;
    } else if (wire === 1) {
      fields.push({ number, wire, bytes: data.subarray(at, at + 8), varint: 0 });
      at += 8;
    } else if (wire === 5) {
      fields.push({ number, wire, bytes: data.subarray(at, at + 4), varint: 0 });
      at += 4;
    } else {
      throw new Error(`the protobuf has the wire type ${wire}`);
    }
  }

  return fields;
}

function attributeOf(entry: Buffer): readonly [string, string | number] {
  let key = "";
  let value: string | number = "";

  for (const field of readFields(entry)) {
    if (field.number === 1) {
      key = field.bytes.toString("utf8");
    } else if (field.number === 2) {
      for (const inner of readFields(field.bytes)) {
        if (inner.number === 1) {
          value = inner.bytes.toString("utf8");
        } else if (inner.number === 3) {
          value = inner.varint;
        }
      }
    }
  }

  return [key, value];
}

function eventOf(data: Buffer): SpanEventFacts {
  let name = "";
  const attributes = new Map<string, string | number>();

  for (const field of readFields(data)) {
    if (field.number === 2) {
      name = field.bytes.toString("utf8");
    } else if (field.number === 3) {
      const [key, value] = attributeOf(field.bytes);

      attributes.set(key, value);
    }
  }

  return { name, attributes };
}

function spanOf(data: Buffer): SpanFacts {
  let traceId = "";
  let spanId = "";
  let parentSpanId = "";
  let name = "";
  let statusCode = 0;
  const attributes = new Map<string, string | number>();
  const events: SpanEventFacts[] = [];

  for (const field of readFields(data)) {
    if (field.number === 1) {
      traceId = field.bytes.toString("hex");
    } else if (field.number === 2) {
      spanId = field.bytes.toString("hex");
    } else if (field.number === 4) {
      parentSpanId = field.bytes.toString("hex");
    } else if (field.number === 5) {
      name = field.bytes.toString("utf8");
    } else if (field.number === 9) {
      const [key, value] = attributeOf(field.bytes);

      attributes.set(key, value);
    } else if (field.number === 11) {
      events.push(eventOf(field.bytes));
    } else if (field.number === 15) {
      for (const inner of readFields(field.bytes)) {
        if (inner.number === 3) {
          statusCode = inner.varint;
        }
      }
    }
  }

  return { traceId, spanId, parentSpanId, name, attributes, events, statusCode };
}

/** The spans of one `ExportTraceServiceRequest` body: resource spans (1), scope spans (2), spans (2). */
export function spansOf(body: Buffer): readonly SpanFacts[] {
  const spans: SpanFacts[] = [];

  for (const resource of readFields(body)) {
    if (resource.number !== 1) {
      continue;
    }

    for (const scope of readFields(resource.bytes)) {
      if (scope.number !== 2) {
        continue;
      }

      for (const span of readFields(scope.bytes)) {
        if (span.number === 2) {
          spans.push(spanOf(span.bytes));
        }
      }
    }
  }

  return spans;
}

export interface SpanCollector {
  readonly server: Server;
  readonly endpoint: string;
  /** The spans received so far. */
  readonly spans: () => readonly SpanFacts[];
  readonly bodyCount: () => number;
}

export function startSpanCollector(): Promise<SpanCollector> {
  const bodies: Buffer[] = [];

  const server = createServer((request, response) => {
    const chunks: Buffer[] = [];

    request.on("data", (chunk: Buffer) => chunks.push(chunk));
    request.on("end", () => {
      bodies.push(Buffer.concat(chunks));
      response.writeHead(200, { "Content-Type": "application/x-protobuf", "Content-Length": "0" });
      response.end();
    });
  });

  return new Promise((resolve) => {
    server.listen(0, "127.0.0.1", () => {
      const { port } = server.address() as AddressInfo;

      resolve({
        server,
        endpoint: `http://127.0.0.1:${port}/v1/traces`,
        spans: () => bodies.flatMap((body) => spansOf(body)),
        bodyCount: () => bodies.length,
      });
    });
  });
}

const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

/** How long a second span for the same attempt would need to come after the first. */
const LATE_SPAN_WAIT_MS = 3_000;

/**
 * The spans of each task name, once every name has one and a late second span of an attempt had time to arrive.
 * Fails when a name has no span within `waitMs`.
 */
export async function spansOfEach(
  collector: SpanCollector,
  taskNames: readonly string[],
  waitMs = 20_000,
): Promise<ReadonlyMap<string, readonly SpanFacts[]>> {
  const deadline = Date.now() + waitMs;

  for (;;) {
    const seen = new Set(collector.spans().map((span) => span.attributes.get("perennial.task.name")));

    if (taskNames.every((name) => seen.has(name))) {
      break;
    }

    if (Date.now() >= deadline) {
      throw new Error(
        `no span for ${taskNames.filter((name) => !seen.has(name)).join(", ")}: ${collector.bodyCount()} POST bodies, ` +
          `spans=${JSON.stringify(collector.spans().map((span) => [span.name, [...span.attributes]]))}`,
      );
    }

    await sleep(200);
  }

  await sleep(LATE_SPAN_WAIT_MS);

  const spans = collector.spans();

  return new Map(taskNames.map((name) => [name, spans.filter((span) => span.attributes.get("perennial.task.name") === name)]));
}
