// The client of `app.withGiveUpAfter`: the client of the app, with the bound in the metadata of each app call.

import { HorsiesDefect } from "../defect.ts";
import type { NativeCoreClient } from "./bridge.ts";
import { DurationNotWholeMicroseconds, wholeMicrosOrRefusal } from "./units.ts";
import type { Duration } from "./units.ts";

/** One past the longest bound that the core holds: it counts the bound in microseconds, in 64 bits. */
const GIVE_UP_MICROSECONDS_LIMIT = 2 ** 64;

/** The client behind each client of this module. A second bound replaces the first. */
const unbounded = new WeakMap<NativeCoreClient, NativeCoreClient>();

/** `bound` in whole microseconds. A negative bound, a bound with a part below a microsecond, and a bound above what the
 * core holds are defects: the call has no refusal for them. */
function giveUpMicros(bound: Duration): number {
  const micros = wholeMicrosOrRefusal(bound, "giveUpAfter");

  if (micros instanceof DurationNotWholeMicroseconds) {
    throw new HorsiesDefect("app.withGiveUpAfter", micros.message);
  }

  if (micros < 0 || micros >= GIVE_UP_MICROSECONDS_LIMIT) {
    throw new HorsiesDefect("app.withGiveUpAfter", `giveUpAfter of ${micros} microseconds is not from 0 to 18446744073709551615`);
  }

  return micros;
}

/** `meta`, the text of a JSON object with members, with the member `give_up_after` added. Pure. */
export function withGiveUpMember(meta: Uint8Array, micros: number): Uint8Array {
  const member = new TextEncoder().encode(`,"give_up_after":${BigInt(micros)}}`);
  const bounded = new Uint8Array(meta.length - 1 + member.length);

  bounded.set(meta.subarray(0, meta.length - 1));
  bounded.set(member, meta.length - 1);

  return bounded;
}

/** `client` with `bound` as the `giveUpAfter` of its app calls. It opens nothing: the connections are those of `client`. */
export function boundedClient(client: NativeCoreClient, bound: Duration): NativeCoreClient {
  const micros = giveUpMicros(bound);
  const inner = unbounded.get(client) ?? client;
  const runWire: NativeCoreClient["runWire"] = (meta, values) => inner.runWire(withGiveUpMember(meta, micros), values);
  const bounded = new Proxy(inner, {
    get(target, property) {
      if (property === "runWire") {
        return runWire;
      }

      const member: unknown = Reflect.get(target, property);

      // A method of the native client takes the client itself as `this`.
      return typeof member === "function" ? member.bind(target) : member;
    },
  });

  unbounded.set(bounded, inner);

  return bounded;
}
