// Preload plugin for executing unmodified frozen v10 programs (`spec/programs/**`)
// without modifying any file under `spec/`. Injects in-memory stand-ins for the
// outside-service `clients.ts` modules declared by each program.

import { readFileSync } from "node:fs";
import path from "node:path";

import { plugin } from "bun";

/** The entry of the client under test: the programs import `perennial-engine`, which resolves here. */
const CLIENT_ENTRY = path.resolve(import.meta.dirname, "../../perennial/src/index.ts");
const CLIENT_SETS = path.resolve(import.meta.dirname, "../../perennial/src/sets.ts");

const DEFAULT_ADMIN_URL = "postgresql://postgres@127.0.0.1:55433/postgres";

export interface SpecProgramState {
  readonly settings: Map<string, string>;
  readonly printed: string[];
  readonly emails: unknown[];
  readonly metrics: unknown[];
  readonly ledgerSummaries: unknown[];
  reportMode: "GENERATED" | "SOURCE_UNAVAILABLE";
  inventoryMode: "RESERVED" | "OUT_OF_STOCK";
  shippingMode: "SHIPPED" | "CARRIER_REJECTED";
  stripeDeclined: boolean;
  readonly releasedReservations: string[];
  readonly refundedPayments: string[];
}

export function createInitialSpecState(): SpecProgramState {
  const adminUrl = process.env["PERENNIAL_TEST_DATABASE_URL"] ?? DEFAULT_ADMIN_URL;

  return {
    settings: new Map<string, string>([
      ["DATABASE_URL", process.env["DATABASE_URL"] ?? adminUrl],
      ["PERENNIAL_TEST_DATABASE_URL", adminUrl],
    ]),
    printed: [],
    emails: [],
    metrics: [],
    ledgerSummaries: [],
    reportMode: "GENERATED",
    inventoryMode: "RESERVED",
    shippingMode: "SHIPPED",
    stripeDeclined: false,
    releasedReservations: [],
    refundedPayments: [],
  };
}

const state = createInitialSpecState();

export function getSpecProgramState(): SpecProgramState {
  return state;
}

export function resetSpecProgramState(dbUrl?: string): void {
  state.printed.length = 0;
  state.emails.length = 0;
  state.metrics.length = 0;
  state.ledgerSummaries.length = 0;
  state.releasedReservations.length = 0;
  state.refundedPayments.length = 0;
  state.reportMode = "GENERATED";
  state.inventoryMode = "RESERVED";
  state.shippingMode = "SHIPPED";
  state.stripeDeclined = false;

  if (dbUrl !== undefined) {
    state.settings.set("DATABASE_URL", dbUrl);
    state.settings.set("PERENNIAL_TEST_DATABASE_URL", dbUrl);
  }
}

// SAFETY: globalThis accepts custom symbol/string keys for cross-module test state sharing.
(globalThis as Record<string, unknown>)["__PERENNIAL_SPEC_PROGRAM_STATE__"] = state;

const virtualClients = {
  mailer: {
    async sendWelcome(req: { readonly userName: string; readonly toEmail: string }): Promise<{ readonly messageId: string }> {
      state.emails.push(req);

      return { messageId: `msg-${req.userName}` };
    },
    async send(msg: Readonly<Record<string, unknown>>): Promise<void> {
      state.emails.push(msg);
    },
  },
  reportService: {
    async generate(req: {
      readonly reportId: string;
      readonly format: string;
      readonly idempotencyKey: string;
    }): Promise<
      | { readonly kind: "GENERATED"; readonly downloadUrl: string }
      | { readonly kind: "SOURCE_UNAVAILABLE"; readonly code: string }
    > {
      if (state.reportMode === "SOURCE_UNAVAILABLE") {
        return { kind: "SOURCE_UNAVAILABLE", code: "UPSTREAM_503" };
      }

      return { kind: "GENERATED", downloadUrl: `https://reports.test/${req.reportId}.${req.format.toLowerCase()}` };
    },
  },
  inventoryClient: {
    async reserve(req: {
      readonly orderId: string;
      readonly items: readonly { readonly sku: string; readonly quantity: number }[];
    }): Promise<
      | { readonly kind: "RESERVED"; readonly reservationId: string }
      | { readonly kind: "OUT_OF_STOCK"; readonly sku: string }
    > {
      if (state.inventoryMode === "OUT_OF_STOCK") {
        return { kind: "OUT_OF_STOCK", sku: req.items[0]?.sku ?? "unknown-sku" };
      }

      return { kind: "RESERVED", reservationId: `res-${req.orderId}` };
    },
    async release(req: { readonly reservationId: string }): Promise<void> {
      state.releasedReservations.push(req.reservationId);
    },
  },
  shippingClient: {
    async ship(req: {
      readonly orderId: string;
    }): Promise<
      | { readonly kind: "SHIPPED"; readonly trackingNumber: string; readonly carrier: string }
      | { readonly kind: "CARRIER_REJECTED"; readonly reason: string }
    > {
      if (state.shippingMode === "CARRIER_REJECTED") {
        return { kind: "CARRIER_REJECTED", reason: "address_undeliverable" };
      }

      return { kind: "SHIPPED", trackingNumber: `trk-${req.orderId}`, carrier: "UPS" };
    },
  },
  paymentClient: {
    async refund(req: { readonly paymentId: string }): Promise<{ readonly refundId: string }> {
      state.refundedPayments.push(req.paymentId);

      return { refundId: `ref-${req.paymentId}` };
    },
  },
  fileProcessor: {
    async process(fileName: string): Promise<
      | { readonly kind: "PROCESSED"; readonly byteCount: number }
      | { readonly kind: "CORRUPT"; readonly reason: string }
    > {
      if (fileName.includes("corrupt")) {
        return { kind: "CORRUPT", reason: "bad checksum" };
      }

      return { kind: "PROCESSED", byteCount: fileName.length * 100 };
    },
  },
  stripeClient: {
    async charge(req: {
      readonly customerId: string;
      readonly amountCents: number;
      readonly idempotencyKey: string;
    }): Promise<{ readonly id: string; readonly declined: boolean; readonly declineCode: string; readonly timedOut: boolean }> {
      if (state.stripeDeclined) {
        return { id: "", declined: true, declineCode: "insufficient_funds", timedOut: false };
      }

      return { id: `ch_${req.idempotencyKey}`, declined: false, declineCode: "", timedOut: false };
    },
    async refund(req: { readonly chargeId: string }): Promise<{ readonly id: string; readonly rejected: boolean; readonly reason: string }> {
      return { id: `re_${req.chargeId}`, rejected: false, reason: "" };
    },
    async listOverdue(): Promise<readonly { readonly id: string; readonly customerEmail: string; readonly amountCents: number }[]> {
      return [{ id: "inv-over-1", customerEmail: "late@acme.test", amountCents: 4200 }];
    },
  },
  metrics: {
    async recordInvoiceEnd(record: Readonly<Record<string, unknown>>): Promise<void> {
      state.metrics.push(record);
    },
  },
  ledgerClient: {
    async compareAccount(_tenantId: string, accountId: string): Promise<{ readonly diffCents: number; readonly apiDown: boolean }> {
      return { diffCents: accountId === "acc-diff" ? 250 : 0, apiDown: false };
    },
    async saveSummary(summary: Readonly<Record<string, unknown>>): Promise<void> {
      state.ledgerSummaries.push(summary);
    },
  },
  readSetting(name: string): string {
    return state.settings.get(name) ?? process.env[name] ?? "";
  },
  printLine(text: string): void {
    state.printed.push(text);
  },
  exitProcess(message: string): never {
    throw new Error(`exitProcess: ${message}`);
  },
  utf8(text: string): Uint8Array {
    return new TextEncoder().encode(text);
  },
};

plugin({
  name: "perennial-v10-program-clients-standin",
  setup(build) {
    build.onLoad({ filter: /\/programs\/.*\/clients\.ts$/ }, () => ({
      exports: virtualClients,
      loader: "object",
    }));
    // A program imports `perennial` and `perennial-engine/sets`; a bare name would resolve to an installed package, so the import names the client.
    build.onLoad({ filter: /\/programs\/.*\.ts$/ }, ({ path: file }) => ({
      contents: readFileSync(file, "utf8")
        .replaceAll(/from "perennial-engine"/g, `from ${JSON.stringify(CLIENT_ENTRY)}`)
        .replaceAll(/from "perennial-engine\/sets"/g, `from ${JSON.stringify(CLIENT_SETS)}`),
      loader: "ts",
    }));
  },
});
