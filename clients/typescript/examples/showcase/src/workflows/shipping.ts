// The shipping workflow: book the courier, print the label, seed the tracking code. The order workflow runs it as a
// sub-workflow node. Its result is the tracking seed.

import { defineGraphWorkflowBuilder, h } from "horsies";

import { bookCourier, printLabel, trackingSeed } from "../contracts/shipping.ts";
import { TrackingSeed } from "../domain.ts";

/** The check case of the shipping workflow. */
export const SHIPPING_CHECK_PARAMS = { orderId: "CHECK-ORDER", courier: "fleetline", express: false } as const;

export const shipping = defineGraphWorkflowBuilder(
  {
    name: "shipping",
    parameters: { orderId: h.string(), courier: h.string(), express: h.boolean() },
    outputType: TrackingSeed,
    checkCases: [SHIPPING_CHECK_PARAMS],
  },
  (w, { orderId, courier, express }) => {
    const booking = w.task(bookCourier, { orderId, courier, express }, { nodeId: "book_courier" });
    const label = w.task(printLabel, { orderId, booking }, { nodeId: "print_label" });
    const tracking = w.task(trackingSeed, { orderId, label }, { nodeId: "tracking_seed" });

    return { output: tracking, onError: "fail" };
  },
);
