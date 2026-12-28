// Task definition and implementation for quick_start.

import {
  defineTask,
  Duration,
  h,
  implement,
  ok,
  Queue,
  Retention,
  Retry,
  type Schema,
  type TaskResult,
} from "perennial-engine";

import { mailer } from "./clients";
import type { WelcomeEmailInput, WelcomeEmailOutput } from "./domain";

export const EMAILS = Queue("emails", { priority: 1 });

const welcomeEmailInputSchema: Schema<WelcomeEmailInput> = h.object({
  userName: h.string(),
  emailAddress: h.string(),
});

const welcomeEmailOutputSchema: Schema<WelcomeEmailOutput> = h.object({
  messageId: h.string(),
});

export const sendWelcomeEmail = defineTask({
  name: "send_welcome_email",
  input: welcomeEmailInputSchema,
  output: welcomeEmailOutputSchema,
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(2),
  timeout: Duration.seconds(15),
  queue: EMAILS,
  retry: Retry.none(),
  retention: Retention.days(7),
});

export const sendWelcomeEmailBody = implement(
  sendWelcomeEmail,
  async (_attempt, input): Promise<TaskResult<WelcomeEmailOutput>> => {
    const sent = await mailer.sendWelcome({
      userName: input.userName,
      toEmail: input.emailAddress,
    });
    return ok({ messageId: sent.messageId });
  },
);
