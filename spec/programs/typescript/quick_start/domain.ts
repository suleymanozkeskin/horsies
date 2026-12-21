// Plain domain types for quick_start. No horsies name.

export interface WelcomeEmailInput {
  readonly userName: string;
  readonly emailAddress: string;
}

export interface WelcomeEmailOutput {
  readonly messageId: string;
}
