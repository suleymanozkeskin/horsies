// Outside mailer client and process helpers for quick_start. Declared, not implemented. No Perennial name.

export interface MailerClient {
  sendWelcome(request: { readonly userName: string; readonly toEmail: string }): Promise<{ readonly messageId: string }>;
}

export declare const mailer: MailerClient;

export declare function readSetting(name: string): string;
export declare function printLine(text: string): void;
export declare function exitProcess(message: string): never;
