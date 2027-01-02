// One operator command as a button. Its dialog says what the command does and
// asks for a reason. The answer is a notice: done, had it already, refused, or
// lost. A repeat after a lost answer sends the same command id, so the server
// does the command at most once.

import { useId, useState, type ReactNode } from 'react';

import { useQueryClient } from '@tanstack/react-query';

import { Button } from '@/components/ui/button';
import { Dialog, DialogClose, DialogContent, DialogFooter, DialogHeader, DialogTitle } from '@/components/ui/dialog';
import { useToast, type ToastInput } from '@/components/ui/toast';
import { Hint } from '@/components/ui/hint';
import type { CommandAccess } from '@/lib/command-access';
import { newCommandId } from '@/lib/command-id';
import { resultOfAnswer, resultOfError, type CommandResult } from '@/lib/command-result';
import type { QueryTopic } from '@/lib/feed-concerns';
import { formatTime } from '@/lib/format-duration';
import type { CommandRequest } from '@/services/api';
import type { CommandAnswer } from '@/types/api';

const EFFECT_COLORS = {
  goes_on: 'var(--success)',
  finishes: 'var(--info)',
  waits: 'var(--warning)',
  stops: 'var(--cancelled)',
  ends: 'var(--error)',
} as const;

/** One thing that a command does. The colour says what becomes of the work. */
export function Effect({ is, children }: { is: keyof typeof EFFECT_COLORS; children: ReactNode }): ReactNode {
  return (
    <li className="flex items-baseline gap-2.5">
      <span className="size-2 shrink-0 rounded-full" style={{ background: EFFECT_COLORS[is] }} aria-hidden />
      <span>{children}</span>
    </li>
  );
}

const FIELD = 'h-9 w-full rounded-lg border border-input bg-glass-field px-3 text-sm';

export function CommandField({ label, children }: { label: string; children: (id: string, className: string) => ReactNode }): ReactNode {
  const id = useId();
  return (
    <span className="flex flex-col gap-1">
      <label htmlFor={id} className="text-xs text-muted-foreground">
        {label}
      </label>
      {children(id, FIELD)}
    </span>
  );
}

export interface CommandButtonProps {
  label: string;
  hint: string;
  /** Whether it can be sent. A refused command has a button that says why and does nothing. */
  access: CommandAccess;
  /** What the command works on, by its name. */
  subject: string;
  title: string;
  /** What the command does: a list of `Effect`. It is mounted while the dialog is open. */
  effects: ReactNode;
  /** The words of the button that sends the command. */
  confirm: string;
  /** What the subject is after the command, for the notice: `cancelled`. */
  done: string;
  send: (request: CommandRequest) => Promise<CommandAnswer>;
  refreshKeys: readonly QueryTopic[];
  /** The command that the state of the subject asks for: it is filled. */
  isMain?: boolean;
  /** The command ends the subject for good. */
  isFinal?: boolean;
  /** A field that the command needs beside the reason. */
  field?: { input: ReactNode; isFilled: boolean };
}

const NOTICE_STAYS = 0;

function noticeOf(result: CommandResult, { subject, done }: { subject: string; done: string }, repeat: () => void): ToastInput {
  switch (result.kind) {
    case 'DONE':
      return { tone: 'success', title: done, detail: result.at === null ? subject : `${subject} · ${formatTime(result.at)}` };
    case 'HAD_IT_ALREADY':
      return { tone: 'info', title: `${done} already`, detail: subject };
    case 'PARTLY_DONE':
      return { tone: 'warning', title: result.done, detail: `${subject} · ${result.why}`, durationMs: NOTICE_STAYS };
    case 'REFUSED':
      return { tone: 'error', title: `not ${done}`, detail: `${subject} · ${result.why}`, durationMs: NOTICE_STAYS };
    case 'OUTCOME_UNKNOWN':
      return { tone: 'warning', title: `not known whether ${done}`, detail: `${subject} · ${result.why}`, durationMs: NOTICE_STAYS };
    case 'ANSWER_LOST':
      return {
        tone: 'warning',
        title: 'answer lost',
        detail: `${subject} · the server can have done it; a repeat is safe`,
        action: { label: 'repeat', onSelect: repeat },
        durationMs: NOTICE_STAYS,
      };
  }
}

/** Sends the command, says what became of it, and reads the subject again. */
function useSend({ send, refreshKeys, subject, done }: CommandButtonProps): (request: CommandRequest) => Promise<void> {
  const client = useQueryClient();
  const { notify } = useToast();
  return async function sendOnce(request: CommandRequest): Promise<void> {
    const result = await send(request).then(resultOfAnswer, resultOfError);
    notify(noticeOf(result, { subject, done }, () => void sendOnce(request)));
    await Promise.all(refreshKeys.map(key => client.invalidateQueries({ queryKey: [key] })));
  };
}

function CommandForm({ command, onSent }: { command: CommandButtonProps; onSent: () => void }): ReactNode {
  const { effects, confirm, field, isFinal = false } = command;
  const sendOnce = useSend(command);
  const [reason, setReason] = useState('');
  const [isSending, setIsSending] = useState(false);
  const isReady = reason.trim() !== '' && field?.isFilled !== false && !isSending;
  const submit = async (): Promise<void> => {
    setIsSending(true);
    await sendOnce({ reason: reason.trim(), command_id: newCommandId() });
    onSent();
  };
  return (
    <form
      className="flex flex-col gap-4 text-sm"
      onSubmit={event => {
        event.preventDefault();
        if (isReady) {
          void submit();
        }
      }}
    >
      <ul className="flex flex-col gap-2" aria-label="What it does">
        {effects}
      </ul>
      {field?.input}
      <CommandField label="reason">
        {(id, className) => (
          <input id={id} className={className} value={reason} onChange={event => setReason(event.target.value)} autoFocus={field === undefined} />
        )}
      </CommandField>
      <DialogFooter>
        <DialogClose asChild>
          <Button type="button" variant="outline" size="sm">
            {isFinal ? 'keep it' : 'close'}
          </Button>
        </DialogClose>
        <Button type="submit" size="sm" variant={isFinal ? 'destructive' : 'default'} disabled={!isReady}>
          {isSending ? 'sending…' : confirm}
        </Button>
      </DialogFooter>
    </form>
  );
}

export function CommandButton(command: CommandButtonProps): ReactNode {
  const { label, hint, access, title, isMain = false } = command;
  const [isOpen, setIsOpen] = useState(false);
  if (access.kind === 'NOT_OFFERED') {
    return null;
  }
  if (access.kind === 'REFUSED') {
    // Not `disabled`: such a button takes no focus, so a keyboard would not reach the reason.
    return (
      <Hint text={access.why}>
        <Button variant="outline" size="sm" aria-disabled aria-description={access.why} className="cursor-not-allowed opacity-50">
          {label}
        </Button>
      </Hint>
    );
  }
  return (
    <Dialog open={isOpen} onOpenChange={setIsOpen}>
      <Button variant={isMain ? 'default' : 'outline'} size="sm" title={hint} onClick={() => setIsOpen(true)}>
        {label}
      </Button>
      <DialogContent className="max-w-md" aria-describedby={undefined}>
        <DialogHeader>
          <DialogTitle>{title}</DialogTitle>
        </DialogHeader>
        <CommandForm command={command} onSent={() => setIsOpen(false)} />
      </DialogContent>
    </Dialog>
  );
}
