// One operator command as a button. It asks for a reason, sends the command
// and shows the closed answer: a 409 shows its code and detail, and a lost
// commit reply (503 OUTCOME_UNKNOWN) says to repeat it.

import { useState, type ReactNode } from 'react';

import { useQueryClient } from '@tanstack/react-query';

import { Button } from '@/components/ui/button';
import { errorText } from '@/components/views/shared';
import type { QueryTopic } from '@/lib/feed-concerns';
import type { CommandAnswer } from '@/types/api';

export function CommandButton({
  label,
  hint,
  enabled,
  send,
  refreshKeys,
  isMain = false,
  field,
}: {
  label: string;
  hint: string;
  /** False while the deployment or the viewer does not allow actions. */
  enabled: boolean;
  send: (reason: string) => Promise<CommandAnswer>;
  refreshKeys: readonly QueryTopic[];
  /** The command that the state of the run asks for: it is filled. */
  isMain?: boolean;
  /** A field that the command needs beside the reason. */
  field?: { input: ReactNode; isFilled: boolean };
}): ReactNode {
  const client = useQueryClient();
  const [asking, setAsking] = useState(false);
  const [reason, setReason] = useState('');
  const [result, setResult] = useState<string | null>(null);

  if (!enabled) {
    return null;
  }
  const run = async (): Promise<void> => {
    try {
      const answer = await send(reason.trim());
      setResult(answer.outcome.toLowerCase().replaceAll('_', ' '));
      setAsking(false);
      setReason('');
      for (const key of refreshKeys) {
        await client.invalidateQueries({ queryKey: [key] });
      }
    } catch (error) {
      setResult(errorText(error));
    }
  };
  return (
    <span className="inline-flex flex-wrap items-center gap-2">
      <Button variant={isMain ? 'default' : 'outline'} size="sm" title={hint} onClick={() => setAsking(true)}>
        {label}
      </Button>
      {asking && (
        <>
          {field?.input}
          <input
            aria-label={`Reason for ${label}`}
            value={reason}
            onChange={event => setReason(event.target.value)}
            placeholder="reason"
            className="rounded-md border border-input bg-glass-field px-2 py-1 text-sm"
          />
          <Button size="sm" disabled={reason.trim() === '' || field?.isFilled === false} onClick={() => void run()}>
            Confirm {label}
          </Button>
        </>
      )}
      {result !== null && (
        <span role="status" className="text-xs text-muted-foreground">
          {result}
        </span>
      )}
    </span>
  );
}
