import { CircleX, RefreshCw } from 'lucide-react';

import { Button } from '@/components/ui/button';

/**
 * The failure of a read. An API failure is never drawn as "no data": that
 * reads as "all clear" when the truth is "blind". The refusal text names the
 * closed code, and a retry asks again.
 */
export function ErrorState({ title = 'not read', message, onRetry }: { title?: string; message: string; onRetry?: () => void }) {
  return (
    <div className="flex flex-col items-start gap-2 py-2 text-sm" role="alert">
      <b className="flex items-center gap-2 font-semibold">
        <CircleX className="size-4 shrink-0 text-error" aria-hidden />
        {title}
      </b>
      <span className="font-mono text-xs break-words text-muted-foreground">{message}</span>
      {onRetry && (
        <Button variant="outline" size="sm" className="h-8" onClick={onRetry}>
          <RefreshCw className="size-3.5" />
          retry
        </Button>
      )}
    </div>
  );
}
