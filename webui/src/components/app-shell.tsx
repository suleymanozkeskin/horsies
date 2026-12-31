// Application chrome and the boot-time gates.
//
// Conditions that stop the UI before any surface renders: the viewer is not
// authorized, /api/meta answers a failure (its code and detail are shown),
// or the schema of the database is not the one of this build. Each schema
// state has its own screen: no schema, a ledger with no version, a newer
// schema, an older schema.
//
// Layout: a static backdrop fills the viewport. The top bar sits on it as
// glass capsules (brand, page switch, status). Every page renders in one
// window under the top bar; the window's <main> is the scroll container, so
// the document itself never scrolls.

import type { ReactNode } from 'react';

import { AlertTriangle, Database, RefreshCw, ShieldOff } from 'lucide-react';
import { Link, Outlet } from '@tanstack/react-router';

import markSvg from '@/assets/perennial-mark.svg?raw';
import wordmarkSvg from '@/assets/perennial-wordmark.svg?raw';
import { errorText } from '@/components/views/shared';
import { ThemeToggle } from '@/components/theme-toggle';
import { Button } from '@/components/ui/button';
import { Capsule, CapsuleSeparator } from '@/components/ui/capsule';
import { Hint } from '@/components/ui/hint';
import { useFeedStream, type StreamState } from '@/hooks/use-feed-stream';
import { useMeta } from '@/hooks/use-meta';
import { useFleet } from '@/hooks/use-fleet';
import { useQuarantines } from '@/hooks/use-quarantines';
import { queueLoads } from '@/lib/queue-load';
import { ApiError } from '@/lib/http';
import { LOST_FEED_REFRESH_MS } from '@/lib/refresh-timers';
import {
  LEDGER_EMPTY_MESSAGE,
  NO_SCHEMA_MESSAGE,
  shellGate,
  versionMessage,
} from '@/lib/schema-state';
import type { Meta } from '@/types/api';

const NAV = [
  { to: '/tasks', label: 'Tasks' },
  { to: '/workflows', label: 'Workflows' },
  { to: '/workers', label: 'Workers' },
  { to: '/run-limits', label: 'Limits' },
  { to: '/schedules', label: 'Schedules' },
  { to: '/health', label: 'Health' },
] as const;

/** A number on a tab: things on its page that wait for an operator. */
function TabCount({ count, color, title, label }: { count: string; color: string; title: string; label: string }): ReactNode {
  return (
    <span className="ml-2 inline-flex items-center gap-1 rounded-full border border-hairline-strong px-1.5 text-xs" title={title}>
      <span className="size-1.5 rounded-full" style={{ background: color }} aria-hidden />
      <span className="tabular-nums">{count}</span>
      <span className="sr-only">{label}</span>
    </span>
  );
}

/** The quarantined runs. Nothing shows while there is none. */
function QuarantineCount(): ReactNode {
  const { entries, hasMore } = useQuarantines(null);
  const count = `${entries.length}${hasMore ? '+' : ''}`;
  return entries.length === 0 ? null : (
    <TabCount count={count} color="var(--error-dark)" title={`${count} runs are quarantined and wait for an operator.`} label="quarantined" />
  );
}

/** The queues with work that no worker takes. Nothing shows while there is
 * none, or while the reading failed: the Workers page says that. */
export function UnservedCount(): ReactNode {
  const { data } = useFleet();
  const count = data === undefined ? 0 : queueLoads(data).filter(queue => queue.gaps.length > 0).length;
  return count === 0 ? null : (
    <TabCount count={String(count)} color="var(--error)" title={`No worker takes the work of ${count} ${count === 1 ? 'queue' : 'queues'}.`} label="unserved queues" />
  );
}

/** How the page follows the feed: the dot, its color and its words. */
export function streamMark(state: StreamState): { color: string; label: string; hint: string } {
  switch (state.kind) {
    case 'starting':
      return { color: 'var(--muted-foreground)', label: 'starting', hint: 'The page is asking the feed for its first position.' };
    case 'following':
      return { color: 'var(--success)', label: 'live', hint: 'The page follows the feed: a new event refreshes the lists at once.' };
    case 'retrying':
      return {
        color: 'var(--warning)',
        label: 'retrying',
        hint: `The feed gave no events. The lists refresh every ${LOST_FEED_REFRESH_MS / 1_000} seconds. ${errorText(state.error)}`,
      };
  }
}

function LiveMark(): ReactNode {
  const mark = streamMark(useFeedStream(true));
  return (
    <Hint text={mark.hint} className="inline-flex items-center gap-1.5 px-1 text-xs font-medium">
      <span
        role="img"
        aria-label={`feed ${mark.label}`}
        className="inline-block size-2.5 rounded-full"
        style={{ background: mark.color }}
      />
      <span className="max-sm:sr-only">{mark.label}</span>
    </Hint>
  );
}

/** The static backdrop behind every screen. Light: mesh, grid floor and grain; dark: one flat color. */
function Backdrop(): ReactNode {
  return (
    <div className="app-backdrop" aria-hidden>
      <div className="app-backdrop-floor" />
    </div>
  );
}

function FullScreen({
  icon: Icon,
  title,
  children,
}: {
  icon: typeof ShieldOff;
  title: string;
  children: ReactNode;
}): ReactNode {
  return (
    <>
      <Backdrop />
      <div className="flex min-h-full items-center justify-center p-6">
        <div className="content-surface flex max-w-lg flex-col items-center gap-3 rounded-2xl p-8 text-center">
          <Icon className="size-6 text-muted-foreground" aria-hidden />
          <h1 className="text-lg font-semibold">{title}</h1>
          {children}
        </div>
      </div>
    </>
  );
}

/** A picture of the mark, from an SVG file of `assets/`. It stands inline, so
 * that its cells (`currentColor`) take the color `--mark` of the theme. */
function MarkPicture({ svg, className }: { svg: string; className: string }): ReactNode {
  return <span aria-hidden className={`text-mark ${className}`} dangerouslySetInnerHTML={{ __html: svg }} />;
}

/** The top bar: three capsules on the backdrop. */
function TopBar({ version }: { version: string }): ReactNode {
  return (
    <header className="fixed inset-x-(--shell-gap) top-0 z-40 flex h-(--shell-header) items-center gap-2.5 max-sm:gap-1.5 max-sm:overflow-x-auto max-sm:[scrollbar-width:none]">
      <Link
        to="/"
        aria-label="Perennial"
        className="liquid-glass inline-flex h-(--capsule-height) shrink-0 items-center rounded-full px-4 focus-visible:outline-hidden focus-visible:ring-2 focus-visible:ring-ring max-sm:px-1"
      >
        <MarkPicture svg={wordmarkSvg} className="max-sm:hidden" />
        <MarkPicture svg={markSvg} className="sm:hidden" />
      </Link>
      <nav aria-label="Pages">
        <Capsule>
          {NAV.map(item => (
            <Link
              key={item.to}
              to={item.to}
              className="inline-flex h-(--capsule-item) items-center rounded-full px-4 text-sm font-medium text-foreground transition-colors focus-visible:outline-hidden focus-visible:ring-2 focus-visible:ring-ring max-sm:px-3"
              activeProps={{
                className: 'bg-nav-on font-semibold shadow-(--segment-on-shadow)',
              }}
              inactiveProps={{ className: 'hover:bg-surface-hover' }}
            >
              {item.label}
              {item.to === '/workflows' && <QuarantineCount />}
              {item.to === '/workers' && <UnservedCount />}
            </Link>
          ))}
        </Capsule>
      </nav>
      <Capsule className="ml-auto pl-2">
        <LiveMark />
        <CapsuleSeparator className="max-sm:hidden" />
        <span className="px-1 font-mono text-xs font-medium max-sm:hidden">
          v{version}
        </span>
        <ThemeToggle />
      </Capsule>
    </header>
  );
}

/** The boot screens: the verdict that stops the UI, or `null` when it opens. */
function gateScreen(meta: Meta): ReactNode {
  switch (shellGate(meta)) {
    case 'open':
      return null;
    case 'absent':
      return (
        <FullScreen icon={Database} title="No Perennial schema">
          <p className="text-sm text-muted-foreground">{NO_SCHEMA_MESSAGE}</p>
        </FullScreen>
      );
    case 'ledger-empty':
      return (
        <FullScreen icon={AlertTriangle} title="Schema has no version">
          <p className="text-sm text-muted-foreground">{LEDGER_EMPTY_MESSAGE}</p>
        </FullScreen>
      );
    case 'newer':
      return (
        <FullScreen icon={AlertTriangle} title="Schema is newer than this build">
          <p className="text-sm text-muted-foreground">{versionMessage(meta)}</p>
        </FullScreen>
      );
    case 'older':
      return (
        <FullScreen icon={AlertTriangle} title="Schema is older than this build">
          <p className="text-sm text-muted-foreground">{versionMessage(meta)}</p>
        </FullScreen>
      );
  }
}

/** What the failed `/api/meta` means: a refusal of this web API is an answer, so the page did reach it. */
function failureTitle(error: unknown): string {
  if (!(error instanceof ApiError)) {
    return 'Could not reach the web API';
  }
  switch (error.refusal?.code) {
    case undefined:
      return `Another server answered with HTTP ${error.status}`;
    case 'HOST_NOT_SERVED':
      return 'This host is not served';
    case 'ACCESS_RULE_FAILED':
      return 'Your access could not be checked';
    default:
      return 'The web API refused the read';
  }
}

export function AppShell(): ReactNode {
  const { meta, isLoading, error, refetch } = useMeta();

  if (error instanceof ApiError && error.status === 403) {
    return (
      <FullScreen icon={ShieldOff} title="Not authorized">
        <p className="text-sm text-muted-foreground">
          This deployment did not authorize you to view this data.
        </p>
      </FullScreen>
    );
  }

  if (error !== null && error !== undefined) {
    return (
      <FullScreen icon={AlertTriangle} title={failureTitle(error)}>
        <p className="text-sm break-words text-muted-foreground" role="alert">
          {errorText(error)}
        </p>
        <Button variant="outline" size="sm" onClick={refetch}>
          <RefreshCw className="size-3.5" />
          retry
        </Button>
      </FullScreen>
    );
  }

  if (meta === undefined) {
    return (
      <FullScreen icon={Database} title="Loading">
        <p className="text-sm text-muted-foreground">
          {isLoading ? 'Contacting the web API…' : 'No data.'}
        </p>
      </FullScreen>
    );
  }

  const gate = gateScreen(meta);
  if (gate !== null) {
    return gate;
  }

  return (
    <>
      <Backdrop />
      <TopBar version={meta.perennial_version} />
      <div className="window-surface fixed inset-x-(--shell-gap) top-(--shell-header) bottom-(--shell-gap) flex flex-col overflow-hidden rounded-2xl">
        <div className="relative flex min-h-0 flex-1 flex-col">
          <main className="min-h-0 flex-1 overflow-y-auto overscroll-contain px-(--shell-pad-inline) py-(--shell-pad-block)">
            <div className="mx-auto max-w-(--shell-content-max)">
              <Outlet />
            </div>
          </main>
          {/* Content that scrolls past the top padding fades out at the
              window edge. A sticky element stops below this band. */}
          <div
            aria-hidden
            className="pointer-events-none absolute inset-x-0 top-0 z-30 h-(--shell-pad-block) bg-linear-to-b from-window-edge to-transparent"
          />
        </div>
      </div>
    </>
  );
}
