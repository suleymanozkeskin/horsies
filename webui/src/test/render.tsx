import type { ReactElement } from 'react';

import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { render } from '@testing-library/react';
import { vi } from 'vitest';

import { ToastProvider } from '@/components/ui/toast';

/** Renders `ui` with a query client that never retries, so a failure shows at once. */
export function renderWithQueries(ui: ReactElement) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(
    <QueryClientProvider client={client}>
      <ToastProvider>{ui}</ToastProvider>
    </QueryClientProvider>
  );
}

/** The JSON that the stubbed server answers for one path prefix. */
export type Answers = Record<string, unknown>;

/**
 * Stubs `fetch` with a server that answers by path. The longest matching
 * prefix wins; a path with no answer is a 404 with the closed code, so a
 * view that asks for an unplanned route fails loudly.
 */
export function stubServer(answers: Answers): ReturnType<typeof vi.fn> {
  const fetchStub = vi.fn(async (url: string) => {
    const path = url.split('?')[0] ?? url;
    const key = Object.keys(answers)
      .filter(prefix => path.endsWith(prefix))
      .sort((a, b) => b.length - a.length)[0];
    if (key === undefined) {
      return new Response(JSON.stringify({ code: 'ROUTE_NOT_FOUND', detail: path }), { status: 404 });
    }
    return new Response(JSON.stringify(answers[key]), {
      status: 200,
      headers: { 'Content-Type': 'application/json' },
    });
  });
  vi.stubGlobal('fetch', fetchStub);
  return fetchStub;
}

/** The URLs that a stub was called with, as path and query. */
export function calledUrls(fetchStub: ReturnType<typeof vi.fn>): string[] {
  return fetchStub.mock.calls.map(call => String(call[0]));
}
