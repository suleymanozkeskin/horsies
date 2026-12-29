import { createMemoryHistory, Outlet, RouterProvider } from '@tanstack/react-router';

import { createPageRouter } from '@/routes/router';
import { renderWithQueries } from '@/test/render';

/** Renders the page at the address `path` through the routes of the page,
 * with no shell around it. `address` reads the address of the page now, and
 * `history` goes back and forward as the buttons of a browser do. */
export function renderPage(path: string) {
  const history = createMemoryHistory({ initialEntries: [path] });
  const router = createPageRouter({ shell: Outlet, history });
  const view = renderWithQueries(<RouterProvider router={router} />);
  return { ...view, history, address: (): string => history.location.pathname };
}
