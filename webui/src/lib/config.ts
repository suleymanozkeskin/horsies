// Runtime deployment config. The server writes it as JSON into a `<meta>` element of the
// served index, so the same bundle works at any mount path. It is no script: the content
// policy of the page runs no script that is in the page text.

export interface PerennialUiConfig {
  /** Mount path the SPA is served under, e.g. `/` or `/monitoring`. */
  basePath: string;
  /** Absolute prefix for every API call, e.g. `/api` or `/monitoring/api`. */
  apiBase: string;
  /** The nonce that the content policy of this page allows for a style element. `null`: the dev server, which has no policy. */
  styleNonce: string | null;
}

/** The name of the element that holds the config. `core/src/web/spa.rs` writes it. */
const PAGE_CONFIG_NAME = '__PERENNIAL_UI__';

/** Used by the Vite dev server, which serves the SPA without the FastAPI shell
 * and proxies `/api` to a locally running `perennial web`. */
const DEV_FALLBACK: PerennialUiConfig = { basePath: '/', apiBase: '/api', styleNonce: null };

/** Trailing slashes make `${apiBase}/tasks` double-slash; strip them once. */
const stripTrailingSlash = (value: string): string =>
  value.length > 1 && value.endsWith('/') ? value.slice(0, -1) : value;

export function readUiConfig(): PerennialUiConfig {
  const text = typeof document === 'undefined' ? null : document.querySelector(`meta[name="${PAGE_CONFIG_NAME}"]`)?.getAttribute('content');
  if (text === null || text === undefined) {
    return DEV_FALLBACK;
  }
  const injected = JSON.parse(text) as Partial<PerennialUiConfig>;
  const basePath = injected.basePath ?? DEV_FALLBACK.basePath;
  const apiBase = injected.apiBase ?? DEV_FALLBACK.apiBase;
  return {
    basePath: basePath === '' ? '/' : basePath,
    apiBase: stripTrailingSlash(apiBase),
    styleNonce: injected.styleNonce ?? DEV_FALLBACK.styleNonce,
  };
}

/** Resolved once at module load; the injected config never changes at runtime. */
export const uiConfig: PerennialUiConfig = readUiConfig();
