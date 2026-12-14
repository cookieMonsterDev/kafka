function stripTrailingSlashes(value: string): string {
  let end = value.length;
  while (end > 0 && value.charCodeAt(end - 1) === 0x2f) end -= 1;
  return value.slice(0, end);
}

function normalizeClientBasePath(raw: string): string {
  const trimmed = raw.trim();
  if (trimmed === '' || trimmed === '/' || trimmed === './') return '';
  if (!trimmed.startsWith('/')) return '';
  return stripTrailingSlashes(trimmed);
}

/**
 * Reads the Studio base path prefix injected into `index.html` by `src/server/static.ts` via
 * `<meta name="studio-base-path" content="/kafka" />`, falling back to Vite's `BASE_URL` in dev
 * mode (`KAFKA_STUDIO_DEV=1`) where Vite serves the HTML directly. Returns `''` at root or in the
 * docs demo (whose `BASE_URL` is `./`).
 */
export function getBasePath(): string {
  if (typeof document !== 'undefined') {
    const meta = document.querySelector('meta[name="studio-base-path"]');
    if (meta !== null) {
      return normalizeClientBasePath(meta.getAttribute('content') ?? '');
    }
  }
  return normalizeClientBasePath(import.meta.env.BASE_URL);
}

/** Prefixes a root-relative API path (`/api/...`) with the active Studio base path. */
export function apiUrl(path: string): string {
  const basePath = getBasePath();
  if (basePath === '') return path;
  return path.startsWith('/') ? `${basePath}${path}` : `${basePath}/${path}`;
}

/**
 * Resolves a static asset from `public/` (such as `/logo-mark.svg`). Uses the server-injected base
 * path when present so deep links (`/kafka/topics/orders`) resolve cleanly, and falls back to
 * Vite's `BASE_URL` for the docs demo (which uses memory history at a flat iframe URL) and Vite dev.
 */
export function assetUrl(path: string): string {
  const normalized = path.startsWith('/') ? path : `/${path}`;
  if (typeof document !== 'undefined' && document.querySelector('meta[name="studio-base-path"]') !== null) {
    return `${getBasePath()}${normalized}`;
  }
  const viteBase = import.meta.env.BASE_URL;
  return `${viteBase.endsWith('/') ? viteBase : `${viteBase}/`}${normalized.slice(1)}`;
}
