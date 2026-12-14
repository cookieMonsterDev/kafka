import { createHmac, randomBytes, timingSafeEqual } from 'node:crypto';
import type { IncomingMessage } from 'node:http';

export const SESSION_TOKEN_HEADER = 'x-kafka-studio-token';
export const SESSION_COOKIE_NAME = 'kafka_studio_session';
const SESSION_COOKIE_HMAC_LABEL = 'kafka-studio-session-v1';

export type AuthMode = 'token' | 'proxy';

/** Hostnames that all mean "this machine" for the purposes of the origin/host allowlist below. */
const LOOPBACK_HOSTNAMES: ReadonlySet<string> = new Set(['localhost', '127.0.0.1', '::1']);

/** Bind addresses that accept connections from more than just this machine. */
const BIND_ALL_HOSTS: ReadonlySet<string> = new Set(['0.0.0.0', '::']);

/** RFC 7230 HTTP header field-name token characters. */
const HEADER_NAME_PATTERN = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;
/** Safe RFC 3986 unreserved path segment characters for `--base-path`. */
const BASE_PATH_SEGMENT_PATTERN = /^[A-Za-z0-9._~-]+$/;
const MAX_PROXY_USER_LENGTH = 256;

function stripTrailingSlashes(value: string): string {
  let end = value.length;
  while (end > 0 && value.charCodeAt(end - 1) === 0x2f) end -= 1;
  return value.slice(0, end);
}

function isControlCharCode(code: number): boolean {
  return code <= 0x1f || code === 0x7f;
}

function hasControlChars(value: string): boolean {
  for (let i = 0; i < value.length; i += 1) {
    if (isControlCharCode(value.charCodeAt(i))) return true;
  }
  return false;
}

function stripControlChars(value: string): string {
  let out = '';
  for (let i = 0; i < value.length; i += 1) {
    const code = value.charCodeAt(i);
    if (!isControlCharCode(code)) out += value.charAt(i);
  }
  return out;
}

export interface PublicUrlEntry {
  readonly raw: string;
  readonly protocol: 'http:' | 'https:';
  readonly hostname: string;
  readonly port: number;
  /** Normalized prefix: `''` for root, or `'/kafka'` (leading slash, no trailing slash). */
  readonly basePath: string;
  readonly origin: string;
}

/** A fresh, per-process secret. Delivered to the browser once, in the opened URL's hash — never as a query string or header the server itself would log. */
export function generateSessionToken(): string {
  return randomBytes(32).toString('hex');
}

export function isLoopbackHost(host: string): boolean {
  return LOOPBACK_HOSTNAMES.has(normalizeHostname(host.toLowerCase()));
}

export function constantTimeEqual(a: string, b: string): boolean {
  const bufA = Buffer.from(a, 'utf8');
  const bufB = Buffer.from(b, 'utf8');
  // Deliberately not an early `return false` on length mismatch before touching `timingSafeEqual`
  // — that branch alone doesn't leak useful timing (token lengths are fixed), and `timingSafeEqual`
  // requires equal-length buffers, so the guard is required either way.
  if (bufA.length !== bufB.length) return false;
  return timingSafeEqual(bufA, bufB);
}

function defaultPortForProtocol(protocol: 'http:' | 'https:'): number {
  return protocol === 'https:' ? 443 : 80;
}

function normalizeHostname(hostname: string): string {
  const unbracketed = hostname.startsWith('[') && hostname.endsWith(']') ? hostname.slice(1, -1) : hostname;
  return unbracketed.toLowerCase();
}

/**
 * Normalizes a Studio path prefix: `'/'` or `''` becomes `''`; `'/kafka/'` becomes `'/kafka'`.
 * Throws an `Error` if the path is relative, contains query/hash/traversal segments, or control
 * characters.
 */
export function normalizeBasePath(raw: string): string {
  const trimmed = raw.trim();
  if (trimmed === '' || trimmed === '/') return '';
  if (!trimmed.startsWith('/')) {
    throw new Error(`base path "${raw}" must start with "/"`);
  }
  if (/[?#\\]/.test(trimmed) || /\s/.test(trimmed) || hasControlChars(trimmed)) {
    throw new Error(`base path "${raw}" contains unsupported characters`);
  }
  if (trimmed.includes('//')) {
    throw new Error(`base path "${raw}" must not contain empty path segments ("//")`);
  }
  const withoutTrailing = stripTrailingSlashes(trimmed);
  const segments = withoutTrailing.slice(1).split('/');
  for (const segment of segments) {
    if (segment === '.' || segment === '..') {
      throw new Error(`base path "${raw}" must not contain "." or ".." segments`);
    }
    if (!BASE_PATH_SEGMENT_PATTERN.test(segment)) {
      throw new Error(`base path "${raw}" contains unsupported characters`);
    }
  }
  return withoutTrailing;
}

/** Parses and validates a `--public-url` value (origin + optional path prefix, no credentials/query/hash). */
export function parsePublicUrl(raw: string): PublicUrlEntry {
  const trimmed = raw.trim();
  let parsed: URL;
  try {
    parsed = new URL(trimmed);
  } catch {
    throw new Error(`invalid public URL "${raw}" — expected an http:// or https:// URL`);
  }
  if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
    throw new Error(`invalid public URL "${raw}" — protocol must be http: or https:`);
  }
  if (parsed.username !== '' || parsed.password !== '') {
    throw new Error(`invalid public URL "${raw}" — must not include credentials`);
  }
  if (parsed.search !== '' || parsed.hash !== '') {
    throw new Error(`invalid public URL "${raw}" — must not include a query string or hash`);
  }
  const hostname = normalizeHostname(parsed.hostname);
  if (hostname === '') {
    throw new Error(`invalid public URL "${raw}" — missing hostname`);
  }
  const port = parsed.port === '' ? defaultPortForProtocol(parsed.protocol) : Number(parsed.port);
  if (!Number.isInteger(port) || port < 1 || port > 65535) {
    throw new Error(`invalid public URL "${raw}" — port must be between 1 and 65535`);
  }
  const basePath = normalizeBasePath(parsed.pathname);
  return {
    raw: trimmed,
    protocol: parsed.protocol,
    hostname,
    port,
    basePath,
    origin: parsed.origin,
  };
}

/** Validates an HTTP header name for `--user-header`. */
export function parseUserHeaderName(raw: string): string {
  const trimmed = raw.trim();
  if (trimmed === '' || !HEADER_NAME_PATTERN.test(trimmed)) {
    throw new Error(`invalid user header name "${raw}" — expected a valid HTTP header name`);
  }
  return trimmed;
}

/** Validates a session token value supplied via env var, file, or programmatic option. */
export function validateSessionToken(raw: string, source: string): string {
  if (raw.length === 0) {
    throw new Error(`${source} must not be empty`);
  }
  if (hasControlChars(raw)) {
    throw new Error(`${source} must not contain control characters or newlines`);
  }
  return raw;
}

/** Reads and sanitizes the authenticated user from a proxy-supplied request header (for display and audit logs). */
export function readProxyUser(req: Pick<IncomingMessage, 'headers'>, headerName: string | undefined): string | null {
  if (headerName === undefined || headerName.length === 0) return null;
  const raw = req.headers[headerName.toLowerCase()];
  const value = Array.isArray(raw) ? raw[0] : raw;
  if (typeof value !== 'string') return null;
  const sanitized = stripControlChars(value).trim();
  if (sanitized.length === 0) return null;
  return sanitized.length > MAX_PROXY_USER_LENGTH ? sanitized.slice(0, MAX_PROXY_USER_LENGTH) : sanitized;
}

/**
 * Derives a cookie-safe fixed-length session value deterministically from the server's token.
 * Deterministic derivation keeps existing cookies valid across restarts when the operator supplies
 * a stable token, while ensuring arbitrary characters in `KAFKA_STUDIO_TOKEN` never break cookie syntax.
 */
export function deriveSessionCookieValue(token: string): string {
  return createHmac('sha256', token).update(SESSION_COOKIE_HMAC_LABEL).digest('hex');
}

/**
 * Picks a cookie name scoped to non-default ports so two Studio instances on the same machine
 * (e.g. `127.0.0.1:5757` and `127.0.0.1:5758`, or two local SSH tunnels) do not overwrite each
 * other's browser cookie. Standard-port HTTPS/HTTP public URLs keep the plain cookie name.
 */
export function sessionCookieName(policy?: OriginPolicy): string {
  if (policy === undefined) return SESSION_COOKIE_NAME;
  if (policy.publicUrls && policy.publicUrls.length > 0) {
    const primary = policy.publicUrls[0];
    if (primary === undefined || primary.port === defaultPortForProtocol(primary.protocol)) {
      return SESSION_COOKIE_NAME;
    }
    return `${SESSION_COOKIE_NAME}_${String(primary.port)}`;
  }
  return `${SESSION_COOKIE_NAME}_${String(policy.port)}`;
}

export function parseCookieHeader(header: string | undefined, name: string): string | null {
  if (header === undefined || header.length === 0) return null;
  for (const part of header.split(';')) {
    const eq = part.indexOf('=');
    if (eq === -1) continue;
    if (part.slice(0, eq).trim() === name) {
      const value = part.slice(eq + 1).trim();
      return value.length > 0 ? value : null;
    }
  }
  return null;
}

export function buildSessionCookieHeader(
  token: string,
  options: { readonly basePath?: string; readonly secure: boolean; readonly cookieName?: string },
): string {
  const cookiePath = options.basePath && options.basePath.length > 0 ? options.basePath : '/';
  const name = options.cookieName ?? SESSION_COOKIE_NAME;
  const parts = [`${name}=${deriveSessionCookieValue(token)}`, 'HttpOnly', 'SameSite=Strict', `Path=${cookiePath}`];
  if (options.secure) parts.push('Secure');
  return parts.join('; ');
}

export function buildClearSessionCookieHeader(options: {
  readonly basePath?: string;
  readonly secure: boolean;
  readonly cookieName?: string;
}): string {
  const cookiePath = options.basePath && options.basePath.length > 0 ? options.basePath : '/';
  const name = options.cookieName ?? SESSION_COOKIE_NAME;
  const parts = [`${name}=`, 'HttpOnly', 'SameSite=Strict', `Path=${cookiePath}`, 'Max-Age=0'];
  if (options.secure) parts.push('Secure');
  return parts.join('; ');
}

interface ParsedHostHeader {
  readonly hostname: string;
  readonly port: number | undefined;
}

/** Splits a `Host` header (`example.com:5757`, or the bracketed `[::1]:5757`) into hostname and numeric port. */
function splitHostHeader(value: string): ParsedHostHeader | null {
  const bracketed = /^\[([^\]]+)](?::(\d+))?$/.exec(value);
  let hostname: string;
  let rawPort: string | undefined;
  if (bracketed) {
    hostname = bracketed[1] ?? '';
    rawPort = bracketed[2];
  } else {
    const lastColon = value.lastIndexOf(':');
    if (lastColon === -1) {
      hostname = value;
      rawPort = undefined;
    } else {
      hostname = value.slice(0, lastColon);
      rawPort = value.slice(lastColon + 1);
    }
  }
  if (hostname.length === 0) return null;
  if (rawPort === undefined) return { hostname: normalizeHostname(hostname), port: undefined };
  if (!/^\d+$/.test(rawPort)) return null;
  const port = Number(rawPort);
  if (!Number.isInteger(port) || port < 1 || port > 65535) return null;
  return { hostname: normalizeHostname(hostname), port };
}

export interface OriginPolicy {
  /** The literal address the server was told to bind — `127.0.0.1` by default, or an operator-chosen `--host`. */
  readonly host: string;
  readonly port: number;
  /** Public URLs the browser uses (tunnels, reverse proxies, cloud dev environments). When non-empty, replaces the bind-address allowlist. */
  readonly publicUrls?: readonly PublicUrlEntry[];
}

function hostnameMatches(actual: string, expected: string): boolean {
  const normalizedExpected = normalizeHostname(expected);
  if (actual === normalizedExpected) return true;
  return isLoopbackHost(normalizedExpected) && isLoopbackHost(actual);
}

function hostnameAllowedForBind(hostname: string, policy: OriginPolicy): boolean {
  if (BIND_ALL_HOSTS.has(policy.host)) return true;
  return hostnameMatches(hostname, policy.host);
}

function hostMatchesPublicUrl(parsed: ParsedHostHeader, entry: PublicUrlEntry): boolean {
  if (!hostnameMatches(parsed.hostname, entry.hostname)) return false;
  if (parsed.port !== undefined) return parsed.port === entry.port;
  return entry.port === defaultPortForProtocol(entry.protocol);
}

function originMatchesPublicUrl(origin: URL, entry: PublicUrlEntry): boolean {
  if (origin.protocol !== entry.protocol) return false;
  if (!hostnameMatches(normalizeHostname(origin.hostname), entry.hostname)) return false;
  const port = origin.port === '' ? defaultPortForProtocol(entry.protocol) : Number(origin.port);
  return port === entry.port;
}

function parseOriginUrl(originHeader: string): URL | null {
  try {
    return new URL(originHeader);
  } catch {
    return null;
  }
}

/**
 * `Host` is a mandatory header on every HTTP/1.1+ request, so unlike `Origin` there is no "absent"
 * case to tolerate — a request naming a hostname this server wasn't told to answer for is exactly
 * the DNS-rebinding shape this check exists to catch.
 */
export function isAllowedHostHeader(hostHeader: string | undefined, policy: OriginPolicy): boolean {
  if (hostHeader === undefined || hostHeader.length === 0) return false;
  const parsed = splitHostHeader(hostHeader);
  if (parsed === null) return false;

  if (policy.publicUrls && policy.publicUrls.length > 0) {
    return policy.publicUrls.some((entry) => hostMatchesPublicUrl(parsed, entry));
  }
  if (!hostnameAllowedForBind(parsed.hostname, policy)) return false;
  return (parsed.port ?? 80) === policy.port;
}

/**
 * Browsers omit `Origin` on plain same-origin navigations and on many same-origin `fetch` calls,
 * so its absence is not itself suspicious — `isAllowedHostHeader` is what actually guards against a
 * hostile origin, since `Host` is never omitted. This only rejects an `Origin` that is *present*
 * and wrong.
 */
export function isAllowedOriginHeader(originHeader: string | undefined, policy: OriginPolicy): boolean {
  if (originHeader === undefined || originHeader.length === 0) return true;

  const origin = parseOriginUrl(originHeader);
  if (origin === null) return false;

  if (policy.publicUrls && policy.publicUrls.length > 0) {
    return policy.publicUrls.some((entry) => originMatchesPublicUrl(origin, entry));
  }
  if (origin.protocol !== 'http:') return false;
  if (!hostnameAllowedForBind(normalizeHostname(origin.hostname), policy)) return false;

  const port = origin.port === '' ? 80 : Number(origin.port);
  return port === policy.port;
}

/**
 * Determines whether the session cookie should carry the `Secure` attribute for this request:
 * true whenever the matched public URL uses `https:`.
 */
export function shouldUseSecureCookie(req: Pick<IncomingMessage, 'headers'>, policy: OriginPolicy): boolean {
  if (!policy.publicUrls || policy.publicUrls.length === 0) return false;
  const parsedHost = req.headers.host ? splitHostHeader(req.headers.host) : null;
  const parsedOrigin = req.headers.origin ? parseOriginUrl(req.headers.origin) : null;
  const matched = policy.publicUrls.filter(
    (entry) =>
      (parsedHost === null || hostMatchesPublicUrl(parsedHost, entry)) &&
      (parsedOrigin === null || originMatchesPublicUrl(parsedOrigin, entry)),
  );
  if (matched.length > 0) return matched.some((entry) => entry.protocol === 'https:');
  return policy.publicUrls.every((entry) => entry.protocol === 'https:');
}

/** Reads the token presented via the `x-kafka-studio-token` header. Query-string tokens are never accepted so secrets cannot enter proxy access logs. */
export function readPresentedToken(req: Pick<IncomingMessage, 'headers'>): string | null {
  const header = req.headers[SESSION_TOKEN_HEADER];
  return typeof header === 'string' && header.length > 0 ? header : null;
}

export function isValidToken(
  req: Pick<IncomingMessage, 'headers'>,
  expectedToken: string,
  cookieName = SESSION_COOKIE_NAME,
): boolean {
  const cookieHeader = typeof req.headers.cookie === 'string' ? req.headers.cookie : undefined;
  const cookieValue = parseCookieHeader(cookieHeader, cookieName);
  if (cookieValue !== null && constantTimeEqual(cookieValue, deriveSessionCookieValue(expectedToken))) {
    return true;
  }

  const presented = readPresentedToken(req);
  return presented !== null && constantTimeEqual(presented, expectedToken);
}

export interface AuthFailure {
  readonly status: number;
  readonly code: string;
  readonly message: string;
}

export interface AuthPolicy extends OriginPolicy {
  /** `'token'` (default) requires a session cookie or token header; `'proxy'` delegates auth to a reverse proxy. */
  readonly mode?: AuthMode;
  readonly token: string;
  /** Normalized base path prefix (`''` or `'/kafka'`), used to scope the session cookie's `Path`. */
  readonly basePath?: string;
  /** Optional proxy-supplied user header (e.g. `X-Forwarded-User`) read in `'proxy'` mode. */
  readonly userHeader?: string;
}

/** `/api/*` and the runtime bootstrap file are the only routes carrying anything worth protecting — built assets and `/healthz` need no auth. */
export function requiresAuth(pathname: string): boolean {
  return pathname.startsWith('/api/') || pathname === '/__studio_runtime.json';
}

const ALLOWED_FETCH_SITES: ReadonlySet<string> = new Set(['same-origin', 'none']);

/**
 * Validates `Host`, `Origin`, and `Sec-Fetch-Site` against the active allowlist.
 * When multiple `publicUrls` are configured and both `Host` and `Origin` are present, requires
 * both headers to match the same configured public URL.
 */
export function checkRequestOrigin(req: Pick<IncomingMessage, 'headers'>, policy: OriginPolicy): AuthFailure | null {
  const fetchSite = req.headers['sec-fetch-site'];
  if (typeof fetchSite === 'string' && fetchSite.length > 0 && !ALLOWED_FETCH_SITES.has(fetchSite)) {
    return { status: 403, code: 'forbidden_origin', message: 'cross-origin requests are not allowed' };
  }
  if (!isAllowedHostHeader(req.headers.host, policy) || !isAllowedOriginHeader(req.headers.origin, policy)) {
    return { status: 403, code: 'forbidden_origin', message: 'request origin or host is not allowed' };
  }
  if (policy.publicUrls && policy.publicUrls.length > 1 && req.headers.origin && req.headers.host) {
    const parsedHost = splitHostHeader(req.headers.host);
    const parsedOrigin = parseOriginUrl(req.headers.origin);
    if (
      parsedHost === null ||
      parsedOrigin === null ||
      !policy.publicUrls.some(
        (entry) => hostMatchesPublicUrl(parsedHost, entry) && originMatchesPublicUrl(parsedOrigin, entry),
      )
    ) {
      return { status: 403, code: 'forbidden_origin', message: 'request origin does not match host' };
    }
  }
  return null;
}

/**
 * The one place both non-optional server controls from the security model come together:
 * an origin/host allowlist (DNS-rebinding defense) and session authentication (cookie/token,
 * or delegated proxy mode). Returns `null` when the request may proceed.
 */
export function checkRequestAuth(
  req: Pick<IncomingMessage, 'headers'>,
  url: URL,
  policy: AuthPolicy,
): AuthFailure | null {
  if (!requiresAuth(url.pathname)) return null;

  const originFailure = checkRequestOrigin(req, policy);
  if (originFailure !== null) return originFailure;

  // The session endpoint checks the token or cookie itself (and reports session state on GET).
  if (url.pathname === '/api/auth/session') return null;

  if (policy.mode === 'proxy') return null;

  if (!isValidToken(req, policy.token, sessionCookieName(policy))) {
    return { status: 401, code: 'unauthorized', message: 'missing or invalid session token' };
  }
  return null;
}

/** Appended to the opened URL's hash — never a query string, so it never reaches server access logs or a `Referer` header. */
export function withSessionTokenHash(url: string, token: string): string {
  return `${url}#token=${encodeURIComponent(token)}`;
}

/**
 * A loud, explicit warning when binding to a non-loopback address without an explicit
 * `--public-url` allowlist, or whenever `--auth proxy` binds a non-loopback address (since
 * Host/Origin checks guard browsers, not direct network callers that bypass the reverse proxy).
 */
export function hostSecurityWarning(
  host: string,
  options?: { readonly hasPublicUrl?: boolean; readonly authMode?: AuthMode },
): string | null {
  if (isLoopbackHost(host)) return null;
  if (options?.authMode === 'proxy') {
    return [
      `WARNING: binding to ${host} with --auth proxy disables Studio's own token authentication.`,
      'Host and Origin checks protect browsers, not direct network clients — ensure firewalls or',
      'network policies restrict this port to your authenticating reverse proxy only.',
    ].join(' ');
  }
  if (options?.hasPublicUrl === true) return null;
  return [
    `WARNING: binding to ${host} exposes this server — and whatever Kafka cluster it is`,
    'connected to — to every other host that can reach this machine on the network.',
    'Only do this on a network you trust.',
  ].join(' ');
}
