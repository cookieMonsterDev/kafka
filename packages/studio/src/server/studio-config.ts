import { StudioUsageError } from '../args';
import { normalizeBasePath, parsePublicUrl, parseUserHeaderName, validateSessionToken, type AuthMode } from './auth';

/**
 * The `studio:` section of a `kafka.config.*` file — the same file the rest of this project's
 * tooling already reads, extended with this package's own defaults. An older reader never
 * rejects a file carrying a section it doesn't know about yet, and this one never rejects a key
 * inside `studio:` it doesn't recognize either — both warn, never throw.
 */
export interface StudioFileConfig {
  readonly port?: number;
  readonly host?: string;
  readonly openBrowser?: boolean;
  readonly readOnly?: boolean;
  readonly maxTail?: number;
  readonly publicUrl?: readonly string[];
  readonly basePath?: string;
  readonly auth?: AuthMode;
  readonly userHeader?: string;
}

/** Studio settings resolved from `KAFKA_STUDIO_*` environment variables. */
export interface StudioEnvConfig {
  readonly port?: number;
  readonly host?: string;
  readonly readOnly?: boolean;
  readonly publicUrls?: readonly string[];
  readonly basePath?: string;
  readonly auth?: AuthMode;
  readonly userHeader?: string;
  readonly token?: string;
  readonly tokenFile?: string;
}

const KNOWN_KEYS: ReadonlySet<string> = new Set([
  'port',
  'host',
  'openBrowser',
  'readOnly',
  'maxTail',
  'publicUrl',
  'basePath',
  'auth',
  'userHeader',
  'schemaRegistries',
]);

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function readPort(raw: unknown, warn: (message: string) => void): number | undefined {
  if (raw === undefined) return undefined;
  if (typeof raw === 'number' && Number.isInteger(raw) && raw >= 1 && raw <= 65535) return raw;
  warn('"studio.port" must be an integer between 1 and 65535; ignoring it');
  return undefined;
}

function readHost(raw: unknown, warn: (message: string) => void): string | undefined {
  if (raw === undefined) return undefined;
  if (typeof raw === 'string' && raw.length > 0) return raw;
  warn('"studio.host" must be a non-empty string; ignoring it');
  return undefined;
}

function readBoolean(raw: unknown, key: string, warn: (message: string) => void): boolean | undefined {
  if (raw === undefined) return undefined;
  if (typeof raw === 'boolean') return raw;
  warn(`"studio.${key}" must be a boolean; ignoring it`);
  return undefined;
}

function readMaxTail(raw: unknown, warn: (message: string) => void): number | undefined {
  if (raw === undefined) return undefined;
  if (typeof raw === 'number' && Number.isInteger(raw) && raw > 0) return raw;
  warn('"studio.maxTail" must be a positive integer; ignoring it');
  return undefined;
}

function readPublicUrls(raw: unknown, warn: (message: string) => void): readonly string[] | undefined {
  if (raw === undefined) return undefined;
  const items = typeof raw === 'string' ? [raw] : Array.isArray(raw) ? raw : null;
  if (items === null) {
    warn('"studio.publicUrl" must be a URL string or an array of URL strings; ignoring it');
    return undefined;
  }
  const valid: string[] = [];
  for (const item of items) {
    if (typeof item !== 'string') {
      warn('"studio.publicUrl" entries must be strings; ignoring an invalid entry');
      continue;
    }
    try {
      valid.push(parsePublicUrl(item).raw);
    } catch (error) {
      warn(`"studio.publicUrl": ${error instanceof Error ? error.message : String(error)}; ignoring it`);
    }
  }
  return valid.length > 0 ? valid : undefined;
}

function readBasePath(raw: unknown, warn: (message: string) => void): string | undefined {
  if (raw === undefined) return undefined;
  if (typeof raw !== 'string') {
    warn('"studio.basePath" must be a string; ignoring it');
    return undefined;
  }
  try {
    return normalizeBasePath(raw);
  } catch (error) {
    warn(`"studio.basePath": ${error instanceof Error ? error.message : String(error)}; ignoring it`);
    return undefined;
  }
}

function readAuth(raw: unknown, warn: (message: string) => void): AuthMode | undefined {
  if (raw === undefined) return undefined;
  if (raw === 'token' || raw === 'proxy') return raw;
  warn('"studio.auth" must be "token" or "proxy"; ignoring it');
  return undefined;
}

function readUserHeader(raw: unknown, warn: (message: string) => void): string | undefined {
  if (raw === undefined) return undefined;
  if (typeof raw !== 'string') {
    warn('"studio.userHeader" must be a header name string; ignoring it');
    return undefined;
  }
  try {
    return parseUserHeaderName(raw);
  } catch (error) {
    warn(`"studio.userHeader": ${error instanceof Error ? error.message : String(error)}; ignoring it`);
    return undefined;
  }
}

/**
 * Reads the `studio:` section of a raw, already-loaded config file object. Never throws — an
 * unknown top-level key inside `studio:` (or a known key holding the wrong shape) is reported
 * through `warn` and otherwise ignored, so a config file written for a newer studio still loads
 * under an older one.
 */
export function readStudioSection(
  fileConfig: Record<string, unknown> | null,
  warn: (message: string) => void = () => {},
): StudioFileConfig {
  const raw = fileConfig?.studio;
  if (raw === undefined) return {};
  if (!isPlainObject(raw)) {
    warn('the "studio" section of the config file must be an object; ignoring it');
    return {};
  }

  for (const key of Object.keys(raw)) {
    if (!KNOWN_KEYS.has(key)) {
      warn(`unknown "studio.${key}" in the config file; ignoring it`);
    }
  }

  const port = readPort(raw.port, warn);
  const host = readHost(raw.host, warn);
  const openBrowser = readBoolean(raw.openBrowser, 'openBrowser', warn);
  const readOnly = readBoolean(raw.readOnly, 'readOnly', warn);
  const maxTail = readMaxTail(raw.maxTail, warn);
  const publicUrl = readPublicUrls(raw.publicUrl, warn);
  const basePath = readBasePath(raw.basePath, warn);
  const auth = readAuth(raw.auth, warn);
  const userHeader = readUserHeader(raw.userHeader, warn);

  return {
    ...(port !== undefined ? { port } : {}),
    ...(host !== undefined ? { host } : {}),
    ...(openBrowser !== undefined ? { openBrowser } : {}),
    ...(readOnly !== undefined ? { readOnly } : {}),
    ...(maxTail !== undefined ? { maxTail } : {}),
    ...(publicUrl !== undefined ? { publicUrl } : {}),
    ...(basePath !== undefined ? { basePath } : {}),
    ...(auth !== undefined ? { auth } : {}),
    ...(userHeader !== undefined ? { userHeader } : {}),
  };
}

function parseEnvPort(raw: string | undefined): number | undefined {
  if (raw === undefined || raw.trim() === '') return undefined;
  const trimmed = raw.trim();
  const port = Number.parseInt(trimmed, 10);
  if (!Number.isInteger(port) || port < 1 || port > 65535 || String(port) !== trimmed) {
    throw new StudioUsageError(`invalid KAFKA_STUDIO_PORT value "${raw}" — expected an integer between 1 and 65535`);
  }
  return port;
}

function parseEnvBoolean(raw: string | undefined, name: string): boolean | undefined {
  if (raw === undefined || raw.trim() === '') return undefined;
  const normalized = raw.trim().toLowerCase();
  if (normalized === '1' || normalized === 'true' || normalized === 'yes') return true;
  if (normalized === '0' || normalized === 'false' || normalized === 'no') return false;
  throw new StudioUsageError(`invalid ${name} value "${raw}" — expected true/false or 1/0`);
}

function parseEnvPublicUrls(raw: string | undefined): readonly string[] | undefined {
  if (raw === undefined || raw.trim() === '') return undefined;
  const parts = raw
    .split(',')
    .map((part) => part.trim())
    .filter((part) => part.length > 0);
  if (parts.length === 0) return undefined;
  return parts.map((item) => {
    try {
      return parsePublicUrl(item).raw;
    } catch (error) {
      throw new StudioUsageError(`KAFKA_STUDIO_PUBLIC_URL: ${error instanceof Error ? error.message : String(error)}`);
    }
  });
}

function parseEnvBasePath(raw: string | undefined): string | undefined {
  if (raw === undefined || raw.trim() === '') return undefined;
  try {
    return normalizeBasePath(raw);
  } catch (error) {
    throw new StudioUsageError(`KAFKA_STUDIO_BASE_PATH: ${error instanceof Error ? error.message : String(error)}`);
  }
}

function parseEnvAuth(raw: string | undefined): AuthMode | undefined {
  if (raw === undefined || raw.trim() === '') return undefined;
  const trimmed = raw.trim();
  if (trimmed === 'token' || trimmed === 'proxy') return trimmed;
  throw new StudioUsageError(`invalid KAFKA_STUDIO_AUTH value "${raw}" — expected "token" or "proxy"`);
}

function parseEnvUserHeader(raw: string | undefined): string | undefined {
  if (raw === undefined || raw.trim() === '') return undefined;
  try {
    return parseUserHeaderName(raw);
  } catch (error) {
    throw new StudioUsageError(`KAFKA_STUDIO_USER_HEADER: ${error instanceof Error ? error.message : String(error)}`);
  }
}

function parseEnvToken(raw: string | undefined): string | undefined {
  if (raw === undefined || raw.length === 0) return undefined;
  try {
    return validateSessionToken(raw, 'KAFKA_STUDIO_TOKEN');
  } catch (error) {
    throw new StudioUsageError(error instanceof Error ? error.message : String(error));
  }
}

/**
 * Reads `KAFKA_STUDIO_*` environment variables. Throws {@link StudioUsageError} for malformed values
 * so container and Kubernetes misconfigurations fail loudly at startup.
 */
export function readStudioEnv(env: Readonly<Record<string, string | undefined>>): StudioEnvConfig {
  const port = parseEnvPort(env.KAFKA_STUDIO_PORT);
  const host = env.KAFKA_STUDIO_HOST?.trim() || undefined;
  const readOnly = parseEnvBoolean(env.KAFKA_STUDIO_READ_ONLY, 'KAFKA_STUDIO_READ_ONLY');
  const publicUrls = parseEnvPublicUrls(env.KAFKA_STUDIO_PUBLIC_URL);
  const basePath = parseEnvBasePath(env.KAFKA_STUDIO_BASE_PATH);
  const auth = parseEnvAuth(env.KAFKA_STUDIO_AUTH);
  const userHeader = parseEnvUserHeader(env.KAFKA_STUDIO_USER_HEADER);
  const token = parseEnvToken(env.KAFKA_STUDIO_TOKEN);
  const tokenFile = env.KAFKA_STUDIO_TOKEN_FILE?.trim() || undefined;

  return {
    ...(port !== undefined ? { port } : {}),
    ...(host !== undefined ? { host } : {}),
    ...(readOnly !== undefined ? { readOnly } : {}),
    ...(publicUrls !== undefined ? { publicUrls } : {}),
    ...(basePath !== undefined ? { basePath } : {}),
    ...(auth !== undefined ? { auth } : {}),
    ...(userHeader !== undefined ? { userHeader } : {}),
    ...(token !== undefined ? { token } : {}),
    ...(tokenFile !== undefined ? { tokenFile } : {}),
  };
}
