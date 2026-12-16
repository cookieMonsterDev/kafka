import { parseArgs } from 'node:util';
import { normalizeBasePath, parsePublicUrl, parseUserHeaderName, type AuthMode } from './server/auth';

export class StudioUsageError extends Error {
  override readonly name = 'StudioUsageError';
}

export interface StudioArgs {
  readonly scenario?: string;
  readonly profile?: string;
  readonly port?: number;
  readonly host?: string;
  /** `undefined` defers to `BROWSER`/the platform default; `'none'` disables opening entirely. */
  readonly browser?: string;
  readonly readOnly: boolean;
  readonly publicUrls?: readonly string[];
  readonly basePath?: string;
  readonly auth?: AuthMode;
  readonly userHeader?: string;
  readonly tokenFile?: string;
  readonly help: boolean;
  readonly version: boolean;
}

function coercePort(raw: string): number {
  const port = Number.parseInt(raw, 10);
  if (!Number.isInteger(port) || port < 1 || port > 65535 || String(port) !== raw.trim()) {
    throw new StudioUsageError(`invalid --port value "${raw}" — expected an integer between 1 and 65535`);
  }
  return port;
}

function coerceAuthMode(raw: string): AuthMode {
  const trimmed = raw.trim();
  if (trimmed === 'token' || trimmed === 'proxy') return trimmed;
  throw new StudioUsageError(`invalid --auth value "${raw}" — expected "token" or "proxy"`);
}

function coercePublicUrls(values: readonly string[]): readonly string[] {
  return values.map((raw) => {
    try {
      return parsePublicUrl(raw).raw;
    } catch (error) {
      throw new StudioUsageError(error instanceof Error ? error.message : String(error));
    }
  });
}

function coerceBasePath(raw: string): string {
  try {
    return normalizeBasePath(raw);
  } catch (error) {
    throw new StudioUsageError(error instanceof Error ? error.message : String(error));
  }
}

function coerceUserHeader(raw: string): string {
  try {
    return parseUserHeaderName(raw);
  } catch (error) {
    throw new StudioUsageError(error instanceof Error ? error.message : String(error));
  }
}

function coerceTokenFile(raw: string): string {
  const trimmed = raw.trim();
  if (trimmed.length === 0) {
    throw new StudioUsageError('invalid --token-file value — path must not be empty');
  }
  return trimmed;
}

/** Parses `kafka-studio`'s flat flag set. Throws {@link StudioUsageError} for anything a user got wrong. */
export function parseStudioArgs(argv: readonly string[]): StudioArgs {
  let raw: ReturnType<typeof parseArgs>;
  try {
    raw = parseArgs({
      args: argv,
      options: {
        scenario: { type: 'string' },
        profile: { type: 'string' },
        port: { type: 'string', short: 'p' },
        host: { type: 'string' },
        browser: { type: 'string' },
        'no-browser': { type: 'boolean' },
        'read-only': { type: 'boolean' },
        'public-url': { type: 'string', multiple: true },
        'base-path': { type: 'string' },
        auth: { type: 'string' },
        'user-header': { type: 'string' },
        'token-file': { type: 'string' },
        help: { type: 'boolean', short: 'h' },
        version: { type: 'boolean', short: 'v' },
      },
      allowPositionals: false,
      strict: true,
    });
  } catch (error) {
    throw new StudioUsageError(error instanceof Error ? error.message : String(error));
  }

  const values = raw.values as {
    scenario?: string;
    profile?: string;
    port?: string;
    host?: string;
    browser?: string;
    'no-browser'?: boolean;
    'read-only'?: boolean;
    'public-url'?: string[];
    'base-path'?: string;
    auth?: string;
    'user-header'?: string;
    'token-file'?: string;
    help?: boolean;
    version?: boolean;
  };
  const browser = values.browser ?? (values['no-browser'] === true ? 'none' : undefined);
  const auth = values.auth !== undefined ? coerceAuthMode(values.auth) : undefined;
  const publicUrls = values['public-url'] !== undefined ? coercePublicUrls(values['public-url']) : undefined;
  const basePath = values['base-path'] !== undefined ? coerceBasePath(values['base-path']) : undefined;
  const userHeader = values['user-header'] !== undefined ? coerceUserHeader(values['user-header']) : undefined;
  const tokenFile = values['token-file'] !== undefined ? coerceTokenFile(values['token-file']) : undefined;

  if (values.profile !== undefined && values.scenario === undefined)
    throw new StudioUsageError('--profile requires --scenario');
  if (values.scenario !== undefined && values['read-only'] === true)
    throw new StudioUsageError('--scenario produces events and cannot run with --read-only');
  if (auth === 'proxy' && tokenFile !== undefined)
    throw new StudioUsageError('--token-file cannot be used with --auth proxy');
  if (auth === 'token' && userHeader !== undefined) throw new StudioUsageError('--user-header requires --auth proxy');

  return {
    ...(values.scenario !== undefined ? { scenario: values.scenario } : {}),
    ...(values.profile !== undefined ? { profile: values.profile } : {}),
    ...(values.port !== undefined ? { port: coercePort(values.port) } : {}),
    ...(values.host !== undefined ? { host: values.host } : {}),
    ...(browser !== undefined ? { browser } : {}),
    ...(publicUrls !== undefined ? { publicUrls } : {}),
    ...(basePath !== undefined ? { basePath } : {}),
    ...(auth !== undefined ? { auth } : {}),
    ...(userHeader !== undefined ? { userHeader } : {}),
    ...(tokenFile !== undefined ? { tokenFile } : {}),
    readOnly: values['read-only'] === true,
    help: values.help === true,
    version: values.version === true,
  };
}

export function usageText(): string {
  return `Usage: kafka-studio [options]

Launches a web UI for inspecting and driving a Kafka cluster.

Options:
      --scenario <file>      run an exported scenario headlessly and exit (0 pass, 1 fail)
      --profile <name>       configured profile for --scenario
  -p, --port <number>        port to listen on (default: first free port in 5757-5807)
      --host <address>       address to bind (default: 127.0.0.1)
      --public-url <url>     public URL browsers use (repeatable; sets Host/Origin allowlist)
      --base-path <path>     URL path prefix when hosted under a subpath (e.g. /kafka/)
      --auth <token|proxy>   authentication mode (default: token; proxy requires --public-url)
      --user-header <name>   request header carrying the user in --auth proxy mode
      --token-file <path>    read the session token from a file instead of generating one
      --browser <cmd>        browser command to open, or "none" to disable
      --no-browser           shorthand for --browser none
      --read-only            reject mutating API requests with 403
  -h, --help                 print this message
  -v, --version              print the installed version

Environment variables (overridden by flags, overriding kafka.config.*):
  KAFKA_STUDIO_HOST, KAFKA_STUDIO_PORT, KAFKA_STUDIO_READ_ONLY,
  KAFKA_STUDIO_PUBLIC_URL, KAFKA_STUDIO_BASE_PATH, KAFKA_STUDIO_AUTH,
  KAFKA_STUDIO_USER_HEADER, KAFKA_STUDIO_TOKEN, KAFKA_STUDIO_TOKEN_FILE
`;
}
