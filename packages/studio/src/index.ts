import { readFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import type { Socket } from 'node:net';
import { StudioUsageError } from './args';
import {
  generateSessionToken,
  hostSecurityWarning,
  isLoopbackHost,
  normalizeBasePath,
  parsePublicUrl,
  parseUserHeaderName,
  validateSessionToken,
  withSessionTokenHash,
  type AuthMode,
  type AuthPolicy,
  type PublicUrlEntry,
} from './server/auth';
import { createStudioServer } from './server/create-server';
import { createDevMiddleware } from './server/dev';
import { AdminPool } from './server/kafka/admin-pool';
import { createKafkaClient, resolveStudioConnectionConfig } from './server/kafka/connection';
import { StudioEventBus } from './server/kafka/events';
import type { MessageConsumerFactory } from './server/kafka/messages';
import { BurstJobManager, ProducerPool } from './server/kafka/produce';
import { openBrowser, formatBanner } from './server/open-browser';
import { resolvePort } from './server/port';
import { registerAuthRoutes } from './server/routes/auth';
import { registerClusterRoutes } from './server/routes/cluster';
import { registerEventRoutes } from './server/routes/events';
import { registerGroupRoutes } from './server/routes/groups';
import { registerHealthRoutes } from './server/routes/health';
import { registerMessageRoutes } from './server/routes/messages';
import { registerProduceRoutes } from './server/routes/produce';
import { registerProfileRoutes } from './server/routes/profiles';
import { registerSettingsRoutes } from './server/routes/settings';
import { registerStreamRoutes } from './server/routes/streams';
import { registerTerminalRoutes } from './server/routes/terminal';
import { registerTopicRoutes } from './server/routes/topics';
import { registerDebugRoutes } from './server/routes/debug';
import { StudioSchemaRegistry } from './server/kafka/schema-registry';
import { Router } from './server/router';
import { createStaticHandler } from './server/static';
import { StreamHub } from './server/stream-hub';
import { readStudioEnv, readStudioSection } from './server/studio-config';
import type { Runtime } from './runtime';
import { readOwnVersion } from './version';

export { StudioUsageError };
export type { AuthMode };

export interface StudioOptions {
  readonly port?: number;
  readonly host?: string;
  /** `undefined` defers to `BROWSER`/the platform default; `'none'` disables opening entirely. */
  readonly browser?: string;
  readonly readOnly?: boolean;
  /** Public URLs browsers use (tunnels, reverse proxies, cloud dev environments). */
  readonly publicUrls?: readonly string[];
  /** Path prefix under which Studio is served (e.g. `'/kafka/'`). */
  readonly basePath?: string;
  /** Authentication mode: `'token'` (default) or `'proxy'` (requires `publicUrls`). */
  readonly auth?: AuthMode;
  /** Request header carrying the authenticated user in `'proxy'` mode (e.g. `'X-Forwarded-User'`). */
  readonly userHeader?: string;
  /** Explicit session token (for library callers or tests); overrides `tokenFile` and `KAFKA_STUDIO_TOKEN`. */
  readonly token?: string;
  /** Path to a file containing the session token (trailing newlines trimmed). */
  readonly tokenFile?: string;
}

export interface StudioHandle {
  readonly url: string;
  readonly host: string;
  readonly port: number;
  /** Normalized base path prefix (`''` for root, or `'/kafka'`). */
  readonly basePath: string;
  /**
   * The session token — exposed for callers embedding the studio as a library (and for tests);
   * an interactive user gets it via the opened URL's hash or signs in with a configured token.
   * Empty string when `auth` is `'proxy'`.
   */
  readonly token: string;
  stop(): Promise<void>;
}

const DEFAULT_HOST = '127.0.0.1';
/** Applied when `studio.maxTail` is unset in the config file — see `server/kafka/tail.ts`. */
const DEFAULT_MAX_TAIL = 1000;
const MIN_RECOMMENDED_TOKEN_LENGTH = 16;

function parseConfiguredPublicUrls(rawUrls: readonly string[]): readonly PublicUrlEntry[] {
  return rawUrls.map((raw) => {
    try {
      return parsePublicUrl(raw);
    } catch (error) {
      throw new StudioUsageError(error instanceof Error ? error.message : String(error));
    }
  });
}

function resolveBasePath(explicit: string | undefined, publicUrls: readonly PublicUrlEntry[]): string {
  let normalizedExplicit: string | undefined;
  if (explicit !== undefined) {
    try {
      normalizedExplicit = normalizeBasePath(explicit);
    } catch (error) {
      throw new StudioUsageError(error instanceof Error ? error.message : String(error));
    }
  }

  const publicPaths = new Set(publicUrls.map((entry) => entry.basePath));
  if (publicPaths.size > 1) {
    throw new StudioUsageError(
      'all --public-url values must share the same path prefix (a single Studio instance serves one base path)',
    );
  }
  const publicPath = publicUrls[0]?.basePath ?? '';

  if (normalizedExplicit !== undefined && publicPath !== '' && normalizedExplicit !== publicPath) {
    throw new StudioUsageError(
      `--base-path "${normalizedExplicit}" conflicts with the path "${publicPath}" in --public-url`,
    );
  }
  return normalizedExplicit ?? publicPath;
}

async function readTokenFromFile(filePath: string): Promise<string> {
  let contents: string;
  try {
    contents = await readFile(filePath, 'utf8');
  } catch (error) {
    const reason = error instanceof Error ? error.message : String(error);
    throw new StudioUsageError(`could not read token file "${filePath}": ${reason}`);
  }
  const trimmed = contents.trim();
  try {
    return validateSessionToken(trimmed, `token file "${filePath}"`);
  } catch (error) {
    throw new StudioUsageError(error instanceof Error ? error.message : String(error));
  }
}

async function resolveSessionToken(
  options: StudioOptions,
  envTokenFile: string | undefined,
  envToken: string | undefined,
  stderr: Runtime['stderr'],
): Promise<{ readonly token: string; readonly configured: boolean }> {
  let token: string | undefined;
  let configured = false;

  if (options.token !== undefined) {
    try {
      token = validateSessionToken(options.token, 'token option');
    } catch (error) {
      throw new StudioUsageError(error instanceof Error ? error.message : String(error));
    }
    configured = true;
  } else if (options.tokenFile !== undefined) {
    token = await readTokenFromFile(options.tokenFile);
    configured = true;
  } else if (envTokenFile !== undefined) {
    token = await readTokenFromFile(envTokenFile);
    configured = true;
  } else if (envToken !== undefined) {
    token = envToken;
    configured = true;
  } else {
    token = generateSessionToken();
  }

  if (configured && token.length < MIN_RECOMMENDED_TOKEN_LENGTH) {
    stderr.write(
      `kafka-studio: WARNING: configured session token is shorter than ${String(MIN_RECOMMENDED_TOKEN_LENGTH)} characters; use a high-entropy secret for shared deployments.\n`,
    );
  }
  return { token, configured };
}

function formatHostForUrl(host: string): string {
  return host.includes(':') && !host.startsWith('[') ? `[${host}]` : host;
}

/**
 * Starts the studio server: resolves the config file, environment variables, a port, and the route
 * table, wires up static (or, in dev mode, Vite middleware) serving, listens, opens a browser, and
 * prints the startup banner. The returned handle's `stop()` is the one real shutdown path — there
 * is no implicit cleanup on process exit, so a caller embedding this as a library is responsible
 * for calling it.
 */
export async function startStudio(options: StudioOptions, runtime: Runtime): Promise<StudioHandle> {
  const connection = await resolveStudioConnectionConfig({ cwd: runtime.cwd, env: runtime.env });
  const studioConfig = readStudioSection(connection.fileConfig, (message) =>
    runtime.stderr.write(`kafka-studio: ${message}\n`),
  );
  const studioEnv = readStudioEnv(runtime.env);

  const host = options.host ?? studioEnv.host ?? studioConfig.host ?? DEFAULT_HOST;
  const readOnly = options.readOnly ?? studioEnv.readOnly ?? studioConfig.readOnly ?? false;
  const browser = options.browser ?? (studioConfig.openBrowser === false ? 'none' : undefined);
  const requestedPort = options.port ?? studioEnv.port ?? studioConfig.port;

  const rawPublicUrls = options.publicUrls ?? studioEnv.publicUrls ?? studioConfig.publicUrl ?? [];
  const publicUrls = parseConfiguredPublicUrls(rawPublicUrls);
  const basePath = resolveBasePath(options.basePath ?? studioEnv.basePath ?? studioConfig.basePath, publicUrls);

  const authMode: AuthMode = options.auth ?? studioEnv.auth ?? studioConfig.auth ?? 'token';
  // Ignore lower-precedence userHeader settings when a higher-precedence auth override selects 'token'.
  const rawUserHeader =
    authMode === 'proxy'
      ? (options.userHeader ?? studioEnv.userHeader ?? studioConfig.userHeader)
      : (options.userHeader ??
        (options.auth === undefined ? studioEnv.userHeader : undefined) ??
        (options.auth === undefined && studioEnv.auth === undefined ? studioConfig.userHeader : undefined));
  let userHeader: string | undefined;
  if (rawUserHeader !== undefined) {
    try {
      userHeader = parseUserHeaderName(rawUserHeader);
    } catch (error) {
      throw new StudioUsageError(error instanceof Error ? error.message : String(error));
    }
  }

  if (authMode === 'proxy') {
    if (publicUrls.length === 0) {
      throw new StudioUsageError(
        '--auth proxy requires --public-url (or KAFKA_STUDIO_PUBLIC_URL / studio.publicUrl) so Host and Origin checks stay active',
      );
    }
    if (options.token !== undefined || options.tokenFile !== undefined) {
      throw new StudioUsageError('--token-file cannot be used with --auth proxy');
    }
  } else if (userHeader !== undefined) {
    throw new StudioUsageError('--user-header requires --auth proxy');
  }

  const resolvedToken =
    authMode === 'proxy'
      ? { token: '', configured: false }
      : await resolveSessionToken(options, studioEnv.tokenFile, studioEnv.token, runtime.stderr);

  const port = await resolvePort({ host, requestedPort });
  const startedAt = runtime.now();
  const version = readOwnVersion(import.meta.url);

  const hostWarning = hostSecurityWarning(host, { hasPublicUrl: publicUrls.length > 0, authMode });
  if (hostWarning !== null) runtime.stderr.write(`kafka-studio: ${hostWarning}\n`);
  if (authMode === 'token' && !resolvedToken.configured && publicUrls.length > 0 && !isLoopbackHost(host)) {
    runtime.stderr.write(
      'kafka-studio: note: no --token-file or KAFKA_STUDIO_TOKEN is set; the generated token is printed to stdout and changes on every restart.\n',
    );
  }

  const authPolicy: AuthPolicy = {
    mode: authMode,
    host,
    port,
    token: resolvedToken.token,
    basePath,
    ...(publicUrls.length > 0 ? { publicUrls } : {}),
    ...(userHeader !== undefined ? { userHeader } : {}),
  };

  const events = new StudioEventBus();
  const pool = new AdminPool((profileName) => createKafkaClient(connection, profileName));
  const producers = new ProducerPool((profileName) => createKafkaClient(connection, profileName));
  const jobs = new BurstJobManager((sent) => events.publish({ kind: 'produce', partition: null, ...sent }));
  const messageConsumers: MessageConsumerFactory = (profileName) => ({
    consumer: () => createKafkaClient(connection, profileName).consumer({}),
  });
  let activeProfile: string | null = null;

  const streams = new StreamHub();
  const router = new Router();
  registerAuthRoutes(router, authPolicy);
  registerDebugRoutes(router, {
    pool,
    producers,
    consumerFactory: messageConsumers,
    connection,
    registry: new StudioSchemaRegistry(connection),
    getActiveProfile: () => activeProfile,
  });
  registerHealthRoutes(router, { version, readOnly, host, port, startedAt });
  registerClusterRoutes(router, { pool, getActiveProfile: () => activeProfile });
  registerProfileRoutes(router, {
    connection,
    pool,
    producers,
    getActiveProfile: () => activeProfile,
    setActiveProfile: (profile) => {
      activeProfile = profile;
    },
  });
  registerTopicRoutes(router, { pool, getActiveProfile: () => activeProfile });
  registerProduceRoutes(router, { producers, jobs, events, streams, getActiveProfile: () => activeProfile });
  registerMessageRoutes(router, {
    pool,
    consumerFactory: messageConsumers,
    maxTail: studioConfig.maxTail ?? DEFAULT_MAX_TAIL,
    events,
    streams,
    getActiveProfile: () => activeProfile,
  });
  registerGroupRoutes(router, { pool, getActiveProfile: () => activeProfile });
  registerEventRoutes(router, { events, streams });
  registerStreamRoutes(router, streams);
  registerSettingsRoutes(router, { pool, getActiveProfile: () => activeProfile });

  const terminals = registerTerminalRoutes(router, {
    connection,
    pool,
    readOnly,
    producers,
    consumerFactory: messageConsumers,
    events,
    streams,
    getActiveProfile: () => activeProfile,
  });

  const webRoot = fileURLToPath(new URL('./web/', import.meta.url));
  const dev = runtime.env.KAFKA_STUDIO_DEV === '1' ? await createDevMiddleware(webRoot, { basePath }) : undefined;
  const fallback = dev?.middleware ?? createStaticHandler(webRoot, { basePath });

  const server = createStudioServer({
    router,
    fallback,
    liveReloadOrigin: dev?.liveReloadOrigin,
    readOnly,
    basePath,
    auth: authPolicy,
    ...(authMode === 'proxy'
      ? {
          onAudit: (entry) => {
            runtime.stderr.write(
              `kafka-studio: audit timestamp=${runtime.now().toISOString()} user=${JSON.stringify(entry.user ?? 'anonymous')} method=${entry.method} path=${JSON.stringify(entry.path)} status=${String(entry.status)}\n`,
            );
          },
        }
      : {}),
  });
  // Bun can leave SSE sockets open after closeAllConnections(); own them explicitly on both runtimes.
  const sockets = new Set<Socket>();
  server.on('connection', (socket) => {
    sockets.add(socket);
    socket.once('close', () => sockets.delete(socket));
  });

  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(port, host, () => resolve());
  });

  const bindUrl = `http://${formatHostForUrl(host)}:${String(port)}${basePath}/`;
  const url = publicUrls[0] !== undefined ? `${publicUrls[0].origin}${basePath}/` : bindUrl;
  const printableUrl =
    authMode === 'token' && !resolvedToken.configured ? withSessionTokenHash(url, resolvedToken.token) : url;
  runtime.stdout.write(
    `${formatBanner({
      url: printableUrl,
      readOnly,
      authMode,
      userHeader,
      tokenConfigured: resolvedToken.configured,
    })}\n`,
  );
  void openBrowser(printableUrl, browser, { env: runtime.env, platform: runtime.platform });

  async function stop(): Promise<void> {
    streams.dispose();
    terminals.dispose();
    jobs.cancelAll();
    const closed = new Promise<void>((resolve, reject) => server.close((error) => (error ? reject(error) : resolve())));
    // `close()` alone waits for every open socket: SSE streams never end on their own, and idle
    // keep-alive connections can linger until they time out.
    for (const socket of sockets) socket.destroy();
    await closed;
    await dev?.close();
    await pool.disposeAll();
    await producers.disposeAll();
  }

  return { url, host, port, basePath, token: resolvedToken.token, stop };
}
