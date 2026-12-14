import { platform } from 'node:os';
import type { Runtime } from '../../runtime';

interface StudioModule {
  startStudio(
    options: {
      port?: number;
      host?: string;
      browser?: string;
      readOnly?: boolean;
      publicUrls?: readonly string[];
      basePath?: string;
      auth?: 'token' | 'proxy';
      userHeader?: string;
      tokenFile?: string;
    },
    runtime: Pick<Runtime, 'argv' | 'cwd' | 'env' | 'stdout' | 'stderr' | 'now' | 'exit' | 'signal'> & {
      platform: string;
    },
  ): Promise<{ stop(): Promise<void> }>;
}
import type { CommandSpec } from '../../args/define';
import { EXIT_CODES } from '../../errors/exit-codes';

/**
 * Not a string literal at the `import()` call site below — see there for why. Kept in one place so
 * the install hint can never drift from the specifier actually being resolved.
 */
const STUDIO_PACKAGE = '@cookiemonsterdev/kafka-studio';

const MODULE_NOT_FOUND_CODES = new Set(['ERR_MODULE_NOT_FOUND', 'MODULE_NOT_FOUND']);

/**
 * Checked against `error` itself and, once, its `.cause` — some loaders (and this command's own
 * test suite, which mocks the dynamic import) wrap the original resolution error rather than
 * throwing it directly, so the code the caller actually needs to see would otherwise be hidden a
 * layer down.
 */
function isModuleNotFoundError(error: unknown): boolean {
  const codeOf = (value: unknown): unknown =>
    typeof value === 'object' && value !== null ? (value as { code?: unknown }).code : undefined;
  if (typeof error !== 'object' || error === null) return false;
  if (MODULE_NOT_FOUND_CODES.has(codeOf(error) as string)) return true;
  return MODULE_NOT_FOUND_CODES.has(codeOf((error as { cause?: unknown }).cause) as string);
}

function isStudioUsageError(error: unknown): error is Error {
  return error instanceof Error && error.name === 'StudioUsageError';
}

function waitForAbort(signal: AbortSignal): Promise<void> {
  if (signal.aborted) return Promise.resolve();
  return new Promise((resolve) => signal.addEventListener('abort', () => resolve(), { once: true }));
}

export const studioCommand: CommandSpec = {
  path: ['studio'],
  summary: 'Launch the web UI for browsing and driving the cluster',
  handlesSignal: true,
  flags: [
    { name: 'port', type: 'number', alias: 'p', brief: 'port to listen on (default: first free port in 5757-5807)' },
    { name: 'host', type: 'string', brief: 'address to bind (default: 127.0.0.1)' },
    {
      name: 'public-url',
      type: 'string',
      multiple: true,
      brief: 'public URL browsers use (repeatable; sets Host/Origin allowlist)',
    },
    { name: 'base-path', type: 'string', brief: 'URL path prefix when hosted under a subpath (e.g. /kafka/)' },
    {
      name: 'auth',
      type: 'enum',
      values: ['token', 'proxy'],
      brief: 'authentication mode (default: token; proxy requires --public-url)',
    },
    { name: 'user-header', type: 'string', brief: 'request header carrying the user in --auth proxy mode' },
    { name: 'token-file', type: 'string', brief: 'read the session token from a file instead of generating one' },
    { name: 'browser', type: 'string', brief: 'browser command to open, or "none" to disable' },
    { name: 'no-browser', type: 'boolean', brief: 'shorthand for --browser none' },
    { name: 'read-only', type: 'boolean', brief: 'reject mutating API requests with 403' },
  ],
  examples: [
    'studio',
    'studio --read-only',
    'studio --port 5757 --browser none',
    'studio --public-url http://localhost:15790 --no-browser',
  ],
  // Studio resolves at runtime so the CLI can also be used without the UI installed.
  exitCodes: [EXIT_CODES.ok, EXIT_CODES.operationFailed, EXIT_CODES.usage],
  async run({ runtime, flags }) {
    if (typeof flags.port === 'number' && !Number.isInteger(flags.port)) {
      runtime.stderr.write(`kafka studio: --port must be an integer, got "${String(flags.port)}"\n`);
      return EXIT_CODES.usage;
    }

    let studio: StudioModule;
    try {
      // Leave resolution to runtime: Studio depends on the embedded CLI, so a static dependency
      // in the reverse direction would create a workspace and publish dependency cycle.
      studio = (await import(STUDIO_PACKAGE)) as StudioModule;
    } catch (error) {
      if (!isModuleNotFoundError(error)) throw error;
      runtime.stderr.write(
        `kafka studio: "${STUDIO_PACKAGE}" is not installed.\n` +
          `Install it alongside the CLI to use this command:\n\n` +
          `  npm install --global ${STUDIO_PACKAGE}\n`,
      );
      return EXIT_CODES.operationFailed;
    }

    const browser =
      typeof flags.browser === 'string' ? flags.browser : flags['no-browser'] === true ? 'none' : undefined;
    const publicUrls = Array.isArray(flags['public-url'])
      ? (flags['public-url'] as unknown[]).filter((item): item is string => typeof item === 'string')
      : undefined;
    const auth = flags.auth === 'token' || flags.auth === 'proxy' ? flags.auth : undefined;

    let handle: { stop(): Promise<void> };
    try {
      handle = await studio.startStudio(
        {
          ...(typeof flags.port === 'number' ? { port: flags.port } : {}),
          ...(typeof flags.host === 'string' ? { host: flags.host } : {}),
          ...(browser !== undefined ? { browser } : {}),
          ...(flags['read-only'] === true ? { readOnly: true } : {}),
          ...(publicUrls !== undefined && publicUrls.length > 0 ? { publicUrls } : {}),
          ...(typeof flags['base-path'] === 'string' ? { basePath: flags['base-path'] } : {}),
          ...(auth !== undefined ? { auth } : {}),
          ...(typeof flags['user-header'] === 'string' ? { userHeader: flags['user-header'] } : {}),
          ...(typeof flags['token-file'] === 'string' ? { tokenFile: flags['token-file'] } : {}),
        },
        {
          argv: runtime.argv,
          cwd: runtime.cwd,
          env: runtime.env,
          // `node:os`'s `platform()`, not the global `process.platform` — this file is covered by
          // the same `no-restricted-globals` rule as the rest of this package's commands.
          platform: platform(),
          stdout: runtime.stdout,
          stderr: runtime.stderr,
          now: () => runtime.now(),
          exit: (code: number) => runtime.exit(code),
          signal: runtime.signal,
        },
      );
    } catch (error) {
      if (isStudioUsageError(error)) {
        runtime.stderr.write(`kafka studio: ${error.message}\n`);
        return EXIT_CODES.usage;
      }
      throw error;
    }

    // Blocks until Ctrl-C/SIGTERM, same as `kafka-studio` run standalone — `main.ts` re-checks
    // `runtime.signal` once this resolves and reports the interruption as its own exit code, so
    // returning `ok` here is what a clean shutdown reports as.
    await waitForAbort(runtime.signal);
    await handle.stop();

    return EXIT_CODES.ok;
  },
};
