import { StudioUsageError, parseStudioArgs, usageText } from './args';
import { EXIT_CODES, exitCodeForSignal } from './exit-codes';
import { startStudio, type StudioHandle } from './index';
import type { Runtime } from './runtime';
import { runScenarioFile } from './scenario-cli';
import { readOwnVersion } from './version';

function waitForAbort(signal: AbortSignal): Promise<void> {
  if (signal.aborted) return Promise.resolve();
  return new Promise((resolve) => signal.addEventListener('abort', () => resolve(), { once: true }));
}

/**
 * The whole program as a pure function of a {@link Runtime}: parse `argv`, either print help/the
 * version and return immediately, or start the server and block until `SIGINT`/`SIGTERM`, then
 * shut it down cleanly. Never throws for anything a user could cause — only a genuine bug escapes.
 */
export async function main(runtime: Runtime): Promise<number> {
  if (runtime.signal.aborted) return exitCodeForSignal(runtime.signal.reason);

  let options;
  try {
    options = parseStudioArgs(runtime.argv);
  } catch (error) {
    if (error instanceof StudioUsageError) {
      runtime.stderr.write(`kafka-studio: ${error.message}\n`);
      return EXIT_CODES.usage;
    }
    throw error;
  }

  if (options.help) {
    runtime.stdout.write(usageText());
    return EXIT_CODES.ok;
  }

  if (options.version) {
    runtime.stdout.write(`${readOwnVersion(import.meta.url)}\n`);
    return EXIT_CODES.ok;
  }

  if (options.scenario !== undefined) {
    try {
      const code = await runScenarioFile(options.scenario, options.profile ?? null, runtime);
      return runtime.signal.aborted ? exitCodeForSignal(runtime.signal.reason) : code;
    } catch (error) {
      runtime.stderr.write(`kafka-studio: ${error instanceof Error ? error.message : 'Scenario failed'}\n`);
      return runtime.signal.aborted ? exitCodeForSignal(runtime.signal.reason) : 1;
    }
  }

  let studio: StudioHandle;
  try {
    studio = await startStudio(
      {
        ...(options.port !== undefined ? { port: options.port } : {}),
        ...(options.host !== undefined ? { host: options.host } : {}),
        ...(options.browser !== undefined ? { browser: options.browser } : {}),
        // Only pass readOnly when explicitly flagged on the CLI so KAFKA_STUDIO_READ_ONLY and
        // studio.readOnly in kafka.config.* can take effect when --read-only is omitted.
        ...(options.readOnly ? { readOnly: true } : {}),
        ...(options.publicUrls !== undefined ? { publicUrls: options.publicUrls } : {}),
        ...(options.basePath !== undefined ? { basePath: options.basePath } : {}),
        ...(options.auth !== undefined ? { auth: options.auth } : {}),
        ...(options.userHeader !== undefined ? { userHeader: options.userHeader } : {}),
        ...(options.tokenFile !== undefined ? { tokenFile: options.tokenFile } : {}),
      },
      runtime,
    );
  } catch (error) {
    if (error instanceof StudioUsageError) {
      runtime.stderr.write(`kafka-studio: ${error.message}\n`);
      return EXIT_CODES.usage;
    }
    throw error;
  }

  await waitForAbort(runtime.signal);
  await studio.stop();

  return exitCodeForSignal(runtime.signal.reason);
}
