# @cookiemonsterdev/kafka-studio

<p>
  <a href="https://github.com/cookieMonsterDev/kafka/actions/workflows/ci.yml"><img src="https://github.com/cookieMonsterDev/kafka/actions/workflows/ci.yml/badge.svg?branch=develop" alt="CI" /></a>
  <a href="https://www.npmjs.com/package/@cookiemonsterdev/kafka-studio"><img src="https://img.shields.io/npm/v/@cookiemonsterdev/kafka-studio.svg" alt="npm" /></a>
  <a href="../../LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue.svg" alt="MIT License" /></a>
</p>

A local web UI for inspecting and interacting with an Apache Kafka cluster — browse and manage
topics, tail and produce messages, inspect consumer groups, and watch a live view of traffic
moving through the cluster. Launched from the command line and served on `localhost`, in the
spirit of Prisma Studio. Built on top of
[`@cookiemonsterdev/kafka-core`](../core/README.md) and
[`@cookiemonsterdev/kafka-config`](../config/README.md), and lives in the
[kafka monorepo](https://github.com/cookieMonsterDev/kafka).

**Status:** early — the CLI, HTTP server, and web shell run end to end. The studio can browse,
create and configure topics; produce messages (single sends and rate-limited bursts); browse and
tail live messages; inspect consumer groups (members, per-partition lag, offset reset, deletion),
share groups, and streams groups (subtopologies, members, and tasks); render a live topology board
of cluster activity; and browse read-only ACL, client quota, and transaction state on the **Security & quotas** page. A command palette (`⌘K`/`Ctrl+K`) jumps to pages, topics, and consumer groups, switches profiles, and runs quick actions. Every
session is authenticated (see [Security](#security)), and `--read-only` is enforced by the server,
not just hidden in the UI. Launchable standalone (`kafka-studio`, this package's own `bin`) or as
`kafka studio` from [`@cookiemonsterdev/kafka-cli`](../cli/README.md), which resolves this package
at runtime and prints an install hint if it isn't present. Not published to npm; install and usage
instructions will follow.

## Contents

- [Local development](#local-development)
- [Local Kafka with Docker](#local-kafka-with-docker)
- [Kafka terminal](#kafka-terminal)
- [Security](#security)
- [Tests](#tests)
- [Contributing](#contributing)
- [License](#license)

## Local development

From the workspace root:

```sh
pnpm --filter @cookiemonsterdev/kafka-studio... build
node packages/studio/dist/bin.js
```

`build` produces the server bundle (`dist/`), the browser SPA (`dist/web/`), and the documentation
demo (`dist/demo/`, not published to npm). Run `node packages/studio/dist/bin.js --help` for the
flag list (port, host, browser, read-only mode).

The demo is the same SPA built by `vite.demo.config.ts` with `src/web/demo/main.tsx` as its entry. It
replaces `fetch` and `EventSource` with an in-page fake cluster (`src/web/demo/backend/`) that
answers the studio API from sample data, so it needs no server or broker. The documentation site
publishes it at `/studio-demo/` and embeds it on the Studio introduction page. A change to an API
route or contract the UI depends on needs a matching change in `src/web/demo/backend/demo-api.ts`;
endpoints the demo does not simulate answer `501`.

The studio needs Node.js 24 or newer, or Bun 1.4 or newer. To run the build on Bun, use
`bun packages/studio/dist/bin.js`. An installed `kafka-studio` has a `node` shebang, so run it
with `bunx --bun kafka-studio` to use Bun. See [Bun](../docs/src/content/docs/core/reference/bun.md)
for what else differs on Bun. Each GitHub release also attaches a
[standalone binary](../docs/src/content/docs/studio/start/installation.md#standalone-binary) that
needs neither runtime.

`pnpm --filter @cookiemonsterdev/kafka-studio dev` watches and rebuilds the server bundle only. To
serve `src/web` with Vite's own dev server instead of a static build, set `KAFKA_STUDIO_DEV=1`
before starting the server from source — or run the one-liner below, which does both:

```sh
pnpm studio:dev
```

Builds `@cookiemonsterdev/kafka-config`, `@cookiemonsterdev/kafka-core`, and the studio itself, then
starts the server with `KAFKA_STUDIO_DEV=1` set, so `src/web` is served through Vite's dev
middleware (live reload) instead of the static `dist/web` build. Re-run it after a server-side
source change; `src/web` changes hot-reload on their own.

## Local Kafka with Docker

The studio has no built-in cluster — it needs a real (or locally hosted) broker to point at.
`docker-compose.dev.yml` in this package brings up a single-node KRaft broker on `localhost:9092`,
PLAINTEXT only, for exactly this:

```sh
cd packages/studio
docker compose -f docker-compose.dev.yml up -d
```

Wait for it to report healthy (`docker compose -f docker-compose.dev.yml ps`), then point the
studio at it with `KAFKA_BROKERS` — the studio (via `@cookiemonsterdev/kafka-core`'s `fromEnv`)
reads this the same way the CLI does, so no config file is required for a quick local check:

```sh
KAFKA_BROKERS=localhost:9092 node packages/studio/dist/bin.js
```

To use a named `cli.profiles` connection instead (SASL/SSL, a remote cluster, …), point
`KAFKA_CONFIG` at a `kafka.config.*` file the same way `@cookiemonsterdev/kafka-cli` does — see
[`@cookiemonsterdev/kafka-config`](../config/README.md).

Tear the broker down (and drop its data) with:

```sh
docker compose -f docker-compose.dev.yml down -v
```

This compose file is for manual, local use only — it is not part of `pnpm test` or
`pnpm test:integration` for this package. `pnpm test:integration` instead brings up its own broker
from [`@cookiemonsterdev/kafka-core`](../core/README.md#tests)'s `test/assets/` (see
[Tests](#tests) below), reusing those compose files rather than shipping a second copy of them.

## Debugger

Open **Debugger** for bounded JSON/header searches, saved searches, correlation timelines,
rate-limited binary replay and dead-letter recovery, compacted state/history, key partition
inspection, Schema Registry codecs, repeatable scenarios, and profile configuration/schema
comparison. Consumer-group pages collect session lag diagnostics. Schema support uses the
pure-JavaScript `@kafkajs/confluent-schema-registry` and `protobufjs` runtime dependencies. See the
[debugger guide](../docs/src/content/docs/studio/guides/debugger.md) for limits and configuration.

Export a scenario from the UI and run it without starting a web server:

```sh
kafka-studio --scenario kafka-scenario.json --profile staging
```

## Kafka terminal

Use **Terminal** in the top bar to open a resizable shell below any page. Drag its top edge (or
focus the separator and use arrow keys) to resize it. The header expands it to fill the workspace,
restores it to the dock, minimizes it, or ends the session. Navigation and minimizing keep the
session, history and scrollback; ending the session or switching profiles starts a fresh shell.
The sidebar's **Terminal** entry and `/terminal` route (with older `/console` links redirecting to
`/terminal`) open the expanded shell, and navigating to another page automatically returns an
expanded terminal to the dock (or minimizes it on narrow screens).

The prompt follows output like a normal terminal. Enter runs; Tab completes CLI commands, flags,
allowed values and live topic/group names; arrows edit or recall history. **Ctrl+C** interrupts a
foreground command, **Ctrl+L** or `clear` clears the display, and **Shift+Tab** leaves terminal
focus. `exit` ends the session. Select text and use your platform's copy shortcut.

The shell embeds `@cookiemonsterdev/kafka-cli`'s parser, command registry, help, human tables,
JSON output and confirmation checks. Studio bundles that code, so the standalone Studio needs no
separate CLI installation. Commands use the active Studio profile:

```sh
help
topic list
topic create orders --partitions 3 --replication-factor 1
config describe --type topic orders
group offsets payments-worker
produce orders --key order-1 --value '{"id":1}'
consume orders --limit 10
consume orders --tail
```

A leading `kafka` is optional. Append `--help` for a command's arguments, or `--json` for JSON
output. Destructive CLI commands retain their interactive confirmation and independent `--force`
requirements. Studio adds `produce` (single sends or batches up to 1000) and `consume` (bounded
reads or live tails), using the same producer and message readers as the UI.

`--read-only` applies to the shell too: the server guards actual Admin calls, including `admin
call`, and refuses produce. Connection overrides, host-file arguments, credential stdin flags,
and local CLI commands such as `init` and `studio` are unavailable in this Kafka shell. These
constraints keep it scoped to the selected cluster; it does not run an operating-system shell.
Disconnected sessions expire after five minutes; each process allows at most eight sessions and
retains up to 512 KiB of recent output per session for stream reconnection.

## Security

A server that can speak to a possibly-production Kafka cluster is a real attack surface,
so none of this is optional:

- **Localhost by default.** The server binds `127.0.0.1` unless you pass an explicit `--host` (or
  `KAFKA_STUDIO_HOST`). Binding a non-loopback address without `--public-url` prints a loud warning
  to stderr.
- **Session cookies and configurable tokens.** On startup the server generates a random token (or
  reads a persistent token from `--token-file`, `KAFKA_STUDIO_TOKEN_FILE`, or `KAFKA_STUDIO_TOKEN`
  without printing it to stdout). The browser exchanges `#token=…` or a submitted token once over
  `POST /api/auth/session` for an `HttpOnly; SameSite=Strict` cookie (`Secure` on `https:` public
  URLs, scoped to `--base-path`) so reloads, new tabs, and SSE streams work without Web Storage or
  `?token=` in proxy access logs. Programmatic callers can still pass `x-kafka-studio-token`.
- **Optional `--auth proxy` mode.** Turns off token auth behind an authenticating reverse proxy
  (oauth2-proxy, Pomerium, Cloudflare Access). Requires `--public-url` and optionally reads
  `--user-header` for UI display and stderr audit logs on mutating API calls.
- **An Origin/Host allowlist.** Rejects protected requests whose `Host`, `Origin`, or
  `Sec-Fetch-Site` does not match the bound address — or the configured `--public-url` list (scheme,
  host, and port) — before checking authentication.
- **Unauthenticated `/healthz`.** Returns only `{"status":"ok"}` with `no-store` and skips token
  and `Host` checks for Docker and Kubernetes probes.
- **`--read-only` is enforced by the server**, not by hiding buttons in the UI — a mutating
  request is rejected with `403` regardless of what the client sent.

## Design system

The UI is **dark-only** — there is no light palette, no `.dark` class, and no theme toggle. Every
colour token lives in the single `:root` block of `src/web/styles/theme.css`, and
`scripts/check-theme-drift.mjs` keeps that block and the `@theme inline` block byte-identical to
`packages/docs/src/styles/global.css`. Change one, change both, then run `pnpm theme:check` from
the workspace root. Studio-only values — the Geist Mono `--font-mono`, the `--ease-out` and
`--ease-drawer` curves, and `--shadow-header` — sit in a separate `@theme` block in the same file
that docs does not share.

The accent (`--primary`) is the brand mark's own green, and `--chart-1` … `--chart-5` are a
categorical set — `src/web/lib/topic-accent.ts` hashes a topic name onto one of them so a topic
keeps the same colour everywhere it appears. `--status-success`, `--status-warning` and
`--status-info` colour state badges (the `success`, `warning` and `info` `Badge` variants), next to
`--destructive` for failures; the badge text always names the state too. `--scrim` dims the page
behind dialogs and sheets.

Some values are duplicated by hand because Vite does not process them through the module graph:
the `theme-color` meta and the splash screen in `src/web/index.html` mirror `--background`, and the
splash's fade mirrors `FADE_MS` in `src/web/lib/splash.ts` and the `--ease-out` curve. Keep them in
sync when those change.

Loading and failure states go through the shared components in `src/web/components/ui/` —
`skeleton`, `spinner`, `empty-state`, `error-state`, `query-boundary` and `toast`. A failed read
gets a skeleton then an error panel with a working retry; a failed mutation always raises a toast
via the `QueryClient`'s `MutationCache`, so it survives the dialog that started it closing. Error
toasts stay until they are dismissed; other toasts close on their own. A toast is never the only
signal: every action also shows its failure inline, next to the control that started it.

## Tests

```sh
pnpm --filter @cookiemonsterdev/kafka-studio test
pnpm --filter @cookiemonsterdev/kafka-studio test:integration
```

Unit tests live beside source as `src/**/*.test.ts` and never start Docker; `test/suites/tarball.test.ts`
and `test/suites/bundle-budget.test.ts` are also unit tests in this sense — both build and pack the
package, neither needs a broker. `test/suites/studio-e2e.test.ts` is the one broker-backed
integration suite, walking the studio's HTTP API (topic create/describe/configure, produce, a
bounded message read, consumer group listing) against a real cluster brought up by
`test/helpers/global-setup.ts` — the same compose files
[`@cookiemonsterdev/kafka-core`](../core/README.md#tests)'s own integration suite uses, not a second
copy of them. `KAFKA_EXTERNAL=1` (point `KAFKA_BROKERS` at an already-running broker) and
`DO_NOT_STOP=1` work the same way here as they do for core and the CLI.

## Contributing

See [CONTRIBUTING.md](../../CONTRIBUTING.md) at the workspace root.

## License

[MIT](../../LICENSE)
