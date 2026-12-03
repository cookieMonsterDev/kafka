# Contributing

Thanks for helping. This repo is a pnpm workspace: `@cookiemonsterdev/kafka-core` is the TypeScript Kafka client, `@cookiemonsterdev/kafka-config` is a generic config-file loader, `@cookiemonsterdev/kafka-cli` is a command-line admin client (`ping`, the `topic` family, and an `admin call` passthrough for everything else on `Admin`), `@cookiemonsterdev/kafka-studio` is a local web UI for browsing and driving a cluster, `@cookiemonsterdev/kafka-docs` is the Astro documentation site.

Please search existing [issues](https://github.com/cookieMonsterDev/kafka/issues) and [pull requests](https://github.com/cookieMonsterDev/kafka/pulls) before opening a new one. For a large or breaking change, open an issue first and agree on the shape before you write a lot of code. Bug fixes can go straight to a PR.

Report security vulnerabilities privately as described in [SECURITY.md](SECURITY.md), not in a public issue or PR.

Coding agents use [AGENTS.md](AGENTS.md) as their operating contract. That file requires them to follow this document (tests, docs, commits, PRs).

## Prerequisites

- **Node.js 24 or newer** (tested on 24 and 26; `.nvmrc` pins 26 for development). `engines` is enforced at install time.
- **pnpm 12**, pinned via `packageManager` in the root `package.json`.
- **Docker** only if you run integration tests.

```sh
nvm use          # reads .nvmrc
corepack enable  # installs the exact pnpm version from package.json
pnpm install
```

`pnpm install` also installs [Husky](https://typicode.github.io/husky/) hooks. Skip them for one command with `HUSKY=0`.

## Local development

From the repo root:

```sh
pnpm dev           # docs site on http://localhost:4321 + Vite watch for @cookiemonsterdev/kafka-core
pnpm build         # all packages, in dependency order
pnpm lint          # Oxlint
pnpm format        # Prettier write
pnpm format:check  # Prettier check (CI)
pnpm typecheck     # tsc --noEmit + astro check
pnpm test          # unit tests only (never starts Docker)
pnpm clean         # build output and node_modules (re-run pnpm install after)
```

Docs use the `docs-check` named TypeScript catalog because the current `astro check`
requires TypeScript 6; runtime packages use the shared TypeScript 7 catalog. Both are
checked in CI. Docs browser checks run separately from unit tests:

```sh
GITHUB_PAGES=1 pnpm --filter @cookiemonsterdev/kafka-docs... build
pnpm docs:check
pnpm --filter @cookiemonsterdev/kafka-docs exec playwright install chromium
pnpm --filter @cookiemonsterdev/kafka-docs test:browser
```

The docs job checks internal links and anchors, runnable-example drift, keyboard navigation,
mobile focus containment, reflow, and automated accessibility in the dark theme.
Manual screen-reader and zoom checks remain part of UI review.

`pnpm -r` walks the workspace graph, so `@cookiemonsterdev/kafka-core` compiles before `@cookiemonsterdev/kafka-docs` imports it.

### One package

```sh
pnpm --filter @cookiemonsterdev/kafka-core build
pnpm --filter @cookiemonsterdev/kafka-docs dev
pnpm --filter @cookiemonsterdev/kafka-docs add <pkg>
pnpm --filter @cookiemonsterdev/kafka-core add -D <pkg>
pnpm --filter @cookiemonsterdev/kafka-docs... build   # "..." includes workspace dependencies
```

Each package README has the rest of its workflow: [`@cookiemonsterdev/kafka-core`](packages/core/README.md), [`@cookiemonsterdev/kafka-studio`](packages/studio/README.md) (including a one-command local Docker broker), [`@cookiemonsterdev/kafka-docs`](packages/docs/README.md).

### Shared versions

TypeScript, Vite, Vitest, and Astro versions live in the **catalog** in `pnpm-workspace.yaml`. Packages reference them as `"typescript": "catalog:"`. Bump the version once there.

To depend on another workspace package, use the `workspace:` protocol:

```sh
pnpm --filter @cookiemonsterdev/kafka-<name> add @cookiemonsterdev/kafka-core --workspace
```

**Exception: a package that publishes to npm.** `npm publish` ships a `workspace:` specifier
verbatim, producing an uninstallable tarball — `pnpm pack` rewrites it, but the release jobs run
`npm publish`. Use a plain semver range instead (see [Adding a package](#adding-a-package)).
`saveWorkspaceProtocol: rolling` in `pnpm-workspace.yaml` will rewrite that range back to
`workspace:^` the next time you `pnpm --filter <pkg> add` — undo that by hand before committing.
`scripts/check-publishable-deps.mjs` (CI and pre-commit) catches a `workspace:` specifier that
slips through.

## Branch names

Branch from **`develop`**. Use kebab-case, with a Conventional Commit **type** as the prefix:

```
<type>/<short-kebab-description>
```

| Prefix      | Use for                                      |
| ----------- | -------------------------------------------- |
| `feat/`     | New user-facing behavior                     |
| `fix/`      | Bug fix                                      |
| `docs/`     | README, site, comments                       |
| `test/`     | Tests only                                   |
| `refactor/` | Internal change with no behavior change      |
| `perf/`     | Performance                                  |
| `style/`    | Formatting only (rare; let Prettier do this) |
| `chore/`    | Tooling, deps, repo hygiene                  |
| `ci/`       | GitHub Actions                               |
| `build/`    | Build graph, Vite, package exports           |

Examples:

```
feat/fetch-request-v12
fix/connection-pool-retry
docs/getting-started-producer-example
test/integration-kafka-43
chore/upgrade-typescript
```

Keep the description short. One concern per branch.

## Commits

[Conventional Commits](https://www.conventionalcommits.org/), enforced by commitlint on `commit-msg` and again in CI on every commit in the PR:

```
<type>(<optional scope>): <short imperative summary>
```

**Types:** `feat`, `fix`, `docs`, `style`, `refactor`, `perf`, `test`, `build`, `chore`, `ci`, `revert`

**Scope** (optional): `core`, `docs`, `protocol`, `consumer`, `producer`, `admin`, `network`, or another area of the change.

**Rules:**

- Subject at most 72 characters
- Imperative mood (`add`, not `added` or `adds`)
- No trailing period
- One logical change per commit
- No co-author during committing

Commitlint ignores Dependabot's generated `build(deps)` / `build(deps-dev)` npm
group-update messages (`bump the npm-production` / `npm-development group across …`),
whose subjects can exceed 72 characters. Regular dependency commits still follow
the rules above.

```
feat(core): add fetch request v4 encoder
fix(network): retry when the connection pool is exhausted
docs(getting-started): document lingerMs default
```

### Git hooks

| Hook         | What it runs                                                        |
| ------------ | ------------------------------------------------------------------- |
| `pre-commit` | Oxlint + Prettier on staged files (`lint-staged`), then `pnpm test` |
| `commit-msg` | commitlint                                                          |

Integration tests are not in the hook. They need Docker. CI still runs them.

## Pull requests

1. Create a branch from up-to-date **`develop`** using the naming scheme above.
2. Implement the change. Add or update tests. Update docs or READMEs when the public API or workflow changes.
3. Push and open a PR against **`develop`**. The PR template is filled in for you.
4. Link the issue with `Closes #123` when there is one.
5. Wait for CI. The [CI workflow](.github/workflows/ci.yml) runs format, commitlint, lint, typecheck, unit tests (on Node.js and Bun), a smoke test of the built packages, an integration matrix across Kafka versions with Bun legs ([which versions run on which event](packages/docs/src/content/docs/core/reference/compatibility.md#tested-brokers)), and a build and smoke test of the standalone binaries. What runs on Bun is listed on the [Bun page](packages/docs/src/content/docs/core/reference/bun.md#how-we-test). CI also calls the [Security workflow](.github/workflows/security.yml), which scans `pnpm-lock.yaml` with [OSV-Scanner](https://google.github.io/osv-scanner/) and `pnpm audit`, and fails on any known-vulnerable or malicious dependency. Fix it by upgrading; if that is not possible yet, add a reviewed entry with a `reason` and `ignoreUntil` date to [`osv-scanner.toml`](osv-scanner.toml), and add its GHSA id to `auditConfig.ignoreGhsas` in [`pnpm-workspace.yaml`](pnpm-workspace.yaml). The **Verification gate** job passes only when every other CI job passed, and it is the only check the branch rulesets require. When you add a CI job, list it under that job's `needs`.
6. [CODEOWNERS](.github/CODEOWNERS) requests a review from the maintainer.

A PR should do **one** thing. Do not mix a feature with a repo-wide reformat.

Releases are not done from topic PRs. Merge `develop` into `master` (merge commit, not squash) when you want to publish. See [Releasing](#releasing).

### Review expectations

- Protocol and public API changes need tests.
- New broker behavior should use the version helpers in `packages/core/test/helpers` (`testIfKafkaAtLeast_4_0`, `describeIfKRaft`, …) instead of parsing `KAFKA_VERSION` in the test file.
- Docs UI changes must keep [accessibility](#accessibility) (keyboard, names, focus, contrast, reduced motion).
- Visible docs site or Studio UI changes come with [screenshots or a video](#screenshots-and-videos).
- Do not commit `dist/`, `.env`, certificates that are not already in the test fixtures, or secrets.

### Screenshots and videos

A PR that changes how the docs site (`packages/docs`) or the Studio UI
(`packages/studio/src/web`) looks or behaves shows the change in the PR description, so a
reviewer can judge it without checking out the branch. This covers layouts, components, pages,
and CSS.

- Show the same page **before and after**, at the same viewport size. Take the before shot from
  `develop`. A new page or view only needs the after.
- Record a **short video or GIF** when the change involves interaction or motion, such as menus,
  dialogs, focus states, loading states, or animation.
- Add a **narrow viewport** shot when the layout depends on width.
- Drag the files into the PR description instead of committing them. Size and format limits are
  in [GitHub's attachment docs](https://docs.github.com/en/get-started/writing-on-github/working-with-advanced-formatting/attaching-files).

Attachments on a public PR stay readable by anyone with the link, even after you edit them out.
For Studio, use throwaway data from the start rather than editing the footage afterwards:

- Run Studio against a local broker, such as the one in
  [`packages/studio/README.md`](packages/studio/README.md#local-kafka-with-docker), with a config
  that has only that profile, so real cluster names and hosts do not show in the profile switcher.
- Keep the terminal and DevTools out of the frame. Both can show the session token. If it leaks,
  restart Studio to get a new one.
- If a secret ends up in an attachment anyway, rotate it.

### Labels

A [`package: <name>`](.github/pr-labeler.yml) label is applied automatically once a PR touches
that package's directory (`core`, `cli`, `config`, `studio`, or `docs`) — no need to set it by hand. The
`bug` / `enhancement` / `documentation` labels come from whichever issue template was used; add
one yourself on a PR that has no linked issue. `good-first-issue` and `help-wanted` mark issues a
maintainer is happy to see a community PR for. The full label set lives in
[`.github/labels.yml`](.github/labels.yml) and is kept in sync with what you see on GitHub — edit
that file, not the labels list in repo settings.

## Code style

Do not hand-format. Prettier and Oxlint run on commit and in CI.

**Prettier** (`.prettierrc.json`): print width 120, single quotes, trailing commas.

**TypeScript** (`tsconfig.base.json`):

- `strict`, `noUncheckedIndexedAccess`, `noImplicitOverride`
- `verbatimModuleSyntax` — use `import type` / inline type imports
- `erasableSyntaxOnly` — no TypeScript enums or parameter properties (Node type-stripping must still run the source)
- `bundler` module resolution; relative imports omit file extensions (except in `benchmarks/`, which runs TypeScript directly and needs `.ts` extensions)

**Oxlint** (`.oxlintrc.json`): type-aware rules (through `oxlint-tsgolint`) on `packages/{core,config,cli,studio}/{src,test}`, plain TypeScript rules on `benchmarks/`. Protocol code (`packages/core/src/protocol`, excluding tests) forbids non-null assertions. `packages/docs` is not linted with Oxlint; Prettier still applies to Markdown, JSON, YAML, and CSS. `*.astro` is Prettier-ignored. Existing `eslint-disable` comments still work; Oxlint reads them.

**Filenames and folders:** kebab-case only (`fetch-request`, not `fetchRequest`).

**Domain terms:** name Kafka concepts in code, docs, and errors with the words in [GLOSSARY.md](GLOSSARY.md), and avoid the synonyms it lists under _Avoid_. Existing public names keep their current spelling until a breaking release. If your change adds, renames, or redefines a domain concept, update the glossary in the same PR.

**Public API:** export from `packages/core/src/index.ts`. Types are generated with `tsc --emitDeclarationOnly`; do not add a hand-written `index.d.ts`. Each package's `build:types` then runs `scripts/add-declaration-extensions.mjs`, which adds the `.js` extensions that `node16`/`nodenext` consumers need to the extensionless relative imports copied from `src`. In `@cookiemonsterdev/kafka-core`, `scripts/prune-unreachable-declarations.mjs` then deletes the `.d.ts` files that `dist/index.d.ts` does not reach.

**Bundled JavaScript** (`@cookiemonsterdev/kafka-core`): the Vite build drops JSDoc from the JavaScript (the `.d.ts` files keep it), escapes non-ASCII characters in strings and regexes, and fails if any non-ASCII character is left, for example in a legal comment.

## Tests

Unit tests are protocol fixtures and never start Docker:

```sh
pnpm test
pnpm --filter @cookiemonsterdev/kafka-core test
```

Integration tests pick a Compose file from `KAFKA_VERSION` (default `4.0`):

```sh
KAFKA_VERSION=0.10 pnpm --filter @cookiemonsterdev/kafka-core test:integration
KAFKA_VERSION=4.0 pnpm --filter @cookiemonsterdev/kafka-core test:integration
KAFKA_VERSION=4.4 pnpm --filter @cookiemonsterdev/kafka-core test:integration
```

`KAFKA_EXTERNAL=1` skips compose up/down. `DO_NOT_STOP=1` leaves the cluster running. Mapping, feature gates, and the CI matrix: [`packages/core/test/assets/README.md`](packages/core/test/assets/README.md).

`@cookiemonsterdev/kafka-cli` and `@cookiemonsterdev/kafka-studio` each have their own `test:integration`, reusing core's own compose files rather than shipping a second copy of them — same `KAFKA_EXTERNAL`/`DO_NOT_STOP` flags apply. `@cookiemonsterdev/kafka-studio`'s `docker-compose.dev.yml` is separate from this — a one-command broker for trying the UI by hand, not part of any test run (see [`packages/studio/README.md`](packages/studio/README.md#local-kafka-with-docker)).

### Comparative benchmarks

[`benchmarks/`](benchmarks/README.md) compares kafka-core from `develop` with other Kafka clients on
Node.js and Bun, each run in its own Docker container against a single-node broker. It is a
standalone project, not a workspace member, and never runs in `pnpm test` or CI. Run it with
`pnpm benchmarks:run` (see its README for tiers, the CRC32C A/B test and the publishing rules), and regenerate the docs
page from its sessions with `pnpm docs:benchmarks`. The microbenches in
`packages/core/bench/` are separate and measure kafka-core internals without a real broker.

### Bun

CI also runs the unit suites on Bun, plus a smoke test of the built packages. To reproduce that
locally, install Bun (see the minimum in each package's `engines.bun`), build config, core, cli,
and studio in that order, then run:

```sh
pnpm test:bun                # every package's unit suite under `bun --bun`
bun scripts/bun-smoke.mjs    # also runs on Node: node scripts/bun-smoke.mjs
```

Each package with integration tests also has `test:bun:integration`, which takes the same
`KAFKA_VERSION` and flags as on Node.js:

```sh
KAFKA_VERSION=4.4 pnpm --filter @cookiemonsterdev/kafka-core test:bun:integration
KAFKA_VERSION=4.4 pnpm --filter @cookiemonsterdev/kafka-cli test:bun:integration     # build config and core first
KAFKA_VERSION=4.4 pnpm --filter @cookiemonsterdev/kafka-studio test:bun:integration  # build config, core and cli first
pnpm --filter @cookiemonsterdev/kafka-core bench:bun   # core's microbenches on Bun (no Docker)
```

A Bun-native code path is kept only if it beats the `node:` path in a benchmark under
`packages/core/bench/` ([how to run them](packages/core/README.md#tests)). What is native today,
and why the rest is not, is on the
[Bun page](packages/docs/src/content/docs/core/reference/bun.md#bun-native-code-paths).

The standalone `kafka` and `kafka-studio` binaries are compiled with `bun build --compile` from
each package's built `dist/`. To build and smoke-test them for your own platform (into
`dist/binaries/`), build the package and its dependencies first:

```sh
pnpm --filter "@cookiemonsterdev/kafka-studio..." build
node scripts/build-binaries.mjs cli                      # or: studio; --target all for every platform
node scripts/smoke-binaries.mjs cli dist/binaries
```

CI's `binaries` job does the same on Linux x64. On a CLI or studio release, the
[Release](.github/workflows/release.yml) workflow compiles every target, smoke-tests each on its
own platform, and attaches the binaries and their `SHA256SUMS` file to the GitHub release.

## Documentation site

Markdown under `packages/docs/src/content/docs/<package>/<section>/` becomes a page
(`/docs/core/start/introduction/`, and so on). After `pnpm clean`, build core first:

```sh
pnpm --filter @cookiemonsterdev/kafka-docs... build
# or
pnpm --filter @cookiemonsterdev/kafka-docs dev
```

How to add a page, shadcn/ui notes, and layout: [`packages/docs/README.md`](packages/docs/README.md).

### Agent skills

`@cookiemonsterdev/kafka-core`, `@cookiemonsterdev/kafka-cli`, `@cookiemonsterdev/kafka-studio`, and
`@cookiemonsterdev/kafka-config` publish [Agent Skills](https://agentskills.io) from `packages/<package>/skills/<skill>/SKILL.md`,
following the [TanStack Intent](https://tanstack.com/intent/latest) conventions (the
`tanstack-intent` keyword and `skills` in each package's `files`). Each skill lists the doc pages
and source files it is derived from under `sources`. When a change touches one of those, update
the skill in the same PR. Keep a `SKILL.md` short and procedural (Setup → Core Patterns → Common
Mistakes → Completion → References), and move detail into `references/*.md`.

```sh
pnpm skills:validate   # also runs in CI
```

The page users read is `packages/docs/src/content/docs/core/start/agent-skills.md`.

### Accessibility

The docs site and the studio UI should both meet **WCAG 2.2 Level AA**. Treat that as in-scope
whenever you change `packages/docs` or `packages/studio` UI (layouts, components, pages, CSS)
or Markdown that introduces images, tables, or interactive examples. Do not land a visual
change and “fix a11y later”.

Required for UI changes:

- **Structure** — Use semantic HTML (`header`, `nav` with an accessible name, `main#main-content`,
  `article`) before ARIA. Keep the skip link in `BaseLayout.astro`. Headings stay hierarchical
  (`h1` then `h2` / `h3`); do not skip levels. Heading anchors need enough `scroll-margin-top`
  that the sticky header does not cover them.
- **Names** — Icon-only buttons and links have `aria-label`. Decorative images use `alt=""`;
  decorative SVGs use `aria-hidden="true"`. Brand names and code samples that must not be
  auto-translated use `translate="no"`.
- **Keyboard** — Every control is reachable and operable without a pointer. Visible
  `:focus-visible` (ring or outline) is required; never `outline: none` without a replacement.
  The mobile docs menu keeps `aria-expanded`, closes on Escape, and does not leave focus
  trapped after it closes. Overflowing code blocks and tables must be focusable so they can
  be scrolled from the keyboard.
- **Motion and zoom** — Honor `prefers-reduced-motion`. Do not set `user-scalable=no` or
  `maximum-scale=1` on the viewport.
- **Status** — Copy and search results announce through `aria-live="polite"`. Do not use color
  as the only indicator (current page, warning callouts, copied state).
- **Contrast and targets** — Text meets 4.5:1 (AA); UI focus indicators meet 3:1. Prefer at
  least 24×24 CSS pixels for hit targets (44×44 where it does not break the layout). The
  dark-only `--muted-foreground` and `--ring` in `global.css` are tuned for this; do not dim
  them for aesthetics.

Markdown-only edits: every page keeps a meaningful `title` and `description`. Images need
`alt`. Tables need header cells. Do not convey meaning with color or emoji alone.

When opening a PR that touches docs UI, check the accessibility box on the PR template and
note how you verified it (keyboard pass, zoom, reduced-motion, or a screen reader).

## Releasing

`develop` is the default integration branch. `master` is the release branch.

| Package                          | What a release does                                                                                                 |
| -------------------------------- | ------------------------------------------------------------------------------------------------------------------- |
| `@cookiemonsterdev/kafka-config` | npm publish (`@cookiemonsterdev/kafka-config`), GitHub release, tag `config-vX.Y.Z`, `packages/config/CHANGELOG.md` |
| `@cookiemonsterdev/kafka-core`   | npm publish (`@cookiemonsterdev/kafka-core`), GitHub release, tag `core-vX.Y.Z`, `packages/core/CHANGELOG.md`       |
| `@cookiemonsterdev/kafka-cli`    | npm publish (`@cookiemonsterdev/kafka-cli`), GitHub release, tag `cli-vX.Y.Z`, `packages/cli/CHANGELOG.md`          |
| `@cookiemonsterdev/kafka-studio` | npm publish (`@cookiemonsterdev/kafka-studio`), GitHub release, tag `studio-vX.Y.Z`, `packages/studio/CHANGELOG.md` |
| `@cookiemonsterdev/kafka-docs`   | GitHub Pages + GitHub release, tag `docs-vX.Y.Z`, `packages/docs/CHANGELOG.md` (not published to npm)               |

1. Merge the release PR **`develop` → `master`** with a **merge commit** (do not squash: semantic-release reads every Conventional Commit since the last tag).
2. The [Release](.github/workflows/release.yml) workflow runs on `master`. `dorny/paths-filter` skips packages that did not change. You can also run it from **Actions → Release** (`package`: `config` / `core` / `cli` / `studio` / `docs` / `all`, `dry_run`: true to print the next version without publishing).
3. Publish order comes from one ordered manifest — `scripts/resolve-release-package.mjs`'s `RELEASE_PACKAGES` — walked by a single `release` job running `scripts/release-chain.mjs`: config, then core, then cli, then studio, then docs, so a package that comes later always builds against the freshly-released version of the ones before it. A package registered here before it has its own `release.config.js` (e.g. `studio`, mid-development) is skipped with a warning rather than crashing the chain.
4. A bot PR **`master` → `develop`** updates `package.json` and changelogs. Merge that with a merge commit too.
5. **Fixing a bad release:** release a new version with the fix instead of deleting or unpublishing the old one. Release tags are protected from deletion.
6. **Recovering a half-failed release:** if one package fails mid-chain (say cli), `release-chain.mjs` stops there without running the packages after it — fix the problem, then re-run from **Actions → Release** with `package` set to the one that failed (or to `all` to re-verify everything). Packages that already released are unaffected: `dorny/paths-filter` on the next `master` push, or an explicit `package` choice, decides what runs.

## Adding a package

1. Create `packages/<name>/package.json` with the name `@cookiemonsterdev/kafka-<name>` (kebab-case folder).
2. Run `pnpm install`.

The `packages/*` glob in `pnpm-workspace.yaml` picks it up.

**If the package will be published to npm** (i.e. not `private: true`), every dependency on
another workspace package must use a plain semver range, never `workspace:`:

```json
"dependencies": {
  "@cookiemonsterdev/kafka-core": "^2.0.0"
}
```

`npm publish` — what the release jobs run — ships `workspace:` specifiers verbatim, which makes
the published tarball uninstallable; `pnpm pack` alone would rewrite it, but that's not what
release uses. `linkWorkspacePackages: true` still links the local package during development, so
nothing about the day-to-day workflow changes. `scripts/check-publishable-deps.mjs` enforces this
in CI and pre-commit, and also pins `@cookiemonsterdev/kafka-core`'s own `dependencies` and
`optionalDependencies` together to exactly
`{lz4-lite, snappyjs, @node-rs/crc32, @cookiemonsterdev/kafka-config}` — a guardrail against
`@cookiemonsterdev/kafka-core` quietly picking up a runtime dependency it can't drop later without
a breaking release.

Adding a package needs **no edit to `ci.yml`**: `pnpm typecheck` / `pnpm test` already walk every
workspace package. It also needs **no edit to `release.yml`**: `RELEASE_PACKAGES` in
`scripts/resolve-release-package.mjs` is the single source of truth for the release chain — add
one entry (`name`, `npmName`, `publishesToNpm`, and `buildEnv` if the build needs one) at the
point in publish-dependency order where the new package belongs, and `release.yml` derives its
`paths-filter` entry and chain step from it automatically. The one place that stays hand-written is
`workflow_dispatch.inputs.package.options` in `release.yml`, because GitHub requires `choice`
options as literal YAML — add the new name there too.

A package that publishes to npm and wants to pin its own dependency set (the way
`@cookiemonsterdev/kafka-core` and `@cookiemonsterdev/kafka-config` do, to keep a policy like
"stays dependency-free" enforceable in CI) should add itself to the `expectedDependencies()` table
in `scripts/check-publishable-deps.mjs`.

## Configuration notes

pnpm 12 reads **only** auth and registry settings from `.npmrc`. Everything else (`engineStrict`, `linkWorkspacePackages`, `catalog`, `allowBuilds`, …) must live in `pnpm-workspace.yaml`. Settings placed in `.npmrc` are silently ignored.

## License

By contributing, you agree that your contributions are licensed under the [MIT License](LICENSE).
