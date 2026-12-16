#!/usr/bin/env node
// Generates the docs site's client benchmark page from saved benchmark sessions
// (`benchmarks/results/raw/<session>/`) in two steps that always run together:
//
//   1. With session directories: builds one dataset (the numbers the page shows, the provenance of each
//      one, and the workload the session ran) and stores the 1 KiB dataset in
//      `packages/docs/src/data/benchmarks/comparison.json`. Without
//      session directories, the committed JSON is reused, so a layout change needs no session data.
//   2. Writes the whole page, `packages/docs/src/content/docs/core/reference/benchmarks.md`: the setup
//      (payloads, record counts, wire settings, environment), then one ```chart block (ApexCharts options
//      as JSON, rendered by `packages/docs/src/lib/rehype-chart.ts`) and one table per measured entry in
//      `CHARTS`, and last the install-size table, which compares nothing. Change
//      the page here, not in the Markdown file.
//
// Usage:
//   node scripts/generate-benchmark-docs.mjs --competitors <session dir> --core <session dir>
//        [--core-fallback <session dir>] [--competitors-fallback <session dir>] [--crc <session dir>]
//   node scripts/generate-benchmark-docs.mjs --crc <session dir>   # replace only the CRC32C A/B results
//   node scripts/generate-benchmark-docs.mjs            # re-render from the committed JSON
//   node scripts/generate-benchmark-docs.mjs --check    # fail if any output is out of date
//
// Competitor cells come from `--competitors`. kafka-core cells come from `--core`, and cells that session
// did not measure come from `--core-fallback` (default: the `--competitors` session, which also measures
// kafka-core). Pass the same directory to both for a same-session run. A competitor the `--competitors`
// session did not run comes, with all its cells, from `--competitors-fallback`. All sessions of one dataset must
// use the same payload and record counts. `--crc` takes a session run with `--crc-ab`; its paired kafka-core
// results fill the CRC32C verification section and are stored next to the dataset. Output is deterministic: no timestamps beyond the sessions'
// own, fixed ordering and fixed decimals.
import { existsSync, mkdirSync, readdirSync, readFileSync, writeFileSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { parseArgs } from 'node:util';

// The benchmark suite's own definitions, so the page describes exactly the bytes and scenarios it runs.
import { createRecordPool, headerValueBytes, payloadShape } from '../benchmarks/client/payload.ts';
import { payloadSeed, scenarioIds, scenarios as scenarioDefinitions } from '../benchmarks/client/spec.ts';
import {
  baselineSeries,
  crcOffSeries,
  effectiveNoiseFloor,
  findCell as findSummaryCell,
  findClearBest,
  summarize,
  summarySchemaVersion,
} from '../benchmarks/runner/aggregate.ts';
import {
  footprintTotal,
  formatCrc32cImplementations,
  formatNativeAddon,
  hasUnsplitFootprint,
} from '../benchmarks/runner/report.ts';
import { crcAbScenarios } from '../benchmarks/runner/schedule.ts';

const ROOT = dirname(dirname(fileURLToPath(import.meta.url)));
const DATA_PATH = join(ROOT, 'packages/docs/src/data/benchmarks/comparison.json');
const PAGE_PATH = join(ROOT, 'packages/docs/src/content/docs/core/reference/benchmarks.md');
const BENCHMARKS_MANIFEST_PATH = join(ROOT, 'benchmarks/package.json');
const BENCHMARKS_README_URL = 'https://github.com/cookieMonsterDev/kafka/blob/develop/benchmarks/README.md';
const ADAPTER_OPTIONS_URL =
  'https://github.com/cookieMonsterDev/kafka/blob/develop/benchmarks/client/adapters/option-mapping.md';
const COMPATIBILITY_PAGE_URL = '../compatibility/';

/**
 * What each client implements, for the install-size section, checked against the installed packages of
 * `CLIENT_COVERAGE_CHECKED_VERSIONS`. The script refuses to run when `benchmarks/package.json` pins another
 * competitor version, so a bump cannot leave this sentence unchecked: re-check it, then update both.
 */
const CLIENT_COVERAGE_CHECKED_VERSIONS = {
  '@platformatic/kafka': '2.22.0',
  kafkajs: '2.2.4',
  '@confluentinc/kafka-javascript': '1.11.0',
};
const CLIENT_COVERAGE = `kafka-core (see [Compatibility](${COMPATIBILITY_PAGE_URL})) and Platformatic implement KIP-848 consumer groups, KIP-932 share groups and transactions, Confluent's client implements KIP-848 and transactions but not share groups, KafkaJS implements transactions but neither KIP-848 nor share groups, and Confluent's client bundles librdkafka as a native addon`;
const NEW_ISSUE_URL = 'https://github.com/cookieMonsterDev/kafka/issues/new/choose';
const SCHEMA_VERSION = 4;

/** The docs page uses the runner's default payload. */
const DOCS_PAYLOAD = { id: 'medium', label: '1 KiB' };

const CLIENTS = [
  { id: 'kafka-core', label: 'kafka-core', packageName: '@cookiemonsterdev/kafka-core' },
  { id: 'platformatic', label: 'Platformatic', packageName: '@platformatic/kafka' },
  { id: 'kafkajs', label: 'KafkaJS', packageName: 'kafkajs' },
  { id: 'confluent', label: 'Confluent', packageName: '@confluentinc/kafka-javascript' },
];
const CORE_CLIENT_ID = 'kafka-core';
const RUNTIMES = [
  { id: 'node24', label: 'Node.js 24' },
  { id: 'node26', label: 'Node.js 26' },
  { id: 'bun', label: 'Bun' },
];

const MEBIBYTE = 1024 * 1024;
const METRICS = {
  recordsPerSecond: { unit: 'records/s', axisTitle: 'records per second', decimals: 0 },
  latencyP50Ms: { unit: 'ms', axisTitle: 'milliseconds', decimals: 3 },
  latencyP99Ms: { unit: 'ms', axisTitle: 'milliseconds', decimals: 3 },
  firstAckedProduceMs: { unit: 'ms', axisTitle: 'milliseconds from process start', decimals: 1 },
  peakMemoryBytes: { unit: 'MiB', axisTitle: 'MiB (peak container memory)', decimals: 0, divisor: MEBIBYTE },
};
const MEGABYTE = 1_000_000;

/**
 * Every chart on the page, in page order. `id` is the SVG file name, `section` the page's `##` heading,
 * `heading` its `###` heading (omitted when the section has one chart), `name` the chart's plain name, and
 * `description` the one line shown above the chart.
 */
const CHARTS = [
  {
    id: 'batched-send',
    section: 'Produce',
    heading: 'Batched send (100 records)',
    name: 'Batched send (100 records)',
    scenario: 'P2',
    profile: 'normalized',
    metric: 'recordsPerSecond',
    better: 'higher',
    description: 'Each call awaits `send()` of 100 records with acks 1. This is the fairest produce comparison.',
  },
  {
    id: 'single-record-send',
    section: 'Produce',
    heading: 'Single-record send',
    name: 'Single-record send',
    scenario: 'P1',
    profile: 'normalized',
    metric: 'recordsPerSecond',
    better: 'higher',
    description:
      'Each call awaits `send()` of one record with acks 1 and no linger, so every record waits for a broker round trip.',
  },
  {
    id: 'concurrent-sends',
    section: 'Produce',
    heading: 'Concurrent sends',
    name: 'Concurrent sends',
    scenario: 'P3',
    profile: 'normalized',
    metric: 'recordsPerSecond',
    better: 'higher',
    description:
      'Up to 256 concurrent single-record `send()` calls with linger 5 ms. This favours clients that merge separate calls into one batch, as kafka-core does.',
  },
  {
    id: 'concurrent-sends-gzip',
    section: 'Produce',
    heading: 'Concurrent sends with gzip',
    name: 'Concurrent sends with gzip',
    scenario: 'P4',
    profile: 'normalized',
    metric: 'recordsPerSecond',
    better: 'higher',
    description: 'Concurrent single-record sends with gzip compression.',
  },
  {
    id: 'concurrent-sends-idempotent',
    section: 'Produce',
    heading: 'Idempotent concurrent sends',
    name: 'Idempotent concurrent sends',
    scenario: 'P5',
    profile: 'normalized',
    metric: 'recordsPerSecond',
    better: 'higher',
    description: 'Concurrent single-record sends with idempotence and acks all.',
  },
  {
    id: 'consume-per-message',
    section: 'Consume',
    heading: 'Per message',
    name: 'Consume (per message)',
    scenario: 'C1',
    profile: 'normalized',
    metric: 'recordsPerSecond',
    better: 'higher',
    description: 'Reads preloaded records with a per-record handler and the same fetch settings for every client.',
  },
  {
    id: 'consume-per-message-defaults',
    section: 'Consume',
    heading: 'Per message, library defaults',
    name: 'Consume (per message, library defaults)',
    scenario: 'C1',
    profile: 'defaults',
    metric: 'recordsPerSecond',
    better: 'higher',
    description: "The same read with each library's default settings, including its own auto-commit.",
  },
  {
    id: 'consume-batch',
    section: 'Consume',
    heading: 'Batch',
    name: 'Consume (batch)',
    scenario: 'C2',
    profile: 'normalized',
    metric: 'recordsPerSecond',
    better: 'higher',
    description: "The same read through each client's batch API. Platformatic has none, so its adapter emulates one.",
  },
  {
    id: 'consume-gzip',
    section: 'Consume',
    heading: 'Per message with gzip',
    name: 'Consume (per message with gzip)',
    scenario: 'C3',
    profile: 'normalized',
    metric: 'recordsPerSecond',
    better: 'higher',
    description: 'Reads preloaded gzip-compressed record batches through a per-record handler.',
  },
  {
    id: 'consume-commit',
    section: 'Consume',
    heading: 'Per message with offset commits',
    name: 'Consume (per message with offset commits)',
    scenario: 'C4',
    profile: 'normalized',
    metric: 'recordsPerSecond',
    better: 'higher',
    description: 'Reads through a per-record handler and waits for an offset commit every 1,000 records.',
  },
  {
    id: 'latency-median',
    section: 'End-to-end latency',
    heading: 'Median',
    name: 'End-to-end latency, median',
    scenario: 'E1',
    profile: 'normalized',
    metric: 'latencyP50Ms',
    better: 'lower',
    description:
      'A producer sends 5,000 records per second for 15 seconds while a consumer reads them. Latency runs from the scheduled send time to consumption.',
  },
  {
    id: 'latency-p99',
    section: 'End-to-end latency',
    heading: '99th percentile',
    name: 'End-to-end latency, p99',
    scenario: 'E1',
    profile: 'normalized',
    metric: 'latencyP99Ms',
    better: 'lower',
    description: 'The same runs, 99th percentile.',
  },
  {
    id: 'startup',
    section: 'Startup',
    name: 'Startup, first acknowledged produce',
    scenario: 'L1',
    profile: 'normalized',
    metric: 'firstAckedProduceMs',
    better: 'lower',
    description: 'Time from process start to the first acknowledged produce.',
  },
  {
    id: 'memory-batched-send',
    section: 'Peak memory',
    heading: 'Batched send',
    name: 'Peak memory, batched send',
    scenario: 'P2',
    profile: 'normalized',
    metric: 'peakMemoryBytes',
    better: 'lower',
    description: 'Peak container memory during batched send, under a 2 GiB limit.',
  },
  {
    id: 'memory-consume-per-message',
    section: 'Peak memory',
    heading: 'Consume (per message)',
    name: 'Peak memory, consume (per message)',
    scenario: 'C1',
    profile: 'normalized',
    metric: 'peakMemoryBytes',
    better: 'lower',
    description: 'Peak container memory while consuming per message, under a 2 GiB limit.',
  },
  {
    id: 'memory-consume-batch',
    section: 'Peak memory',
    heading: 'Consume (batch)',
    name: 'Peak memory, consume (batch)',
    scenario: 'C2',
    profile: 'normalized',
    metric: 'peakMemoryBytes',
    better: 'lower',
    description: 'Peak container memory while consuming in batches, under a 2 GiB limit.',
  },
];

// ---------------------------------------------------------------------------------------------------
// Step 1: session directories → comparison.json

function readJson(path) {
  return JSON.parse(readFileSync(path, 'utf8'));
}

/** Loads the files of one session directory that the comparison needs. */
function loadSession(directory) {
  const sessionDir = resolve(directory);
  const summaryPath = join(sessionDir, 'summary.json');
  if (!existsSync(summaryPath)) throw new Error(`${sessionDir} has no summary.json; is it a session directory?`);
  const summary = readJson(summaryPath);
  if (summary.schemaVersion !== summarySchemaVersion) {
    throw new Error(
      `${summaryPath} has schemaVersion ${summary.schemaVersion}; re-aggregate it with pnpm benchmarks:report --session ${sessionDir}, repeating any --noise-threshold or --noise-floor it was aggregated with`,
    );
  }
  const runtimeVersions = Object.fromEntries(
    summary.manifest.images.map((image) => [image.runtime, image.runtimeVersion]),
  );
  const runsDir = join(sessionDir, 'runs');
  const runs = readdirSync(runsDir)
    .filter((name) => name.endsWith('.json'))
    .sort()
    .map((name) => readJson(join(runsDir, name)));
  return { summary, runtimeVersions, runs };
}

function describeSession({ summary, runtimeVersions }) {
  const { manifest, environment } = summary;
  return {
    sessionId: summary.sessionId,
    tier: manifest.tier,
    seed: manifest.seed,
    payload: manifest.payload,
    countScale: manifest.countScale,
    repetitions: manifest.repetitions,
    plannedRuns: manifest.plannedRuns,
    passedRuns: summary.cells.reduce((total, cell) => total + cell.passedRuns, 0),
    failedRuns: summary.failures.length,
    startedAt: manifest.startedAt,
    finishedAt: manifest.finishedAt,
    scenarios: manifest.scenarios,
    clients: manifest.clients,
    coreSha: manifest.core.sha,
    coreRequestedRef: manifest.core.requestedRef,
    coreIsOnOriginDevelop: manifest.core.isOnOriginDevelop,
    runtimeVersions,
    clientVersions: manifest.images[0]?.clientVersions ?? {},
    brokerImage: manifest.broker.image,
    brokerDigest: manifest.broker.digest,
    doctorForced: environment.forced,
    doctorWarnings: environment.checks
      .filter((check) => check.status !== 'pass')
      .map((check) => ({ name: check.name, details: check.details })),
  };
}

function round(value, decimals) {
  if (value === null || value === undefined) return null;
  const factor = 10 ** decimals;
  return Math.round(value * factor) / factor;
}

function findCell(session, chart, runtime, client) {
  return session.summary.cells.find(
    (cell) =>
      cell.scenario === chart.scenario &&
      cell.profile === chart.profile &&
      cell.runtime === runtime &&
      cell.series === client,
  );
}

function isUnsupported(session, runtime, client) {
  return session.summary.supportMatrix.cells.some(
    (cell) => cell.runtime === runtime && cell.client === client && !cell.supported,
  );
}

function describeFailure(failure) {
  const repetition = failure.runId.split('-r').at(-1);
  const exitCode = /exit code (\d+)/.exec(failure.reason)?.[1];
  if (exitCode === '137') return `repetition ${repetition}: killed (exit code 137)`;
  return `repetition ${repetition}: ${failure.reason}`;
}

/**
 * The session a competitor's cells come from: the `--competitors` session when it ran the client, otherwise
 * `--competitors-fallback`. A client is never split across the two, so its cells, gaps, support and version
 * all come from one session.
 */
function competitorSource(client, sources) {
  return sources.competitorsFallback === sources.competitors ||
    sources.competitors.summary.manifest.clients.includes(client)
    ? ['competitors', sources.competitors]
    : ['competitors-fallback', sources.competitorsFallback];
}

/** The competitors whose cells come from `--competitors-fallback`, in page order. */
function fallbackCompetitors(sources) {
  if (sources.competitorsFallback === sources.competitors) return [];
  return CLIENTS.map((client) => client.id).filter(
    (id) => id !== CORE_CLIENT_ID && competitorSource(id, sources)[0] === 'competitors-fallback',
  );
}

function sessionCandidates(client, sources) {
  if (client !== CORE_CLIENT_ID) return [competitorSource(client, sources)];
  return [
    ['core', sources.core],
    ['core-fallback', sources.coreFallback],
  ];
}

/** One chart cell with its provenance, or an explicit unsupported / failed / not-measured marker. */
function buildCell({ chart, runtime, client, sources }) {
  if (client !== CORE_CLIENT_ID) {
    const [source, competitorSession] = competitorSource(client, sources);
    if (isUnsupported(competitorSession, runtime, client)) {
      return { runtime, client, status: 'unsupported', source, sessionId: competitorSession.summary.sessionId };
    }
  }
  for (const [source, session] of sessionCandidates(client, sources)) {
    const cell = findCell(session, chart, runtime, client);
    if (cell === undefined) continue;
    const metric = cell.metrics[chart.metric];
    const { decimals } = METRICS[chart.metric];
    const failures = session.summary.failures
      .filter(
        (failure) =>
          failure.scenario === chart.scenario &&
          failure.profile === chart.profile &&
          failure.runtime === runtime &&
          failure.series === client,
      )
      .map(describeFailure)
      .sort();
    if (cell.passedRuns === 0) {
      return {
        runtime,
        client,
        status: 'failed',
        source,
        sessionId: session.summary.sessionId,
        runs: cell.runs,
        passedRuns: 0,
        failures,
      };
    }
    return {
      runtime,
      client,
      status: cell.passedRuns < cell.runs ? 'partial' : 'ok',
      source,
      sessionId: session.summary.sessionId,
      ...(client === CORE_CLIENT_ID ? { coreSha: session.summary.manifest.core.sha } : {}),
      clientVersion: cell.clientVersion,
      runtimeVersion: session.runtimeVersions[runtime] ?? null,
      runs: cell.runs,
      passedRuns: cell.passedRuns,
      median: round(metric.median, decimals),
      min: round(metric.min, decimals),
      max: round(metric.max, decimals),
      cv: round(metric.cv, 4),
      ...(failures.length > 0 ? { failures } : {}),
    };
  }
  return { runtime, client, status: 'not-measured' };
}

/**
 * The comparison rule's settings for one chart, the strictest across the sessions it draws from: the lowest
 * noise threshold, and the largest noise floor (calibrated, or A/A for the chart's scenario and metric).
 */
function comparisonSettings(chart, sources) {
  const summaries = Object.values(sources).map((session) => session.summary);
  return {
    noiseThresholdCv: Math.min(...summaries.map((summary) => summary.noiseThresholdCv)),
    noiseFloor: Math.max(...summaries.map((summary) => effectiveNoiseFloor(summary, chart.scenario, chart.metric))),
  };
}

/** Settings each adapter declared it could not express for this scenario, keyed by client. */
function declaredGaps(chart, sources) {
  const gapsByClient = {};
  for (const client of CLIENTS) {
    const session = client.id === CORE_CLIENT_ID ? sources.core : competitorSource(client.id, sources)[1];
    const gaps = new Set(
      session.summary.cells
        .filter(
          (cell) => cell.scenario === chart.scenario && cell.profile === chart.profile && cell.series === client.id,
        )
        .flatMap((cell) => cell.capabilityGaps),
    );
    if (gaps.size > 0) gapsByClient[client.id] = [...gaps].sort();
  }
  return gapsByClient;
}

/**
 * One install-size entry per client. A session recorded before F1 split required and optional dependencies
 * gives an entry with only `unsplitTotal`, and null parts.
 */
function buildFootprints(sources) {
  return CLIENTS.map(({ id }) => {
    for (const [source, session] of sessionCandidates(id, sources)) {
      const footprint = session.summary.footprints?.find((entry) => entry.client === id);
      if (footprint === undefined || footprintTotal(footprint) === null) continue;
      return {
        client: id,
        status: 'ok',
        packageName: footprint.packageName,
        version: footprint.version,
        required: footprint.required,
        optional: footprint.optional,
        ...(footprint.unsplitTotal === undefined ? {} : { unsplitTotal: footprint.unsplitTotal }),
        source,
        sessionId: session.summary.sessionId,
        ...(id === CORE_CLIENT_ID ? { coreSha: session.summary.manifest.core.sha } : {}),
      };
    }
    return { client: id, status: 'not-measured' };
  });
}

/** Median elapsed seconds of each (client, runtime) under the normalized profile, from passed runs. */
function medianElapsedSeconds(session, scenario, clientIds) {
  const elapsedByCell = new Map();
  for (const { spec, result, verification } of session.runs) {
    if (spec.scenario !== scenario || spec.profile !== 'normalized' || !clientIds.includes(spec.series)) continue;
    if (!verification.passed || result.metrics === null) continue;
    const key = `${spec.series}/${spec.runtime}`;
    if (!elapsedByCell.has(key)) elapsedByCell.set(key, []);
    elapsedByCell.get(key).push(result.metrics.elapsedMs / 1000);
  }
  return [...elapsedByCell.values()].map((values) => summarize(values).median);
}

function countsOf(spec) {
  const { messageCount, warmupCount, rateMessagesPerSecond, durationMs } = spec;
  const consumePasses = spec.consumePasses ?? 1;
  return {
    messageCount,
    warmupCount,
    rateMessagesPerSecond,
    durationMs,
    ...(consumePasses > 1 ? { consumePasses } : {}),
  };
}

/**
 * What each scenario ran: record counts, warm-up and wire settings as the runner passed them, and the
 * measured time of the fastest and slowest (client, runtime) whose cells the page shows.
 */
function buildWorkload(sources) {
  const competitorIds = CLIENTS.map((client) => client.id).filter((id) => id !== CORE_CLIENT_ID);
  const fallbackIds = fallbackCompetitors(sources);
  const mainIds = competitorIds.filter((id) => !fallbackIds.includes(id));
  return scenarioIds
    .filter((scenario) => sources.competitors.summary.manifest.scenarios.includes(scenario))
    .map((scenario) => {
      const spec = sources.competitors.runs.find(
        (run) => run.spec.scenario === scenario && run.spec.profile === 'normalized',
      )?.spec;
      if (spec === undefined) throw new Error(`The competitors session has no normalized ${scenario} run`);
      const counts = countsOf(spec);
      for (const [source, session] of Object.entries(sources)) {
        const other = session.runs.find((run) => run.spec.scenario === scenario)?.spec;
        if (other !== undefined && JSON.stringify(countsOf(other)) !== JSON.stringify(counts)) {
          throw new Error(
            `The ${source} session ran ${scenario} with other record counts than the competitors session`,
          );
        }
      }
      // E1 runs for a fixed duration and L1 times one record, so neither has a measured window to show.
      const { kind } = scenarioDefinitions[scenario];
      const elapsed =
        kind === 'produce' || kind === 'consume'
          ? [
              ...medianElapsedSeconds(sources.competitors, scenario, mainIds),
              ...medianElapsedSeconds(sources.competitorsFallback, scenario, fallbackIds),
              ...medianElapsedSeconds(sources.core, scenario, [CORE_CLIENT_ID]),
            ]
          : [];
      return {
        scenario,
        ...counts,
        partitions: spec.partitions,
        wire: spec.wire,
        measuredSeconds:
          elapsed.length === 0
            ? null
            : { fastest: round(Math.min(...elapsed), 1), slowest: round(Math.max(...elapsed), 1) },
      };
    });
}

/** One payload's results: provenance, environment, workload, chart cells and footprints. */
function buildDataset(sources) {
  const { environment, manifest } = sources.competitors.summary;
  for (const [source, session] of Object.entries(sources)) {
    if (session.summary.manifest.payload !== manifest.payload) {
      throw new Error(
        `The ${source} session used the ${session.summary.manifest.payload} payload, the competitors session ${manifest.payload}`,
      );
    }
  }
  const charts = CHARTS.map((chart) => ({
    id: chart.id,
    scenario: chart.scenario,
    profile: chart.profile,
    metric: chart.metric,
    unit: METRICS[chart.metric].unit,
    better: chart.better,
    ...comparisonSettings(chart, sources),
    declaredGaps: declaredGaps(chart, sources),
    cells: RUNTIMES.flatMap((runtime) =>
      CLIENTS.map((client) => buildCell({ chart, runtime: runtime.id, client: client.id, sources })),
    ),
  }));
  return {
    payload: manifest.payload,
    sessions: {
      competitors: describeSession(sources.competitors),
      core: describeSession(sources.core),
      coreFallback: describeSession(sources.coreFallback),
      ...(fallbackCompetitors(sources).length === 0
        ? {}
        : {
            competitorsFallback: {
              ...describeSession(sources.competitorsFallback),
              competitors: fallbackCompetitors(sources),
            },
          }),
    },
    environment: {
      cpuModel: environment.host.cpuModel,
      cpuCount: environment.host.cpuCount,
      memoryBytes: environment.host.memoryBytes,
      platform: environment.host.platform,
      arch: environment.host.arch,
      osRelease: environment.host.osRelease,
      dockerServerVersion: environment.docker.serverVersion,
      dockerVmCpus: environment.docker.vmCpus,
      dockerVmMemoryBytes: environment.docker.vmMemoryBytes,
      brokerCpuset: environment.budget.brokerCpuset,
      brokerMemoryBytes: environment.budget.brokerMemoryBytes,
      brokerHeapBytes: environment.budget.brokerHeapBytes,
      brokerTmpfsBytes: environment.budget.brokerTmpfsBytes,
      clientCpuset: environment.budget.clientCpuset,
      clientMemoryBytes: environment.budget.clientMemoryBytes,
      brokerImage: manifest.broker.image,
    },
    workload: buildWorkload(sources),
    charts,
    footprints: buildFootprints(sources),
  };
}

/** A statistic rounded for the page, or null. */
function roundStat(stat, decimals) {
  if (stat === null || stat === undefined) return null;
  return {
    median: round(stat.median, decimals),
    min: round(stat.min, decimals),
    max: round(stat.max, decimals),
    cv: round(stat.cv, 4),
  };
}

function roundComparison(comparison) {
  return comparison === null || comparison === undefined
    ? null
    : { ratio: round(comparison.ratio, 4), verdict: comparison.verdict };
}

/**
 * The CRC32C A/B results of a session run with `--crc-ab`: per scenario and runtime, kafka-core with the
 * check on and off, the per-pair differences, and Platformatic from the same session when it ran.
 */
function buildCrcVerification(session) {
  const { summary } = session;
  if (summary.crcCosts.length === 0) {
    throw new Error(`The --crc session ${summary.sessionId} has no CRC32C A/B pairs; run it with --crc-ab.`);
  }
  if (summary.manifest.payload !== DOCS_PAYLOAD.id) {
    throw new Error(`The --crc session must use ${DOCS_PAYLOAD.label} values (payload ${DOCS_PAYLOAD.id}).`);
  }
  const rows = summary.crcCosts.map((cost) => {
    const crcOn = findSummaryCell(summary.cells, cost, baselineSeries);
    const crcOff = findSummaryCell(summary.cells, cost, crcOffSeries);
    const platformatic = cost.competitors.find((competitor) => competitor.series === 'platformatic');
    return {
      scenario: cost.scenario,
      runtime: cost.runtime,
      crc32cImplementations: crcOn?.crc32cImplementations ?? {},
      pairs: cost.pairs,
      crcOnRecordsPerSecond: roundStat(crcOn?.metrics.recordsPerSecond, 0),
      crcOffRecordsPerSecond: roundStat(crcOff?.metrics.recordsPerSecond, 0),
      throughputRatio: roundStat(cost.throughputRatio, 4),
      crcOnCpuMicrosecondsPerRecord: roundStat(crcOn?.metrics.cpuMicrosecondsPerRecord, 3),
      crcOffCpuMicrosecondsPerRecord: roundStat(crcOff?.metrics.cpuMicrosecondsPerRecord, 3),
      cpuMicrosecondsPerRecordDelta: roundStat(cost.cpuMicrosecondsPerRecordDelta, 3),
      crcOffVersusOn: cost.crcOffVersusOn?.verdict ?? null,
      platformaticVersusCrcOn: roundComparison(platformatic?.versusCrcOn),
      platformaticVersusCrcOff: roundComparison(platformatic?.versusCrcOff),
    };
  });
  return {
    session: describeSession(session),
    workload: crcAbScenarios
      .map((scenario) => session.runs.find((run) => run.spec.scenario === scenario)?.spec)
      .filter((spec) => spec !== undefined)
      .map((spec) => ({ scenario: spec.scenario, ...countsOf(spec) })),
    rows,
  };
}

// ---------------------------------------------------------------------------------------------------
// Formatting

function groupThousands(integerText) {
  return integerText.replace(/\B(?=(\d{3})+(?!\d))/g, ',');
}

/** Full-precision table value in the metric's display unit. */
function formatTableValue(value, metric) {
  const { divisor = 1 } = METRICS[metric];
  const scaled = value / divisor;
  if (metric === 'recordsPerSecond' || metric === 'peakMemoryBytes') return groupThousands(scaled.toFixed(0));
  if (metric === 'firstAckedProduceMs') return scaled.toFixed(1);
  return scaled.toFixed(2);
}

/** Short chart label: 709.5k, 2.84M, 3.42 ms, 512 MiB. */
function formatChartValue(value, metric) {
  const { divisor = 1, unit } = METRICS[metric];
  const scaled = value / divisor;
  if (metric === 'recordsPerSecond') {
    if (scaled >= 1_000_000) return `${(scaled / 1_000_000).toFixed(2)}M`;
    if (scaled >= 1_000) return `${(scaled / 1_000).toFixed(1)}k`;
    return scaled.toFixed(0);
  }
  if (metric === 'peakMemoryBytes' || metric === 'firstAckedProduceMs') return `${scaled.toFixed(0)} ${unit}`;
  return `${scaled.toFixed(2)} ${unit}`;
}

function trimZeros(text) {
  return text.includes('.') ? text.replace(/\.?0+$/, '') : text;
}

function clientLabel(clientId) {
  return CLIENTS.find((client) => client.id === clientId).label;
}

function runtimeLabel(runtimeId) {
  return RUNTIMES.find((runtime) => runtime.id === runtimeId).label;
}

function formatBytesAsGiB(bytes) {
  return `${trimZeros((bytes / 1024 ** 3).toFixed(1))} GiB`;
}

function formatCount(count) {
  return groupThousands(String(count));
}

/** 16 KiB, 50 MiB, 1 B: the wire settings are all whole powers of 1024 or tiny. */
function formatSettingBytes(bytes) {
  if (bytes >= MEBIBYTE && bytes % MEBIBYTE === 0) return `${bytes / MEBIBYTE} MiB`;
  if (bytes >= 1024 && bytes % 1024 === 0) return `${bytes / 1024} KiB`;
  return `${bytes} B`;
}

/** `0-2` → 3, `5` → 1. */
function cpusetSize(cpuset) {
  const [first, last = first] = cpuset.split('-').map(Number);
  return last - first + 1;
}

function isMeasured(row) {
  return row.status === 'ok' || row.status === 'partial';
}

/** kafka-core cells taken from an older build than the dataset's main kafka-core session. */
function isEarlierCoreBuild(row, dataset) {
  return (
    row.client === CORE_CLIENT_ID &&
    row.source === 'core-fallback' &&
    row.coreSha !== undefined &&
    row.coreSha !== dataset.sessions.core.coreSha
  );
}

/** Short enough for a 320 px wide chart; the page heading above names the chart. */
function chartTitle(chart) {
  const direction = chart.better === 'higher' ? 'Higher' : 'Lower';
  return `${direction} is better (${METRICS[chart.metric].unit})`;
}

// ---------------------------------------------------------------------------------------------------
// Step 2: comparison.json → the Markdown page

/** The stored datasets in page order, headline payload first. */
function orderedDatasets(comparison) {
  return [comparison.datasets[DOCS_PAYLOAD.id]];
}

function chartData(chart, dataset) {
  return dataset.charts.find((entry) => entry.id === chart.id);
}

/** Whether the dataset has anything to show for the chart: a value, or runs that failed. */
function hasResults(chart, dataset) {
  return chartData(chart, dataset)?.cells.some((cell) => isMeasured(cell) || cell.status === 'failed') ?? false;
}

/** Rows of one chart, grouped by runtime. */
function chartGroups(chart, dataset) {
  return RUNTIMES.map((runtime) => ({
    label: runtimeLabel(runtime.id),
    rows: chartData(chart, dataset).cells.filter((cell) => cell.runtime === runtime.id),
  }));
}

function markdownTable(header, rows) {
  const widths = header.map((cell, column) => Math.max(cell.length, ...rows.map((row) => row[column].length)));
  const line = (cells) => `| ${cells.map((cell, column) => cell.padEnd(widths[column])).join(' | ')} |`;
  return [line(header), `| ${widths.map((width) => '-'.repeat(width)).join(' | ')} |`, ...rows.map(line)].join('\n');
}

function comparisonRule(chart, dataset) {
  const { noiseThresholdCv, noiseFloor } = chartData(chart, dataset);
  return { noiseThresholdCv, noiseFloor, isLowerBetter: chart.better === 'lower' };
}

/** Per group, the client the comparison rule puts ahead of every other one, or "no clear highest/lowest". */
function bestPerGroupText(chart, dataset) {
  const rule = comparisonRule(chart, dataset);
  const noClearBestText = `no clear ${chart.better === 'higher' ? 'highest' : 'lowest'}`;
  const unitSuffix = chart.metric === 'recordsPerSecond' ? ' records/s' : '';
  return chartGroups(chart, dataset)
    .map((group) => ({ ...group, rows: group.rows.filter(isMeasured) }))
    .filter((group) => group.rows.length > 0)
    .map((group) => {
      const best = findClearBest(group.rows, rule);
      const text =
        best === null
          ? noClearBestText
          : `${clientLabel(best.client)} (${formatChartValue(best.median, chart.metric)}${unitSuffix})`;
      return `${group.label}: ${text}`;
    })
    .join(', ');
}

/** Kept under about 50 characters so it fits a 320 px wide chart; caveats live on the page. */
function chartSubtitle(chart, dataset) {
  const rows = chartGroups(chart, dataset).flatMap((group) => group.rows);
  const parts = [`Draft. ${DOCS_PAYLOAD.label} values, median of ${dataset.sessions.competitors.repetitions} runs.`];
  if (rows.some((row) => isEarlierCoreBuild(row, dataset))) parts.push('kafka-core: earlier build.');
  return parts.join(' ');
}

/**
 * A round axis end about 30% past the largest bar, so its value label fits beside the bar even on a
 * 320 px wide chart instead of being drawn over it.
 */
function axisMaxWithLabelRoom(largestValue) {
  const target = largestValue * 1.3;
  const step = 10 ** Math.floor(Math.log10(target)) / 2;
  return Math.ceil(target / step) * step;
}

/** One ```chart block: a horizontal grouped bar chart, one series per client, one group per runtime. */
function chartBlock(chart, dataset) {
  const groups = chartGroups(chart, dataset);
  const { divisor = 1, decimals } = METRICS[chart.metric];
  // Values in the chart's display unit; MiB and MB need fractions that bytes did not.
  const valueDecimals = divisor === 1 ? decimals : 2;
  const series = CLIENTS.map((client) => ({
    name: client.label,
    data: groups.map((group) => {
      const row = group.rows.find((entry) => entry.client === client.id);
      if (row === undefined || !isMeasured(row)) return null;
      return round(row.median / divisor, valueDecimals);
    }),
  }));
  const bestLabel = chart.better === 'higher' ? 'Highest' : 'Lowest';
  const largestValue = Math.max(...series.flatMap((entry) => entry.data).filter((value) => value !== null));
  const subject = `${chart.name.toLowerCase()} with ${DOCS_PAYLOAD.label} values by runtime and client`;
  const options = {
    description: `Bar chart of ${subject}, ${chart.better} is better. ${bestLabel}: ${bestPerGroupText(chart, dataset)}. The table below lists every value.`,
    chart: { type: 'bar', height: 420 },
    plotOptions: { bar: { horizontal: true, barHeight: '85%' } },
    title: { text: chartTitle(chart) },
    subtitle: { text: chartSubtitle(chart, dataset) },
    series,
    xaxis: {
      categories: groups.map((group) => group.label),
      title: { text: METRICS[chart.metric].axisTitle },
      max: axisMaxWithLabelRoom(largestValue),
    },
  };
  return ['```chart', formatJson(options), '```'].join('\n');
}

/** Median and min–max cells of one table row for one payload. */
function resultCells(cell, metric) {
  if (cell === undefined || cell.status === 'not-measured') return ['not measured', '—'];
  if (cell.status === 'unsupported') return ['not supported', '—'];
  if (cell.status === 'failed') return [`all ${cell.runs} runs failed`, '—'];
  const median = formatTableValue(cell.median, metric);
  return [
    cell.status === 'partial' ? `${median} (${cell.passedRuns}/${cell.runs} passed)` : median,
    `${formatTableValue(cell.min, metric)}–${formatTableValue(cell.max, metric)}`,
  ];
}

/** Every value of the chart, with a median and range for each client and runtime. */
function chartTable(chart, dataset) {
  const metric = METRICS[chart.metric];
  const header = ['Runtime', 'Client', `Median (${metric.unit})`, 'Min–max'];
  const { cells } = chartData(chart, dataset);
  const rows = RUNTIMES.flatMap((runtime) =>
    CLIENTS.map((client) => [
      runtimeLabel(runtime.id),
      client.label,
      ...resultCells(
        cells.find((cell) => cell.runtime === runtime.id && cell.client === client.id),
        chart.metric,
      ),
    ]),
  );
  return markdownTable(header, rows);
}

function chartSection(chart, dataset) {
  if (!hasResults(chart, dataset)) return ['No results for this scenario in the displayed session.'];
  const hasMeasurements = chartData(chart, dataset).cells.some(isMeasured);
  return [...(hasMeasurements ? [chartBlock(chart, dataset), ''] : []), chartTable(chart, dataset)];
}

function formatMegabytes(bytes) {
  return (bytes / MEGABYTE).toFixed(2);
}

function footprintPartCells(part) {
  if (part === null) return ['not split', 'not split', 'not split'];
  return [formatMegabytes(part.bytes), String(part.dependencyCount), formatCount(part.fileCount)];
}

function footprintTotalCells(footprint) {
  const { bytes, dependencyCount } = footprintTotal(footprint);
  return [formatMegabytes(bytes), String(dependencyCount)];
}

/**
 * Install size as information only: no chart, verdict or winner, because a client's size follows what it
 * implements and bundles. It does not depend on the payload, so it shows the first dataset that measured it.
 */
function installSizeText(comparison) {
  const lines = [
    '## Install size',
    '',
    'What installing each client adds, measured in the benchmark image. Required is the package and everything it reaches through `dependencies`; optional is what its `optionalDependencies` add, which npm and pnpm skip when they cannot be installed.',
    '',
    `This is information, not a ranking, because size follows what each client implements and bundles: ${CLIENT_COVERAGE}.`,
    '',
  ];
  const dataset = orderedDatasets(comparison).find((entry) =>
    entry.footprints.some((footprint) => footprint.status === 'ok'),
  );
  if (dataset === undefined) return [...lines, 'The displayed session did not measure install size.'];
  // Split rows show their totals too, so the total columns have a value for every measured client.
  const hasTotals = hasUnsplitFootprint(dataset.footprints);
  const header = [
    'Client',
    'Version',
    ...(hasTotals ? ['Total (MB)', 'Total dependencies'] : []),
    'Required (MB)',
    'Required dependencies',
    'Required files',
    'Optional (MB)',
    'Optional dependencies',
    'Optional files',
    'Native addon',
  ];
  const rows = dataset.footprints.map((footprint) => {
    const client = clientLabel(footprint.client);
    if (footprint.status !== 'ok') return [client, 'not measured', ...Array(header.length - 2).fill('—')];
    return [
      client,
      footprint.version ?? '—',
      ...(hasTotals ? footprintTotalCells(footprint) : []),
      ...footprintPartCells(footprint.required),
      ...footprintPartCells(footprint.optional),
      formatNativeAddon(footprint),
    ];
  });
  const notes = ['MB is 1,000,000 bytes.'];
  if (hasTotals) {
    notes.push(
      'Rows marked not split come from a session recorded before required and optional were measured apart, so they have only the total, without a file count.',
    );
  }
  return [...lines, markdownTable(header, rows), '', notes.join(' ')];
}

function listText(items) {
  if (items.length <= 1) return items.join('');
  return `${items.slice(0, -1).join(', ')} and ${items.at(-1)}`;
}

function introText() {
  const competitorsText = listText(
    CLIENTS.filter((client) => client.id !== CORE_CLIENT_ID).map((client) => `\`${client.packageName}\``),
  );
  const runtimesText = listText(RUNTIMES.map((runtime) => runtime.label));
  return `How \`@cookiemonsterdev/kafka-core\` compares with ${competitorsText} on ${runtimesText} using 1 KiB message values. The benchmarks use a single Kafka broker and controlled workloads to measure throughput, latency, startup time and peak client memory.`;
}

function platformaticComparisonText(dataset) {
  const chartIds = [
    'batched-send',
    'consume-per-message',
    'consume-batch',
    'consume-gzip',
    'latency-p99',
    'memory-batched-send',
    'memory-consume-per-message',
    'memory-consume-batch',
  ];
  const rows = [];
  for (const id of chartIds) {
    const chart = CHARTS.find((entry) => entry.id === id);
    if (!hasResults(chart, dataset)) continue;
    const rule = comparisonRule(chart, dataset);
    const results = chartGroups(chart, dataset).map(({ rows: cells }) => {
      const core = cells.find((cell) => cell.client === CORE_CLIENT_ID);
      const platformatic = cells.find((cell) => cell.client === 'platformatic');
      if (core?.status !== 'ok' || platformatic?.status !== 'ok') return 'Incomplete';
      const leader = findClearBest([core, platformatic], rule);
      if (leader === null) return 'Inconclusive';
      const other = leader === core ? platformatic : core;
      const difference = Math.abs(leader.median / other.median - 1) * 100;
      return `${clientLabel(leader.client)} ${trimZeros(difference.toFixed(1))}% ${rule.isLowerBetter ? 'lower' : 'higher'}`;
    });
    rows.push([chart.name, ...results]);
  }
  return [
    '## Kafka-core and Platformatic',
    '',
    'These head-to-head results compare the median of each client’s normalized runs. The percentage is relative to the other client. Overlapping ranges, high variability or a difference within the noise floor make a result inconclusive.',
    ...(!dataset.charts.some((chart) => chart.noiseFloor > 0)
      ? [
          '',
          'This draft session used run-to-run variability to screen differences. The A/A noise floor was uncalibrated.',
        ]
      : []),
    '',
    markdownTable(['Metric', ...RUNTIMES.map(({ label }) => label)], rows),
    '',
    'Kafka-core supports [share groups](../../guides/share-consumers/) and powers two tools in the same project. Use the [Kafka CLI](../../../cli/start/introduction/) for administration from the terminal and [Kafka Studio](../../../studio/start/introduction/) to inspect topics, messages and consumer groups in a local web UI.',
  ];
}

const CAVEATS = [
  'Only kafka-core verifies record-batch CRCs while consuming, so it does extra work in the consume and latency results. [CRC32C verification cost](#crc32c-verification-cost) measures that work.',
  'Concurrent sends favour clients that merge separate `send()` calls into one batch, as kafka-core does. Batched send is the fairer produce comparison.',
  "Confluent's client runs on Node.js 24 only. Its consume runs can run out of memory under the 2 GiB limit: a median covers the runs that finished, and a cell where every run failed has no value.",
  'All results come from one machine with a single broker. Workloads on other hardware or multi-broker clusters can behave differently.',
  `A chart names the highest or lowest client on a runtime only when that client's runs separate from each other client's beyond noise: neither client's runs are noisy, their min–max ranges do not overlap, and their medians differ by more than the noise floor. Otherwise it says there is no clear highest or lowest. The [comparison rule](${BENCHMARKS_README_URL}#comparison-rule) has the details.`,
];

/** One column per stored dataset, headline payload first. */
function payloadColumns(datasets) {
  return datasets.map(() => DOCS_PAYLOAD.label);
}

function payloadText() {
  const { keyBytes, valueBytes, headerCount } = payloadShape;
  const [record] = createRecordPool(payloadSeed, 1);
  const value = record.value.toString('latin1');
  const headers = Object.entries(record.headers)
    .map(([name, headerValue]) => `${name}=${headerValue.toString('latin1')}`)
    .join(', ');
  return [
    '### Message payload',
    '',
    `Produce scenarios send a ${keyBytes} B key, a ${formatCount(valueBytes)} B value and ${headerCount} headers with ${headerValueBytes} B values. The fixed seed gives every client the same bytes. Consume topics are seeded with values only using Kafka's \`kafka-producer-perf-test.sh\`.`,
    '',
    '\`\`\`text',
    `key:     ${record.key.toString('latin1')}`,
    `value:   ${value.slice(0, 32)}… (${formatCount(value.length)} bytes)`,
    `headers: ${headers}`,
    '\`\`\`',
  ];
}

function scenarioLabel(scenario) {
  return `${scenario} \`${scenarioDefinitions[scenario].name}\``;
}

/** Scenario ids any dataset ran, in catalog order. */
function workloadScenarios(datasets) {
  return scenarioIds.filter((scenario) =>
    datasets.some((dataset) => dataset.workload.some((entry) => entry.scenario === scenario)),
  );
}

function countCells(entry) {
  if (entry === undefined) return ['not run', '—', '—'];
  const { kind } = scenarioDefinitions[entry.scenario];
  const passes = entry.consumePasses ?? 1;
  const records =
    kind === 'e2e'
      ? `${formatCount(entry.rateMessagesPerSecond)}/s for ${trimZeros((entry.durationMs / 1000).toFixed(1))} s`
      : formatCount(entry.messageCount * passes);
  const measured =
    entry.measuredSeconds === null
      ? '—'
      : `${entry.measuredSeconds.fastest.toFixed(1)}–${entry.measuredSeconds.slowest.toFixed(1)} s`;
  return [records, formatCount(entry.warmupCount * passes), measured];
}

function recordCountsText(datasets) {
  const header = ['Scenario'];
  for (const label of payloadColumns(datasets)) {
    header.push(`${label} measured records`, `${label} warm-up`, `${label} measured time`);
  }
  const rows = workloadScenarios(datasets).map((scenario) => [
    scenarioLabel(scenario),
    ...datasets.flatMap((dataset) => countCells(dataset.workload.find((entry) => entry.scenario === scenario))),
  ]);
  const partitions = [...new Set(datasets.flatMap((dataset) => dataset.workload.map((entry) => entry.partitions)))];
  const repeatedReads = datasets.flatMap((dataset) => {
    const passes = [...new Set(dataset.workload.map((entry) => entry.consumePasses).filter((count) => count > 1))];
    return passes.map((count) => `${DOCS_PAYLOAD.label} values use ${count} passes`);
  });
  return [
    '### Record counts',
    '',
    `Each run sends or reads its warm-up records first and measures only the rest. Measured time is the median time of the fastest and of the slowest client and runtime under the normalized profile; E1 instead runs for its fixed duration, and L1 times one record from process start. Every run gets a fresh topic with ${listText(partitions.map(String))} partitions, deleted before the next run starts.`,
    ...(repeatedReads.length === 0
      ? []
      : [
          '',
          `Full-tier consume runs replay the seeded topic using a fresh consumer group for each pass (${repeatedReads.join(', ')}). The table sums the planned record counts and the observed measurement windows across passes. A batch that crosses the warm-up boundary counts toward warm-up.`,
        ]),
    '',
    markdownTable(header, rows),
  ];
}

/** The wire settings each scenario pinned; every dataset must agree, because the tables show them once. */
function scenarioWire(datasets, scenario) {
  const wires = datasets
    .map((dataset) => dataset.workload.find((entry) => entry.scenario === scenario)?.wire)
    .filter((wire) => wire !== undefined);
  if (new Set(wires.map((wire) => JSON.stringify(wire))).size > 1) {
    throw new Error(`The sessions ran ${scenario} with different wire settings; re-measure them together`);
  }
  return wires[0];
}

function produceCalls(definition) {
  if (definition.kind === 'e2e') return 'one record per `send()` at a fixed rate';
  if (definition.kind === 'startup') return 'one record';
  const records = `${definition.recordsPerSend} record${definition.recordsPerSend === 1 ? '' : 's'}`;
  if (definition.concurrency === 1) return `sequential \`send()\` of ${records}`;
  return `up to ${definition.concurrency} concurrent \`send()\` calls of ${records}`;
}

function consumeHandler(definition) {
  const parts = [definition.consumeMode === 'each-batch' ? 'batch' : 'per record'];
  if (definition.commitEvery > 0) parts.push(`commit every ${formatCount(definition.commitEvery)} records`);
  if (definition.seedCompression !== 'none') parts.push(`${definition.seedCompression}-seeded topic`);
  return parts.join(', ');
}

function wireSettingsText(datasets) {
  const scenarioList = workloadScenarios(datasets);
  const ofKinds = (kinds) => scenarioList.filter((scenario) => kinds.includes(scenarioDefinitions[scenario].kind));
  const produceRows = ofKinds(['produce', 'e2e', 'startup']).map((scenario) => {
    const wire = scenarioWire(datasets, scenario);
    return [
      scenarioLabel(scenario),
      produceCalls(scenarioDefinitions[scenario]),
      wire.acks === -1 ? 'all' : String(wire.acks),
      `${wire.lingerMs} ms`,
      formatSettingBytes(wire.batchBytes),
      String(wire.maxInFlight),
      wire.compression,
      wire.idempotent ? 'yes' : 'no',
    ];
  });
  const consumeRows = ofKinds(['consume', 'e2e', 'startup']).map((scenario) => {
    const wire = scenarioWire(datasets, scenario);
    return [
      scenarioLabel(scenario),
      consumeHandler(scenarioDefinitions[scenario]),
      formatSettingBytes(wire.fetchMinBytes),
      formatSettingBytes(wire.fetchMaxBytes),
      formatSettingBytes(wire.partitionFetchMaxBytes),
      `${wire.fetchMaxWaitMs} ms`,
    ];
  });
  return [
    '### Wire settings',
    '',
    `The normalized profile requests these wire settings. Each adapter applies the settings its client supports. See the [adapter option mapping](${ADAPTER_OPTIONS_URL}) for exceptions, including Platformatic's one in-flight request limit for idempotent sends. The library-defaults chart sets only brokers, client id and group id.`,
    '',
    markdownTable(
      ['Scenario', 'Produce calls', 'Acks', 'Linger', 'Batch size', 'Max in-flight', 'Compression', 'Idempotent'],
      produceRows,
    ),
    '',
    markdownTable(
      ['Scenario', 'Consume handler', 'Fetch min', 'Fetch max', 'Partition fetch max', 'Fetch max wait'],
      consumeRows,
    ),
  ];
}

/** "KafkaJS and Confluent", for the competitors taken from `--competitors-fallback`. */
function fallbackCompetitorsText({ competitorsFallback }) {
  return listText(competitorsFallback.competitors.map(clientLabel));
}

function sessionCellText(dataset) {
  const { competitors, core, competitorsFallback } = dataset.sessions;
  let text = `\`${competitors.sessionId}\`, ${competitors.tier} tier, count scale ${competitors.countScale}`;
  if (core.sessionId !== competitors.sessionId) text = `${text}; kafka-core from \`${core.sessionId}\``;
  if (competitorsFallback === undefined) return text;
  return `${text}; ${fallbackCompetitorsText(dataset.sessions)} from \`${competitorsFallback.sessionId}\``;
}

/**
 * One environment value of the competitors session, followed by the kafka-core session's value when kafka-core
 * comes from another session and the two differ, and likewise for the competitors from `--competitors-fallback`.
 */
function perSessionText(sessions, describe) {
  const { competitors, core, competitorsFallback } = sessions;
  const text = describe(competitors);
  const parts = [text];
  if (core.sessionId !== competitors.sessionId) {
    const coreText = describe(core);
    if (coreText !== text) parts.push(`kafka-core: ${coreText}`);
  }
  if (competitorsFallback !== undefined) {
    const fallbackText = describe(competitorsFallback);
    if (fallbackText !== text) parts.push(`${fallbackCompetitorsText(sessions)}: ${fallbackText}`);
  }
  return parts.join('; ');
}

function environmentText(datasets) {
  const rows = [
    ['Session', sessionCellText],
    ['Date', ({ sessions }) => perSessionText(sessions, (session) => session.startedAt.slice(0, 10))],
    ['Repetitions', ({ sessions }) => perSessionText(sessions, (session) => `${session.repetitions}, interleaved`)],
    [
      'Run verification',
      ({ sessions }) =>
        perSessionText(sessions, (session) =>
          session.plannedRuns === undefined
            ? '—'
            : `${session.passedRuns} of ${session.plannedRuns} scheduled runs passed, ${session.failedRuns} failed`,
        ),
    ],
    [
      'Clients',
      ({ sessions }) =>
        listText(
          CLIENTS.map((client) => {
            const session =
              client.id === CORE_CLIENT_ID
                ? sessions.core
                : sessions.competitorsFallback?.competitors.includes(client.id)
                  ? sessions.competitorsFallback
                  : sessions.competitors;
            const build = client.id === CORE_CLIENT_ID ? ` (\`${session.coreSha.slice(0, 12)}\`)` : '';
            return `${client.label} ${session.clientVersions[client.id]}${build}`;
          }),
        ),
    ],
    [
      'Runtimes',
      ({ sessions }) =>
        perSessionText(sessions, (session) =>
          listText(RUNTIMES.map((runtime) => `${runtime.label.split(' ')[0]} ${session.runtimeVersions[runtime.id]}`)),
        ),
    ],
    [
      'Host',
      ({ environment }) =>
        `${environment.cpuModel}, ${environment.cpuCount} CPUs, ${formatBytesAsGiB(environment.memoryBytes)}, ${environment.platform} ${environment.osRelease} ${environment.arch}`,
    ],
    [
      'Docker VM',
      ({ environment }) =>
        `Docker ${environment.dockerServerVersion}, ${environment.dockerVmCpus} vCPUs, ${formatBytesAsGiB(environment.dockerVmMemoryBytes)}`,
    ],
    [
      'Broker',
      ({ environment }) =>
        `\`${environment.brokerImage}\`, one KRaft node; ${cpusetSize(environment.brokerCpuset)} vCPUs (cpuset \`${environment.brokerCpuset}\`), ${formatBytesAsGiB(environment.brokerMemoryBytes)} memory, ${formatBytesAsGiB(environment.brokerHeapBytes)} heap, ${formatBytesAsGiB(environment.brokerTmpfsBytes)} tmpfs log`,
    ],
    [
      'Client container',
      ({ environment }) =>
        `${cpusetSize(environment.clientCpuset)} vCPUs (cpuset \`${environment.clientCpuset}\`), ${formatBytesAsGiB(environment.clientMemoryBytes)} memory, swap off; a fresh container per run`,
    ],
  ];
  return [
    '### Environment',
    '',
    `Every container runs on one Docker VM, each pinned to its own CPUs. Scenarios, fairness rules and the option mapping of each client are in the [benchmarks README](${BENCHMARKS_README_URL}).`,
    '',
    markdownTable(
      ['Setting', ...payloadColumns(datasets)],
      rows.map(([label, cellText]) => [label, ...datasets.map(cellText)]),
    ),
  ];
}

const CRC_AB_SCENARIOS_TEXT = listText(crcAbScenarios);

function formatStatRange(stat, format) {
  if (stat === null) return '—';
  return `${format(stat.median)} (${format(stat.min)}–${format(stat.max)})`;
}

function formatRecordsPerSecond(value) {
  return groupThousands(value.toFixed(0));
}

function formatPlatformaticComparison(comparison) {
  if (comparison === null) return '—';
  return `${comparison.ratio.toFixed(2)}× (${comparison.verdict})`;
}

function crcResultsText(crcVerification) {
  if (crcVerification === undefined) {
    return [
      'No CRC32C A/B session has been published on this page yet. Run the command above and regenerate the page with its session to add the results.',
    ];
  }
  const { session } = crcVerification;
  const rows = crcVerification.rows.map((row) => [
    scenarioLabel(row.scenario),
    runtimeLabel(row.runtime),
    formatCrc32cImplementations(row.crc32cImplementations),
    formatStatRange(row.crcOnRecordsPerSecond, formatRecordsPerSecond),
    formatStatRange(row.crcOffRecordsPerSecond, formatRecordsPerSecond),
    formatStatRange(row.throughputRatio, (value) => value.toFixed(3)),
    formatStatRange(row.crcOnCpuMicrosecondsPerRecord, (value) => value.toFixed(2)),
    formatStatRange(row.crcOffCpuMicrosecondsPerRecord, (value) => value.toFixed(2)),
    formatStatRange(row.cpuMicrosecondsPerRecordDelta, (value) => value.toFixed(2)),
    formatPlatformaticComparison(row.platformaticVersusCrcOn),
    formatPlatformaticComparison(row.platformaticVersusCrcOff),
  ]);
  const hasMixedProvider = crcVerification.rows.some((row) => Object.keys(row.crc32cImplementations).length > 1);
  const separatedRows = crcVerification.rows.filter((row) => row.crcOffVersusOn === 'better').length;
  const unconfirmedText =
    'their ranges overlap or a cell is noisy, so the per-pair values show the likely cost, not a confirmed one.';
  let verdictText = `The comparison rule separates the check-off runs from the check-on runs in ${separatedRows} of ${crcVerification.rows.length} rows; in the others ${unconfirmedText}`;
  if (separatedRows === 0) {
    verdictText = `The comparison rule separates the check-off runs from the check-on runs in no row: ${unconfirmedText}`;
  } else if (separatedRows === crcVerification.rows.length) {
    verdictText = 'The comparison rule separates the check-off runs from the check-on runs in every row.';
  }
  return [
    `Session \`${session.sessionId}\` (${session.startedAt.slice(0, 10)}), kafka-core \`${session.coreSha.slice(0, 12)}\`, ${session.tier} tier, ${session.repetitions} pairs per row, ${session.passedRuns} of ${session.plannedRuns} scheduled runs passed. Values are medians with min–max.`,
    '',
    markdownTable(
      [
        'Scenario',
        'Runtime',
        'CRC32C provider',
        'Check on (records/s)',
        'Check off (records/s)',
        'Off/on per pair',
        'CPU µs/record, on',
        'CPU µs/record, off',
        'CPU µs/record added',
        'Platformatic vs on',
        'Platformatic vs off',
      ],
      rows,
    ),
    '',
    'Off/on per pair is the throughput with the check off over the throughput with it on, and CPU µs/record added is the process CPU the check adds to each record, both taken within each pair. Platformatic vs on is the cross-client gap as the comparison charts show it; Platformatic vs off is the gap that remains once CRC verification is removed, so the difference between the two is the part the CRC cost explains.',
    '',
    verdictText,
    ...(hasMixedProvider
      ? [
          '',
          'A mixed provider means some runs with the check on used the native and others the JavaScript implementation, so that row mixes both measurements.',
        ]
      : []),
  ];
}

/** The A/B command; pinned to the measured session's seed and kafka-core commit once results exist. */
function crcCommand(crcVerification) {
  const parts = [
    'pnpm benchmarks:run --tier full',
    `--scenarios ${crcAbScenarios.join(',')}`,
    '--clients kafka-core,platformatic --crc-ab',
  ];
  if (crcVerification !== undefined) {
    const { seed, coreSha } = crcVerification.session;
    parts.push(`--seed ${seed} --core-ref ${coreSha}`);
  }
  return parts.join(' ');
}

function crcVerificationText(crcVerification) {
  return [
    '## CRC32C verification cost',
    '',
    `kafka-core verifies the CRC32C checksum of every record batch it consumes, using \`@node-rs/crc32\` when that optional package loads and a JavaScript implementation otherwise. The other clients skip this check. An opt-in A/B test measures its cost inside kafka-core: each ${CRC_AB_SCENARIOS_TEXT} run with \`checkCrcs\` on, the default, is paired with a run with \`ConsumerConfig.checkCrcs: false\` from the same round. The comparison charts above always keep the check on.`,
    '',
    'Both runs of a pair use the same kafka-core commit, runtime, broker, resource limits, 1 KiB records, normalized consumer settings, warm-up and replay counts, and run back to back in a seeded order. Each run reads a freshly seeded topic with fresh consumer groups and must read the expected record and byte counts. The CRC32C provider is the implementation active at the end of each run with the check on; small batches can use JavaScript until the native package has loaded, and the native package is optional, so a run without it verifies in JavaScript throughout.',
    '',
    '```sh',
    crcCommand(crcVerification),
    'pnpm docs:benchmarks --crc "benchmarks/results/raw/SESSION_ID"',
    '```',
    '',
    ...crcResultsText(crcVerification),
  ];
}

function reproduceText(dataset) {
  const { seed, tier } = dataset.sessions.competitors;
  return [
    '## How to reproduce',
    '',
    'Run from the repository root with Docker running. The command pins the measured kafka-core commit, and the seed repeats the run order for the same set of supported clients. Message counts come from the current runner.',
    '',
    '\`\`\`sh',
    `pnpm benchmarks:run --tier ${tier} --seed ${seed} --core-ref ${dataset.sessions.core.coreSha}`,
    '\`\`\`',
    '',
    'On macOS, prefix the benchmark command with \`caffeinate -is\` while connected to AC power to keep the Mac awake.',
    '',
    'To regenerate the page, replace \`SESSION_ID\` with the session directory name printed by the runner.',
    '',
    '\`\`\`sh',
    'session_dir="benchmarks/results/raw/SESSION_ID"',
    'pnpm docs:benchmarks --competitors "$session_dir" --core "$session_dir"',
    '\`\`\`',
    '',
    '### Results from other hardware',
    '',
    `To contribute results from another machine, run \`pnpm benchmarks:doctor\` and fix what it reports. Run the benchmark above, then [open an issue](${NEW_ISSUE_URL}) with the session's \`summary.json\` and \`report.md\` from \`benchmarks/results/raw/<session>/\`.`,
    '',
  ];
}

function renderPage(comparison) {
  const datasets = orderedDatasets(comparison);
  const lines = [
    '---',
    'title: Benchmarks',
    "description: Throughput, latency and memory benchmarks for kafka-core, Platformatic, KafkaJS and Confluent's client on Node.js and Bun using 1 KiB message values",
    'order: 12',
    'section: reference',
    '---',
    '',
    '<!-- Generated by scripts/generate-benchmark-docs.mjs. Edit the script, not this file. -->',
    '',
    introText(),
    '',
    '## Read this first',
    '',
    ...CAVEATS.map((caveat) => `- ${caveat}`),
    '',
    ...platformaticComparisonText(datasets[0]),
    '',
    ...crcVerificationText(comparison.crcVerification),
    '',
    '## Setup',
    '',
    ...payloadText(),
    '',
    ...recordCountsText(datasets),
    '',
    ...wireSettingsText(datasets),
    '',
    ...environmentText(datasets),
  ];
  let currentSection = null;
  for (const chart of CHARTS) {
    if (!datasets.some((dataset) => dataset.workload.some((entry) => entry.scenario === chart.scenario))) continue;
    if (chart.section !== currentSection) {
      currentSection = chart.section;
      lines.push('', `## ${chart.section}`);
    }
    if (chart.heading !== undefined) lines.push('', `### ${chart.heading}`);
    lines.push('', chart.description, '', ...chartSection(chart, datasets[0]));
  }
  lines.push('', ...installSizeText(comparison), '', ...reproduceText(datasets[0]));
  return lines.join('\n');
}

// ---------------------------------------------------------------------------------------------------

const PRINT_WIDTH = 120;

/**
 * `JSON.stringify(value, null, 2)`, except that an array of primitives stays on one line when it fits
 * within the repository's Prettier print width, as Prettier prints it. Keeps the file stable under
 * `pnpm format:check` without depending on Prettier here.
 */
function formatJson(value, indent = '', linePrefixLength = 0, suffixLength = 0) {
  if (value === null || typeof value !== 'object') return JSON.stringify(value);
  const innerIndent = `${indent}  `;
  if (Array.isArray(value)) {
    if (value.length === 0) return '[]';
    const isPrimitiveArray = value.every((item) => item === null || typeof item !== 'object');
    const inline = `[${value.map((item) => JSON.stringify(item)).join(', ')}]`;
    if (isPrimitiveArray && linePrefixLength + inline.length + suffixLength <= PRINT_WIDTH) return inline;
    const items = value.map((item, index) => {
      const comma = index < value.length - 1 ? 1 : 0;
      return `${innerIndent}${formatJson(item, innerIndent, innerIndent.length, comma)}`;
    });
    return `[\n${items.join(',\n')}\n${indent}]`;
  }
  const entries = Object.entries(value);
  if (entries.length === 0) return '{}';
  const lines = entries.map(([key, entry], index) => {
    const prefix = `${innerIndent}${JSON.stringify(key)}: `;
    const comma = index < entries.length - 1 ? 1 : 0;
    return `${prefix}${formatJson(entry, innerIndent, prefix.length, comma)}`;
  });
  return `{\n${lines.join(',\n')}\n${indent}}`;
}

function parseOptions() {
  const { values } = parseArgs({
    options: {
      competitors: { type: 'string' },
      core: { type: 'string' },
      'core-fallback': { type: 'string' },
      'competitors-fallback': { type: 'string' },
      crc: { type: 'string' },
      check: { type: 'boolean', default: false },
    },
  });
  const hasSessions = values.competitors !== undefined || values.core !== undefined;
  if (hasSessions && (values.competitors === undefined || values.core === undefined)) {
    throw new Error('Pass both --competitors and --core, or neither to re-render from the committed JSON.');
  }
  return values;
}

/** The committed comparison, or an empty one when the JSON does not exist yet. */
function readCommittedComparison() {
  if (!existsSync(DATA_PATH)) return { datasets: {} };
  const committed = readJson(DATA_PATH);
  if (committed.schemaVersion !== SCHEMA_VERSION) {
    throw new Error(`${DATA_PATH} has schemaVersion ${committed.schemaVersion}; this script reads ${SCHEMA_VERSION}.`);
  }
  return committed;
}

/** Every output file and its expected content. */
function expectedOutputs(options) {
  const committed = readCommittedComparison();
  const { datasets } = committed;
  // The same directory is often passed twice; each session reads hundreds of run files.
  const sessionsByPath = new Map();
  const load = (directory) => {
    const path = resolve(directory);
    if (!sessionsByPath.has(path)) sessionsByPath.set(path, loadSession(path));
    return sessionsByPath.get(path);
  };
  const crcVerification =
    options.crc === undefined ? committed.crcVerification : buildCrcVerification(load(options.crc));
  if (options.competitors !== undefined) {
    const dataset = buildDataset({
      competitors: load(options.competitors),
      core: load(options.core),
      coreFallback: load(options['core-fallback'] ?? options.competitors),
      competitorsFallback: load(options['competitors-fallback'] ?? options.competitors),
    });
    if (dataset.payload !== DOCS_PAYLOAD.id) {
      throw new Error(`The docs page requires a ${DOCS_PAYLOAD.label} session (payload ${DOCS_PAYLOAD.id}).`);
    }
    datasets[DOCS_PAYLOAD.id] = dataset;
  }
  if (datasets[DOCS_PAYLOAD.id] === undefined) {
    throw new Error(`${DATA_PATH} holds no results; pass --competitors and --core session directories.`);
  }
  const comparison = {
    schemaVersion: SCHEMA_VERSION,
    status: 'draft',
    generator: 'scripts/generate-benchmark-docs.mjs',
    datasets: { [DOCS_PAYLOAD.id]: datasets[DOCS_PAYLOAD.id] },
    ...(crcVerification === undefined ? {} : { crcVerification }),
  };
  return new Map([
    [DATA_PATH, `${formatJson(comparison)}\n`],
    [PAGE_PATH, renderPage(comparison)],
  ]);
}

/** Throws when a competitor's pinned version differs from the one `CLIENT_COVERAGE` was checked against. */
function assertClientCoverageIsCurrent() {
  const manifest = readJson(BENCHMARKS_MANIFEST_PATH);
  const pinnedVersions = { ...manifest.dependencies, ...manifest.optionalDependencies };
  // Every competitor in CLIENTS, so a newly added one without a checked version fails too.
  const details = CLIENTS.filter(
    ({ id, packageName }) =>
      id !== CORE_CLIENT_ID && pinnedVersions[packageName] !== CLIENT_COVERAGE_CHECKED_VERSIONS[packageName],
  ).map(
    ({ packageName }) =>
      `${packageName} is pinned at ${pinnedVersions[packageName] ?? 'nothing'}, checked at ${CLIENT_COVERAGE_CHECKED_VERSIONS[packageName] ?? 'nothing'}`,
  );
  if (details.length === 0) return;
  throw new Error(
    `CLIENT_COVERAGE in scripts/generate-benchmark-docs.mjs is out of date: ${details.join('; ')}. Re-check what each client implements, then update CLIENT_COVERAGE and CLIENT_COVERAGE_CHECKED_VERSIONS.`,
  );
}

function main() {
  assertClientCoverageIsCurrent();
  const options = parseOptions();
  const outputs = expectedOutputs(options);
  if (options.check) {
    const outdated = [...outputs].filter(
      ([path, content]) => !existsSync(path) || readFileSync(path, 'utf8') !== content,
    );
    for (const [path] of outdated) console.error(`out of date: ${path}`);
    if (outdated.length > 0) {
      console.error('Run node scripts/generate-benchmark-docs.mjs to regenerate.');
      process.exitCode = 1;
    }
    return;
  }
  mkdirSync(dirname(DATA_PATH), { recursive: true });
  for (const [path, content] of outputs) writeFileSync(path, content);
  console.log(`wrote ${outputs.size} files`);
}

main();
