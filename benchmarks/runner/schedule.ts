// Matrix expansion and seeded interleaving: every round runs each cell once, in an order shuffled
// from the session seed, so thermal and background drift spreads across clients instead of biasing one.

import { createRandom } from '../client/payload.ts';
import { isEachMessageConsume, payloadSeed, currentPayload, scenarioIds, scenarios } from '../client/spec.ts';
import type { ClientId, Profile, RunSpec, RuntimeId, ScenarioId, Tier } from '../client/spec.ts';
import { aaSeries, asyncHandlerSeries, baselineSeries, crcOffSeries } from './aggregate.ts';
import type { SupportMatrix } from './types.ts';

export const topicPartitions = 3;

/**
 * Per-run sizes. A produce run writes `warmupCount + messageCount` records; a consume run's topic is
 * seeded with `warmupCount + messageCount` records. For E1, `messageCount` is `rate × duration`.
 */
export interface RunCounts {
  messageCount: number;
  warmupCount: number;
  rateMessagesPerSecond: number;
  durationMs: number;
  timeoutMs: number;
}

function sized(messageCount: number, warmupCount: number, timeoutMs: number): RunCounts {
  return { messageCount, warmupCount, rateMessagesPerSecond: 0, durationMs: 0, timeoutMs };
}

function rated(rateMessagesPerSecond: number, durationMs: number, warmupCount: number, timeoutMs: number): RunCounts {
  const messageCount = Math.round((rateMessagesPerSecond * durationMs) / 1000);
  return { messageCount, warmupCount, rateMessagesPerSecond, durationMs, timeoutMs };
}

type CountTable = Readonly<Record<ScenarioId, RunCounts>>;

// Smoke checks the harness in minutes.
const smokeCounts: CountTable = {
  P1: sized(2_000, 200, 120_000),
  P2: sized(20_000, 2_000, 120_000),
  P3: sized(50_000, 5_000, 120_000),
  P4: sized(50_000, 5_000, 120_000),
  P5: sized(50_000, 5_000, 120_000),
  C1: sized(50_000, 5_000, 120_000),
  C2: sized(50_000, 5_000, 120_000),
  C3: sized(50_000, 5_000, 120_000),
  C4: sized(50_000, 5_000, 120_000),
  E1: rated(1_000, 5_000, 500, 120_000),
  L1: sized(1, 0, 60_000),
};

// Standard counts aim at a 10 to 20 s measured window for the slowest client, and each run's topic must fit
// the broker's tmpfs (README, "Calibrating"). Storage caps consume counts before every client can reach the
// target window: 1.4M records including warm-up fit within the schedule test's 75% tmpfs budget.
const standardCounts: CountTable = {
  P1: sized(120_000, 5_000, 300_000),
  P2: sized(1_200_000, 60_000, 300_000),
  P3: sized(350_000, 17_500, 300_000),
  P4: sized(250_000, 12_500, 300_000),
  P5: sized(350_000, 17_500, 300_000),
  C1: sized(1_350_000, 50_000, 300_000),
  C2: sized(1_350_000, 50_000, 300_000),
  C3: sized(1_350_000, 50_000, 300_000),
  C4: sized(1_350_000, 50_000, 300_000),
  E1: rated(5_000, 15_000, 5_000, 120_000),
  L1: sized(1, 0, 60_000),
};

/** Counts for one scenario after `countScale`; L1 is never scaled. The full tier uses the standard counts. */
export function runCounts(tier: Tier, scenario: ScenarioId, countScale: number): RunCounts {
  const kind = scenarios[scenario].kind;
  const base = (tier === 'smoke' ? smokeCounts : standardCounts)[scenario];
  if (kind === 'startup') {
    return base;
  }
  const timeoutMs = Math.round(base.timeoutMs * Math.max(1, countScale));
  if (kind === 'e2e') {
    const durationMs = Math.max(1000, Math.round(base.durationMs * countScale));
    return rated(base.rateMessagesPerSecond, durationMs, base.warmupCount, timeoutMs);
  }
  return sized(
    Math.max(1, Math.round(base.messageCount * countScale)),
    Math.round(base.warmupCount * countScale),
    timeoutMs,
  );
}

/** Full-tier consume runs replay their seeded topic this many times (README, "Calibrating"). */
const fullConsumePasses = 9;

/** Consume scenarios the CRC32C A/B test (`--crc-ab`) covers: per message, batch and gzip. */
export const crcAbScenarios: readonly ScenarioId[] = ['C1', 'C2', 'C3'];

/** The A/B test holds the consumer settings fixed, so it runs only under the normalized profile. */
export const crcAbProfile: Profile = 'normalized';

/** Consume scenarios that use `eachMessage`, where the async handler control (`--async-handler`) runs. */
export const asyncHandlerScenarios: readonly ScenarioId[] = scenarioIds.filter((id) =>
  isEachMessageConsume(scenarios[id]),
);

export function defaultScenarios(tier: Tier): ScenarioId[] {
  return scenarioIds.filter((id) => scenarios[id].tiers.includes(tier));
}

/** Smoke checks the harness with the headline profile only; the larger tiers add `defaults`. */
export function defaultProfiles(tier: Tier): Profile[] {
  return tier === 'smoke' ? ['normalized'] : ['normalized', 'defaults'];
}

export interface Series {
  client: ClientId;
  label: string;
}

export interface SeriesOptions {
  /** Adds the A/A series `kafka-core#2`. */
  isAaTest: boolean;
  /** Adds the CRC32C A/B series `kafka-core#crc-off`, which consumes with `checkCrcs: false`. */
  isCrcAbTest: boolean;
  /** Adds the control series `kafka-core#async-handler`, which consumes with an `async` handler. */
  isAsyncHandlerTest: boolean;
}

export function seriesFor(clients: readonly ClientId[], options: SeriesOptions): Series[] {
  const series: Series[] = clients.map((client) => ({ client, label: client }));
  if (!clients.includes('kafka-core')) {
    return series;
  }
  if (options.isAaTest) {
    series.push({ client: 'kafka-core', label: aaSeries });
  }
  if (options.isCrcAbTest) {
    series.push({ client: 'kafka-core', label: crcOffSeries });
  }
  if (options.isAsyncHandlerTest) {
    series.push({ client: 'kafka-core', label: asyncHandlerSeries });
  }
  return series;
}

/** Whether a series runs in a scenario and profile: the A/B and control series only where they apply. */
function seriesRunsIn(series: Series, scenario: ScenarioId, profile: Profile): boolean {
  if (series.label === crcOffSeries) {
    return crcAbScenarios.includes(scenario) && profile === crcAbProfile;
  }
  if (series.label === asyncHandlerSeries) {
    return asyncHandlerScenarios.includes(scenario);
  }
  return true;
}

export interface ScheduleCell {
  scenario: ScenarioId;
  client: ClientId;
  series: string;
  runtime: RuntimeId;
  profile: Profile;
}

export interface ScheduleOptions extends SeriesOptions {
  tier: Tier;
  /** Defaults to the scenarios whose `tiers` include `tier`. */
  scenarios?: readonly ScenarioId[];
  clients: readonly ClientId[];
  runtimes: readonly RuntimeId[];
  /** Defaults to `defaultProfiles(tier)`; each scenario still runs only under its own `profiles`. */
  profiles?: readonly Profile[];
  repetitions: number;
  /** Seed of the per-round shuffle only; record contents always come from `payloadSeed`. */
  seed: number;
  /** Cells marked unsupported here are dropped; null keeps every cell. */
  support: SupportMatrix | null;
  countScale: number;
  brokers: readonly string[];
  /** Short filesystem-safe tag that makes run ids (and so topics) unique across sessions. */
  runTag: string;
}

function isSupported(support: SupportMatrix | null, client: ClientId, runtime: RuntimeId): boolean {
  if (support === null) {
    return true;
  }
  const cell = support.cells.find((candidate) => candidate.client === client && candidate.runtime === runtime);
  return cell?.supported !== false;
}

export function expandCells(options: ScheduleOptions): ScheduleCell[] {
  const scenarioList = options.scenarios ?? defaultScenarios(options.tier);
  const profileList = options.profiles ?? defaultProfiles(options.tier);
  const cells: ScheduleCell[] = [];
  for (const scenario of scenarioList) {
    const profiles = profileList.filter((profile) => scenarios[scenario].profiles.includes(profile));
    for (const series of seriesFor(options.clients, options)) {
      for (const runtime of options.runtimes) {
        if (!isSupported(options.support, series.client, runtime)) {
          continue;
        }
        for (const profile of profiles.filter((candidate) => seriesRunsIn(series, scenario, candidate))) {
          cells.push({ scenario, client: series.client, series: series.label, runtime, profile });
        }
      }
    }
  }
  return cells;
}

function toIdPart(text: string): string {
  return text.toLowerCase().replace(/[^a-z0-9]+/g, '-');
}

export interface RunSpecContext {
  tier: Tier;
  countScale: number;
  brokers: readonly string[];
}

export interface RunSpecOptions {
  cell: ScheduleCell;
  /** 1-based round number; 0 for runs outside the measured schedule, such as the broker warm-up. */
  repetition: number;
  /** Unique and filesystem-safe (lowercase, digits, dashes); also names the topic and group. */
  runId: string;
  context: RunSpecContext;
}

export function createRunSpec(options: RunSpecOptions): RunSpec {
  const { cell, repetition, runId, context } = options;
  const counts = runCounts(context.tier, cell.scenario, context.countScale);
  const consumePasses =
    context.tier === 'full' && scenarios[cell.scenario].kind === 'consume' ? fullConsumePasses : undefined;
  return {
    runId,
    scenario: cell.scenario,
    client: cell.client,
    runtime: cell.runtime,
    profile: cell.profile,
    series: cell.series,
    repetition,
    brokers: [...context.brokers],
    topic: `bench-${runId}`,
    partitions: topicPartitions,
    groupId: `bench-${runId}`,
    payload: currentPayload,
    seed: payloadSeed,
    messageCount: counts.messageCount,
    warmupCount: counts.warmupCount,
    consumePasses,
    rateMessagesPerSecond: counts.rateMessagesPerSecond,
    durationMs: counts.durationMs,
    wire: scenarios[cell.scenario].wire,
    timeoutMs: counts.timeoutMs * (consumePasses ?? 1),
    checkCrcs: cell.series !== crcOffSeries,
    usesAsyncHandler: cell.series === asyncHandlerSeries,
  };
}

function shuffleInPlace<T>(items: T[], random: () => number): void {
  for (let index = items.length - 1; index > 0; index--) {
    const swapIndex = Math.floor(random() * (index + 1));
    const item = items[index] as T;
    items[index] = items[swapIndex] as T;
    items[swapIndex] = item;
  }
}

/** What the two cells of a CRC32C A/B pair share. */
function pairKey(cell: ScheduleCell): string {
  return `${cell.scenario}|${cell.runtime}|${cell.profile}`;
}

/**
 * Groups the cells into the units a round shuffles: one cell each, except that a CRC32C A/B cell joins its
 * kafka-core cell with CRC checks on, so the two variants of a pair always run back to back.
 */
function shuffleUnits(cells: readonly ScheduleCell[]): ScheduleCell[][] {
  const crcOffCells = new Map(
    cells.filter((cell) => cell.series === crcOffSeries).map((cell) => [pairKey(cell), cell] as const),
  );
  const units: ScheduleCell[][] = [];
  for (const cell of cells) {
    if (cell.series === crcOffSeries) {
      continue;
    }
    const partner = cell.series === baselineSeries ? crcOffCells.get(pairKey(cell)) : undefined;
    units.push(partner === undefined ? [cell] : [cell, partner]);
  }
  return units;
}

/**
 * All runs of a session in execution order: `repetitions` rounds, each a seeded shuffle of every cell. A
 * CRC32C A/B pair moves through the shuffle as one unit, its two runs in a seeded order of their own.
 */
export function buildSchedule(options: ScheduleOptions): RunSpec[] {
  const units = shuffleUnits(expandCells(options));
  const random = createRandom(options.seed);
  const specs: RunSpec[] = [];
  for (let repetition = 1; repetition <= options.repetitions; repetition++) {
    const round = [...units];
    shuffleInPlace(round, random);
    const orderedCells = round.flatMap((unit) => (unit.length > 1 && random() < 0.5 ? [...unit].reverse() : unit));
    for (const cell of orderedCells) {
      const sequence = String(specs.length + 1).padStart(4, '0');
      const runId = [options.runTag, sequence, cell.scenario, cell.series, cell.runtime, cell.profile, `r${repetition}`]
        .map(toIdPart)
        .join('-');
      specs.push(createRunSpec({ cell, repetition, runId, context: options }));
    }
  }
  return specs;
}
