import assert from 'node:assert/strict';
import { describe, it } from 'node:test';

import { headerValueBytes, payloadShape } from '../client/payload.ts';
import { scenarioIds, tiers } from '../client/spec.ts';
import type { RunSpec } from '../client/spec.ts';
import { asyncHandlerSeries, crcOffSeries } from './aggregate.ts';
import { deriveBudget, minimumVmCpus, minimumVmMemoryBytes } from './budget.ts';
import { buildSchedule, createRunSpec, runCounts } from './schedule.ts';
import type { ScheduleOptions } from './schedule.ts';

// Generous per-record allowance for the record batch framing, header names and log indexes.
const recordOverheadBytes = 64;
// Room for the internal topics and for error in the per-record estimate.
const tmpfsUsableRatio = 0.75;

describe('runCounts', () => {
  const { brokerTmpfsBytes } = deriveBudget({ cpus: minimumVmCpus, memoryBytes: minimumVmMemoryBytes });

  for (const tier of tiers) {
    it(`keeps every ${tier} topic inside the broker tmpfs`, () => {
      const { keyBytes, valueBytes, headerCount } = payloadShape;
      const recordBytes = keyBytes + valueBytes + headerCount * headerValueBytes + recordOverheadBytes;
      for (const scenario of scenarioIds) {
        const counts = runCounts(tier, scenario, 1);
        const topicBytes = (counts.messageCount + counts.warmupCount) * recordBytes;
        assert.ok(topicBytes < brokerTmpfsBytes * tmpfsUsableRatio, `${scenario}: about ${topicBytes} bytes`);
      }
    });
  }

  it('scales record counts and timeouts but never the startup scenario', () => {
    const base = runCounts('standard', 'P2', 1);
    const scaled = runCounts('standard', 'P2', 2);
    assert.equal(scaled.messageCount, base.messageCount * 2);
    assert.equal(scaled.warmupCount, base.warmupCount * 2);
    assert.equal(scaled.timeoutMs, base.timeoutMs * 2);
    assert.deepEqual(runCounts('standard', 'L1', 8), runCounts('standard', 'L1', 1));
  });

  it('replays full-tier consume cells without adding records to the seeded topic', () => {
    const cell = {
      scenario: 'C1',
      client: 'kafka-core',
      runtime: 'node26',
      profile: 'normalized',
      series: 'kafka-core',
    } as const;
    const options = { cell, repetition: 1, runId: 'test' };
    const context = { countScale: 1, brokers: ['broker:9092'] } as const;
    const full = createRunSpec({ ...options, context: { ...context, tier: 'full' } });
    const standard = createRunSpec({ ...options, context: { ...context, tier: 'standard' } });
    assert.equal(full.messageCount, standard.messageCount);
    assert.equal(full.warmupCount, standard.warmupCount);
    assert.equal(full.consumePasses, 9);
    assert.equal(full.timeoutMs, standard.timeoutMs * 9);
    assert.equal(standard.consumePasses, undefined);
  });
});

describe('buildSchedule', () => {
  const options: ScheduleOptions = {
    tier: 'full',
    scenarios: ['P2', 'C1', 'C2', 'C3', 'C4'],
    clients: ['kafka-core', 'platformatic'],
    runtimes: ['node24', 'bun'],
    profiles: ['normalized', 'defaults'],
    isAaTest: false,
    isCrcAbTest: true,
    isAsyncHandlerTest: false,
    repetitions: 3,
    seed: 7,
    support: null,
    countScale: 1,
    brokers: ['broker:9092'],
    runTag: 'test',
  };

  /** What a run is measured with, apart from the CRC check itself. */
  function measuredSettings(spec: RunSpec) {
    const { client, runtime, profile, repetition, scenario, payload, seed, wire, partitions } = spec;
    const { messageCount, warmupCount, consumePasses, timeoutMs } = spec;
    return {
      ...{ client, runtime, profile, repetition, scenario, payload, seed, wire, partitions },
      ...{ messageCount, warmupCount, consumePasses, timeoutMs },
    };
  }

  it('adds a CRC-off kafka-core run to C1, C2 and C3 under the normalized profile only', () => {
    const crcOff = buildSchedule(options).filter((spec) => spec.series === crcOffSeries);
    assert.deepEqual([...new Set(crcOff.map((spec) => spec.scenario))].sort(), ['C1', 'C2', 'C3']);
    assert.ok(crcOff.every((spec) => spec.profile === 'normalized' && spec.client === 'kafka-core'));
    assert.ok(crcOff.every((spec) => !spec.checkCrcs));
    assert.equal(crcOff.length, 3 * 2 * options.repetitions);
  });

  it('runs each pair back to back with the same settings and a fresh topic and group', () => {
    const specs = buildSchedule(options);
    const orders = new Set<string>();
    for (const [index, spec] of specs.entries()) {
      if (spec.series !== crcOffSeries) continue;
      const previous = specs[index - 1];
      const next = specs[index + 1];
      const partner = [previous, next].find(
        (candidate) =>
          candidate?.series === 'kafka-core' &&
          candidate.scenario === spec.scenario &&
          candidate.runtime === spec.runtime &&
          candidate.profile === spec.profile,
      );
      assert.ok(partner, `${spec.runId} has no adjacent run with CRC checks on`);
      assert.equal(partner.checkCrcs, true);
      assert.deepEqual(measuredSettings(spec), measuredSettings(partner));
      assert.equal(spec.consumePasses, 9);
      assert.notEqual(spec.topic, partner.topic);
      assert.notEqual(spec.groupId, partner.groupId);
      orders.add(partner === previous ? 'on first' : 'off first');
    }
    assert.deepEqual([...orders].sort(), ['off first', 'on first']);
  });

  it('adds no CRC-off runs without the A/B test', () => {
    const specs = buildSchedule({ ...options, isCrcAbTest: false });
    assert.ok(specs.every((spec) => spec.checkCrcs && spec.series !== crcOffSeries));
  });

  it('adds an async handler kafka-core run to the eachMessage consume scenarios under every profile', () => {
    const specs = buildSchedule({ ...options, isCrcAbTest: false, isAsyncHandlerTest: true });
    const control = specs.filter((spec) => spec.series === asyncHandlerSeries);
    assert.deepEqual([...new Set(control.map((spec) => spec.scenario))].sort(), ['C1', 'C3', 'C4']);
    assert.deepEqual([...new Set(control.map((spec) => spec.profile))].sort(), ['defaults', 'normalized']);
    assert.ok(control.every((spec) => spec.client === 'kafka-core' && spec.usesAsyncHandler && spec.checkCrcs));
    assert.ok(specs.every((spec) => spec.usesAsyncHandler === (spec.series === asyncHandlerSeries)));
  });

  it('adds no async handler runs without the control', () => {
    const specs = buildSchedule(options);
    assert.ok(specs.every((spec) => !spec.usesAsyncHandler && spec.series !== asyncHandlerSeries));
  });
});
