import assert from 'node:assert/strict';
import { it } from 'node:test';
import type { ClientAdapter } from '../adapters/types.ts';
import { scenarios } from '../spec.ts';
import { createRunSpec } from '../../runner/schedule.ts';
import { runConsumeScenario } from './consume.ts';
import { ClientTracker } from './harness.ts';

it('replays one seeded topic with independent groups and excludes every pass warm-up', async () => {
  const definition = scenarios.C1;
  const spec = {
    ...createRunSpec({
      cell: { scenario: 'C1', client: 'kafka-core', runtime: 'node26', profile: 'normalized', series: 'kafka-core' },
      runId: 'test',
      repetition: 1,
      context: { tier: 'smoke', brokers: ['broker:9092'], countScale: 1 },
    }),
    messageCount: 3,
    warmupCount: 1,
    consumePasses: 2,
  };
  const events: string[] = [];
  const adapter: ClientAdapter = {
    id: 'kafka-core',
    packageName: 'test',
    version: () => 'test',
    capabilityGaps: () => [],
    createProducer() {
      throw new Error('unexpected producer');
    },
    createConsumer: () => ({
      async connect() {},
      async start(options) {
        assert.equal(options.topic, spec.topic);
        events.push(options.groupId);
        for (let index = 0; index < 4; index++) options.onMessage(Buffer.from('x'));
      },
      async disconnect() {
        events.push('disconnect');
      },
    }),
  };
  const observed = { producedRecords: 0, consumedRecords: 0, consumedBytes: 0 };
  const result = await runConsumeScenario({
    spec,
    definition,
    adapter,
    adapterOptions: {
      brokers: spec.brokers,
      clientId: 'test',
      profile: spec.profile,
      wire: spec.wire,
      checkCrcs: spec.checkCrcs,
      usesAsyncHandler: spec.usesAsyncHandler,
    },
    records: [],
    clients: new ClientTracker(),
    observed,
  });
  assert.deepEqual(events, [`${spec.groupId}-pass-1`, 'disconnect', `${spec.groupId}-pass-2`, 'disconnect']);
  assert.equal(result.records, 6);
  assert.equal(result.bytes, 6);
  assert.equal(observed.consumedRecords, 8);
  assert.equal(observed.consumedBytes, 8);
});
