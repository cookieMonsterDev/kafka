import assert from 'node:assert/strict';
import { describe, it } from 'node:test';

import { parseRunArgs, UsageError } from './args.ts';

function parse(args: string[]) {
  const parsed = parseRunArgs(args);
  assert.ok(parsed !== null);
  return parsed;
}

describe('parseRunArgs', () => {
  it('accepts --payload medium from existing 1 KiB commands', () => {
    assert.deepEqual(
      parse(['--tier', 'standard', '--payload', 'medium', '--seed', '1']),
      parse(['--tier', 'standard', '--seed', '1']),
    );
  });

  it('rejects the retired 100 B payload and any other payload', () => {
    assert.throws(() => parseRunArgs(['--payload', 'small']), {
      name: UsageError.name,
      message: /every run uses 1 KiB values \(medium\), got "small": the 100 B workload was retired/,
    });
    assert.throws(() => parseRunArgs(['--payload', 'large']), { name: UsageError.name, message: /got "large"$/ });
  });

  it('turns on the CRC32C A/B test only when asked', () => {
    assert.equal(parse(['--tier', 'full']).isCrcAbTest, false);
    assert.equal(parse(['--tier', 'full', '--crc-ab']).isCrcAbTest, true);
  });

  it('turns on the async handler control only when asked', () => {
    assert.equal(parse(['--tier', 'full']).isAsyncHandlerTest, false);
    assert.equal(parse(['--tier', 'full', '--async-handler']).isAsyncHandlerTest, true);
  });

  it('rejects an async handler selection without a kafka-core eachMessage consume run', () => {
    const fails = (args: string[], message: RegExp) =>
      assert.throws(() => parseRunArgs(['--async-handler', ...args]), { name: UsageError.name, message });
    fails(['--clients', 'platformatic'], /--clients must include kafka-core/);
    fails(['--scenarios', 'P2,C2'], /--scenarios must include one of C1, C3, C4/);
  });

  it('rejects an A/B selection without a kafka-core run with CRC checks on to pair with', () => {
    const fails = (args: string[], message: RegExp) =>
      assert.throws(() => parseRunArgs(['--crc-ab', ...args]), { name: UsageError.name, message });
    fails(['--clients', 'platformatic'], /--clients must include kafka-core/);
    fails(['--scenarios', 'P2,C4'], /--scenarios must include one of C1, C2, C3/);
    fails(['--scenarios', 'C1', '--profiles', 'defaults'], /--profiles must include normalized/);
  });
});
