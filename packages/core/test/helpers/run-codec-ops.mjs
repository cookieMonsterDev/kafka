/**
 * Subprocess driver for the codec worker pool: runs codec ops without stopping the pool, so the
 * process only exits if idle workers leave the event loop free. Runtime-agnostic: run it with
 * `node` or `bun` (`process.execPath`).
 *
 * Usage: `<runtime> run-codec-ops.mjs <scenario>`, where scenario is one of:
 * - `single`: one snappy compress (the pool spawns more workers than it uses)
 * - `round-trip`: compress and decompress with every off-thread codec
 * - `concurrent`: more simultaneous jobs than pool workers, so jobs queue
 * - `rejected`: a decompress the worker rejects
 *
 * Prints one JSON line to stdout: `{ ok, scenario }` or `{ ok: false, message }`.
 */
import './register-src-resolve.mjs';

const { CODEC_WORKER_MIN_BYTES, runCodecOp } = await import('../../src/protocol/compression/off-thread.ts');

const [, , scenario] = process.argv;

function workerSizedPayload(label) {
  // Deterministic incompressible bytes so both compress and decompress stay above the worker threshold.
  const out = Buffer.allocUnsafe(CODEC_WORKER_MIN_BYTES);
  let state = 0x9e3779b9;
  for (let i = 0; i < label.length; i++) {
    state = (Math.imul(state ^ label.charCodeAt(i), 2654435761) + i) >>> 0;
  }
  for (let i = 0; i < out.length; i++) {
    state = (Math.imul(state, 1664525) + 1013904223) >>> 0;
    out[i] = state >>> 24;
  }
  return out;
}

async function roundTrip(codec, input) {
  const compressed = await runCodecOp(`${codec}-compress`, input);
  const output = await runCodecOp(`${codec}-decompress`, compressed);
  if (!output.equals(input)) throw new Error(`${codec} round trip mismatch`);
}

const scenarios = {
  single: async () => {
    await runCodecOp('snappy-compress', workerSizedPayload('single'));
  },
  'round-trip': async () => {
    await roundTrip('snappy', workerSizedPayload('round-trip snappy'));
    await roundTrip('lz4', workerSizedPayload('round-trip lz4'));
  },
  concurrent: async () => {
    await Promise.all(
      Array.from({ length: 8 }, (_, i) => roundTrip(i % 2 === 0 ? 'snappy' : 'lz4', workerSizedPayload(`job ${i}`))),
    );
  },
  rejected: async () => {
    const rejected = await runCodecOp('lz4-decompress', workerSizedPayload('not lz4')).then(
      () => false,
      () => true,
    );
    if (!rejected) throw new Error('expected lz4-decompress of garbage to reject');
  },
};

const run = scenario == null ? undefined : scenarios[scenario];
if (run == null) {
  throw new Error(`Usage: run-codec-ops.mjs <${Object.keys(scenarios).join('|')}>`);
}

try {
  await run();
  console.log(JSON.stringify({ ok: true, scenario }));
} catch (error) {
  console.log(JSON.stringify({ ok: false, message: error instanceof Error ? error.message : String(error) }));
}
