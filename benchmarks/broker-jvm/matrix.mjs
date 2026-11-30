import { execFileSync } from 'node:child_process';
import { existsSync, mkdirSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { checkAcPower, checkLowPowerMode } from '../runner/doctor.ts';
import { acquireSerialLock } from '../runner/lock.ts';

const directory = process.argv[2];
if (!directory) throw new Error('Pass a directory for the raw results');

async function assertMainsPower(when) {
  for (const outcome of await Promise.all([checkLowPowerMode(), checkAcPower()])) {
    if (outcome.status === 'fail') throw new Error(`Power check failed ${when}: ${outcome.details}`);
  }
}

// Three cluster starts per profile, in forward, reverse and interleaved order. The second block
// adds the native image and two more starts of the stock and Kafka-flag profiles.
const trials = [
  'stock-1',
  'g1flags-1',
  'zgc-1',
  'heap512-1',
  'heap1536-1',
  'heap1536-2',
  'heap512-2',
  'zgc-2',
  'g1flags-2',
  'stock-2',
  'zgc-3',
  'stock-3',
  'heap1536-3',
  'g1flags-3',
  'heap512-3',
  'native-1',
  'stock-4',
  'g1flags-4',
  'native-2',
  'g1flags-5',
  'stock-5',
  'native-3',
];
const lock = await acquireSerialLock();
try {
  mkdirSync(directory, { recursive: true });
  await assertMainsPower('before the first trial');
  for (const trial of trials) {
    // An interrupted matrix resumes with the trials it has not started.
    if (existsSync(join(directory, trial))) continue;
    const [profile] = trial.split('-');
    try {
      execFileSync('python', ['-B', join(import.meta.dirname, 'cluster.py'), profile, join(directory, trial)], {
        stdio: 'inherit',
      });
    } catch (error) {
      // The lock's signal handlers cannot run during a synchronous child, so an interrupt ends the matrix here.
      if (error.signal || error.status === 130) throw error;
      // A broker that cannot hold a profile is a result. The summary lists the failed trial.
      console.error(`Trial ${trial} failed: ${error.message}`);
    }
    await assertMainsPower(`after ${trial}; delete its directory before resuming`);
  }
  const csv = execFileSync('python', ['-B', join(import.meta.dirname, 'summarize.py'), directory]);
  writeFileSync(join(directory, 'results.csv'), csv);
} finally {
  lock.release();
}
