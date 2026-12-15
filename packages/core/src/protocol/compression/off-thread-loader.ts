import type { CodecWorkerOp } from './codec-worker';

type OffThreadModule = typeof import('./off-thread');
let offThreadLoaded: OffThreadModule | undefined;
let offThreadModule: Promise<OffThreadModule> | undefined;

/**
 * `runCodecOp` from `./off-thread`, loaded on first Snappy/LZ4 use, so importing the client does
 * not load `node:worker_threads` and `node:os`. Once loaded, calls dispatch synchronously without
 * an extra `await`.
 */
export function runCodecOp(op: CodecWorkerOp, buffer: Buffer, maxOutputLength?: number): Promise<Buffer> {
  if (offThreadLoaded !== undefined) {
    return offThreadLoaded.runCodecOp(op, buffer, maxOutputLength);
  }
  offThreadModule ??= import('./off-thread').then(
    (mod) => {
      offThreadLoaded = mod;
      return mod;
    },
    (error: unknown) => {
      offThreadModule = undefined;
      throw error;
    },
  );
  return offThreadModule.then((mod) => mod.runCodecOp(op, buffer, maxOutputLength));
}
