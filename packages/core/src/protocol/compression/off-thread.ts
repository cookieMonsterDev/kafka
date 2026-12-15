import { availableParallelism } from 'node:os';
import { fileURLToPath } from 'node:url';
import { Worker } from 'node:worker_threads';
import type { CodecWorkerOp, CodecWorkerRequest, CodecWorkerResponse } from './codec-worker';

interface PendingJob {
  resolve: (buffer: Buffer) => void;
  reject: (error: Error) => void;
}

interface QueuedJob {
  request: CodecWorkerRequest;
  job: PendingJob;
}

const POOL_SIZE = Math.max(1, Math.min(2, availableParallelism()));
const QUEUE_COMPACT_THRESHOLD = 64;

/**
 * Inputs shorter than this run inline on the main thread instead of paying `worker_threads` IPC
 * overhead. Benchmarked on Node.js 26 and Bun 1.4: below 8 KiB, JS Snappy/LZ4 complete in ~1-10 us
 * inline versus ~15-37 us over worker IPC.
 *
 * For decompression, Snappy's exact uncompressed length and LZ4 frames with a Content Size header
 * are also checked against this cap; LZ4 frames without Content Size use a tighter compressed-size
 * cap ({@link LZ4_UNBOUNDED_INLINE_MAX_BYTES}) so highly compressible inputs still offload.
 */
export const CODEC_WORKER_MIN_BYTES = 8 * 1024;
const LZ4_UNBOUNDED_INLINE_MAX_BYTES = 2 * 1024;

const XERIAL_MAGIC = Buffer.from([0x82, 0x53, 0x4e, 0x41, 0x50, 0x50, 0x59, 0x00]);
const XERIAL_HEADER_SIZE = 16;
const LZ4_FRAME_MAGIC_0 = 0x04;
const LZ4_FRAME_MAGIC_1 = 0x22;
const LZ4_FRAME_MAGIC_2 = 0x4d;
const LZ4_FRAME_MAGIC_3 = 0x18;
const LZ4_FLG_CONTENT_SIZE = 0x08;

let nextId = 1;
let workerFailed = false;
const workers: Worker[] = [];
const idle: Worker[] = [];
const pending = new Map<number, PendingJob>();
// Local head-index queue rather than importing `utils/fifo-queue`, so the bundled `off-thread.js`
// chunk stays standalone without pulling in `shared.js`.
let queued: Array<QueuedJob | undefined> = [];
let queuedHead = 0;

type CodecWorkerModule = typeof import('./codec-worker');
let codecWorkerLoaded: CodecWorkerModule | undefined;
let codecWorkerModule: Promise<CodecWorkerModule> | undefined;

/**
 * Loaded on first Snappy/LZ4 use, so applications that never use those codecs do not load the JS
 * codec libraries at startup.
 */
function loadCodecWorkerModule(): Promise<CodecWorkerModule> {
  if (codecWorkerLoaded !== undefined) return Promise.resolve(codecWorkerLoaded);
  codecWorkerModule ??= import('./codec-worker').then(
    (mod) => {
      codecWorkerLoaded = mod;
      return mod;
    },
    (error: unknown) => {
      codecWorkerModule = undefined;
      throw error;
    },
  );
  return codecWorkerModule;
}

function workerFilename(codecWorkerUrl: string): string {
  const url = new URL(codecWorkerUrl);
  url.search = '';
  url.hash = '';
  return fileURLToPath(url);
}

function asError(error: { name: string; message: string } | undefined): Error {
  const err = new Error(error?.message ?? 'codec worker failed');
  if (error?.name) err.name = error.name;
  return err;
}

function asBuffer(value: Buffer | Uint8Array | undefined): Buffer {
  if (value == null) return Buffer.alloc(0);
  if (Buffer.isBuffer(value)) return value;
  if (value.byteOffset === 0 && value.buffer.byteLength === value.byteLength) {
    return Buffer.from(value.buffer, 0, value.byteLength);
  }
  return Buffer.from(value);
}

/** Reads the leading LEB128 uncompressed-length varint of a raw Snappy block, or `undefined` if invalid. */
function readSnappyBlockUncompressedLength(buffer: Buffer, start: number, end: number): number | undefined {
  let result = 0;
  let shift = 0;
  for (let offset = start; offset < end && shift < 35; offset++) {
    const byte = buffer[offset];
    if (byte === undefined) return undefined;
    result += (byte & 0x7f) * 2 ** shift;
    if ((byte & 0x80) === 0) return result;
    shift += 7;
  }
  return undefined;
}

/** Returns the exact uncompressed length declared by a raw or xerial Snappy payload, or `undefined` if malformed. */
function snappyDeclaredUncompressedLength(buffer: Buffer): number | undefined {
  if (buffer.length >= XERIAL_HEADER_SIZE && buffer.subarray(0, XERIAL_MAGIC.length).equals(XERIAL_MAGIC)) {
    let total = 0;
    let offset = XERIAL_HEADER_SIZE;
    while (offset < buffer.length) {
      if (offset + 4 > buffer.length) return undefined;
      const chunkLength = buffer.readUInt32BE(offset);
      offset += 4;
      if (offset + chunkLength > buffer.length) return undefined;
      const blockLen = readSnappyBlockUncompressedLength(buffer, offset, offset + chunkLength);
      if (blockLen === undefined) return undefined;
      total += blockLen;
      if (total >= CODEC_WORKER_MIN_BYTES) return total;
      offset += chunkLength;
    }
    return total;
  }
  return readSnappyBlockUncompressedLength(buffer, 0, buffer.length);
}

function shouldRunInline(op: CodecWorkerOp, buffer: Buffer): boolean {
  if (buffer.length >= CODEC_WORKER_MIN_BYTES) return false;
  if (op === 'snappy-compress' || op === 'lz4-compress') return true;
  if (op === 'snappy-decompress') {
    const declared = snappyDeclaredUncompressedLength(buffer);
    return declared === undefined || declared < CODEC_WORKER_MIN_BYTES;
  }
  // `lz4-decompress`: check LZ4 Frame Content Size when present; otherwise cap compressed bytes.
  if (
    buffer.length < 7 ||
    buffer[0] !== LZ4_FRAME_MAGIC_0 ||
    buffer[1] !== LZ4_FRAME_MAGIC_1 ||
    buffer[2] !== LZ4_FRAME_MAGIC_2 ||
    buffer[3] !== LZ4_FRAME_MAGIC_3
  ) {
    return true;
  }
  const flg = buffer[4] ?? 0;
  if ((flg & LZ4_FLG_CONTENT_SIZE) !== 0) {
    if (buffer.length < 14) return true;
    return buffer.readBigUInt64LE(6) < BigInt(CODEC_WORKER_MIN_BYTES);
  }
  return buffer.length < LZ4_UNBOUNDED_INLINE_MAX_BYTES;
}

function dequeueJob(): QueuedJob | undefined {
  const { length } = queued;
  if (queuedHead >= length) return undefined;
  const item = queued[queuedHead];
  queued[queuedHead] = undefined;
  queuedHead += 1;
  if (queuedHead === length) {
    if (length > QUEUE_COMPACT_THRESHOLD) {
      queued = [];
    } else {
      queued.length = 0;
    }
    queuedHead = 0;
  } else if (queuedHead >= QUEUE_COMPACT_THRESHOLD && queuedHead * 2 >= length) {
    queued = queued.slice(queuedHead);
    queuedHead = 0;
  }
  return item;
}

function dispatch(worker: Worker, request: CodecWorkerRequest): void {
  worker.ref();
  worker.postMessage(request);
}

function flushQueue(): void {
  while (queuedHead < queued.length && idle.length > 0) {
    const worker = idle.pop();
    const item = dequeueJob();
    if (worker == null || item == null) break;
    pending.set(item.request.id, item.job);
    dispatch(worker, item.request);
  }
}

function failAll(error: Error): void {
  workerFailed = true;
  for (const worker of workers) {
    worker.unref();
  }
  for (const job of pending.values()) {
    job.reject(error);
  }
  pending.clear();
  const remaining = queued;
  const start = queuedHead;
  queued = [];
  queuedHead = 0;
  for (let i = start; i < remaining.length; i++) {
    remaining[i]?.job.reject(error);
  }
}

function onWorkerMessage(worker: Worker, msg: CodecWorkerResponse): void {
  const job = pending.get(msg.id);
  pending.delete(msg.id);
  idle.push(worker);
  worker.unref();
  flushQueue();

  if (!job) return;
  if (!msg.ok) {
    job.reject(asError(msg.error));
    return;
  }
  job.resolve(asBuffer(msg.buffer));
}

function onWorkerError(error: Error): void {
  failAll(error);
}

function spawnWorker(codecWorkerUrl: string): Worker {
  const worker = new Worker(workerFilename(codecWorkerUrl));
  worker.on('message', (msg: CodecWorkerResponse) => {
    onWorkerMessage(worker, msg);
  });
  worker.on('error', onWorkerError);
  worker.on('exit', (code) => {
    if (code !== 0 && pending.size > 0) {
      failAll(new Error(`codec worker exited with code ${code}`));
    }
  });
  // Adding a 'message' listener re-refs the worker's port (Node and Bun), so unref only after
  // every listener is attached; otherwise an idle worker keeps the process alive.
  worker.unref();
  return worker;
}

async function ensurePool(): Promise<void> {
  if (workers.length > 0 || workerFailed) return;
  const { codecWorkerUrl } = await loadCodecWorkerModule();
  // Another caller may have started the pool while the module loaded.
  if (workers.length > 0 || workerFailed) return;
  try {
    for (let i = 0; i < POOL_SIZE; i++) {
      const worker = spawnWorker(codecWorkerUrl);
      workers.push(worker);
      idle.push(worker);
    }
  } catch (e) {
    workerFailed = true;
    const error = e instanceof Error ? e : new Error(String(e));
    failAll(error);
  }
}

function dispatchOnWorker(op: CodecWorkerOp, buffer: Buffer, maxOutputLength?: number): Promise<Buffer> {
  if (workerFailed || workers.length === 0) {
    return Promise.reject(new Error('codec worker pool is unavailable'));
  }

  return new Promise((resolve, reject) => {
    const id = nextId++;
    const request: CodecWorkerRequest = { id, op, buffer, maxOutputLength };
    const job: PendingJob = { resolve, reject };
    const worker = idle.pop();
    if (worker) {
      pending.set(id, job);
      dispatch(worker, request);
      return;
    }
    queued.push({ request, job });
  });
}

function runOnWorker(op: CodecWorkerOp, buffer: Buffer, maxOutputLength?: number): Promise<Buffer> {
  if (workers.length === 0 && !workerFailed) {
    return ensurePool().then(() => dispatchOnWorker(op, buffer, maxOutputLength));
  }
  return dispatchOnWorker(op, buffer, maxOutputLength);
}

/**
 * Compress/decompress JS Snappy and LZ4 payloads. Inputs shorter than {@link CODEC_WORKER_MIN_BYTES}
 * run inline on the main thread to avoid worker IPC overhead. Larger inputs use a reused
 * `worker_threads` pool; if workers cannot start (unusual in tests/bundlers), they fall back to
 * the next macrotask on the main thread.
 */
export async function runCodecOp(op: CodecWorkerOp, buffer: Buffer, maxOutputLength?: number): Promise<Buffer> {
  if (shouldRunInline(op, buffer)) {
    const mod = codecWorkerLoaded ?? (await loadCodecWorkerModule());
    return mod.runCodecOpSync(op, buffer, maxOutputLength);
  }

  if (!workerFailed) {
    try {
      return await runOnWorker(op, buffer, maxOutputLength);
    } catch (e) {
      const message = e instanceof Error ? e.message : String(e);
      if (
        message.includes('codec worker') ||
        message.includes('Cannot find module') ||
        message.includes('ERR_MODULE')
      ) {
        workerFailed = true;
      } else {
        throw e;
      }
    }
  }

  const { runCodecOpSync } = codecWorkerLoaded ?? (await loadCodecWorkerModule());
  return new Promise((resolve, reject) => {
    setImmediate(() => {
      try {
        resolve(runCodecOpSync(op, buffer, maxOutputLength));
      } catch (e) {
        reject(e instanceof Error ? e : new Error(String(e)));
      }
    });
  });
}

export async function stopCodecWorkers(): Promise<void> {
  const current = workers.splice(0, workers.length);
  idle.length = 0;
  await Promise.all(current.map((worker) => worker.terminate()));
}
