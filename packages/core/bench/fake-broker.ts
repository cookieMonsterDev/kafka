/**
 * A single Kafka broker stand-in for `produce-fake-broker.ts`. It answers just enough of the
 * protocol for a producer: ApiVersions (any version), Metadata v8, InitProducerId v1 and
 * Produce v8. Every topic it is asked about has `PARTITION_COUNT` partitions led by this broker.
 * Produce requests are acknowledged without storing anything.
 *
 * It runs in its own process (`node bench/fake-broker.ts` or `bun bench/fake-broker.ts`), so only
 * the client's CPU is counted. It prints its port on stdout, then answers each `stats` line on
 * stdin with one JSON line of `FakeBrokerStats` since the previous `stats`. It exits when stdin
 * closes. Any other request is logged to stderr and closes the connection.
 *
 * Only `node:` imports and erasable TypeScript, so Node.js runs it without a build step.
 */
import { createServer, type Socket } from 'node:net';
import { createInterface } from 'node:readline';

export interface FakeBrokerStats {
  produceRequests: number;
  records: number;
}

const API_KEY_PRODUCE = 0;
const API_KEY_METADATA = 3;
const API_KEY_API_VERSIONS = 18;
const API_KEY_INIT_PRODUCER_ID = 22;

/** Advertised `[apiKey, minVersion, maxVersion]`; ApiVersions v3+ share one response body. */
const SUPPORTED_APIS: readonly (readonly [number, number, number])[] = [
  [API_KEY_PRODUCE, 8, 8],
  [API_KEY_METADATA, 8, 8],
  [API_KEY_API_VERSIONS, 0, 5],
  [API_KEY_INIT_PRODUCER_ID, 1, 1],
];
const FIRST_FLEXIBLE_API_VERSIONS = 3;
const NO_ERROR = 0;
const NO_THROTTLE_MS = 0;

/** Same as `topicPartitions` in `benchmarks/runner/schedule.ts`. */
const PARTITION_COUNT = 3;
const NODE_ID = 0;
const HOST = '127.0.0.1';
const CLUSTER_ID = 'fake-broker-bench';
/** KIP-430: the broker omitted the authorized-operations bitmask. */
const OMITTED_AUTHORIZED_OPERATIONS = -2147483648;
/** RecordBatch v2 field offsets. `baseOffset` (8 B) and `batchLength` (4 B) precede the `batchLength` bytes. */
const BATCH_LENGTH_OFFSET = 8;
const BATCH_LOG_OVERHEAD = 12;
const BATCH_RECORD_COUNT_OFFSET = 57;

class RequestReader {
  #buffer: Buffer;
  offset = 0;

  constructor(buffer: Buffer) {
    this.#buffer = buffer;
  }

  int16(): number {
    const value = this.#buffer.readInt16BE(this.offset);
    this.offset += 2;
    return value;
  }

  int32(): number {
    const value = this.#buffer.readInt32BE(this.offset);
    this.offset += 4;
    return value;
  }

  nullableString(): string | null {
    const length = this.int16();
    if (length < 0) return null;
    const value = this.#buffer.toString('utf8', this.offset, this.offset + length);
    this.offset += length;
    return value;
  }

  string(): string {
    return this.nullableString() ?? '';
  }

  /** A nullable INT32-length byte field, returned as a view without copying. */
  bytes(): Buffer | null {
    const length = this.int32();
    if (length < 0) return null;
    const value = this.#buffer.subarray(this.offset, this.offset + length);
    this.offset += length;
    return value;
  }
}

/** Builds `[int32 size][int32 correlationId][body]`; the response header is always v0 here. */
class ResponseWriter {
  #buffer = Buffer.allocUnsafe(256);
  #length = 8;

  constructor(correlationId: number) {
    this.#buffer.writeInt32BE(correlationId, 4);
  }

  #reserve(bytes: number): number {
    const offset = this.#length;
    if (offset + bytes > this.#buffer.length) {
      const grown = Buffer.allocUnsafe(Math.max(this.#buffer.length * 2, offset + bytes));
      this.#buffer.copy(grown, 0, 0, offset);
      this.#buffer = grown;
    }
    this.#length += bytes;
    return offset;
  }

  int8(value: number): this {
    this.#buffer.writeInt8(value, this.#reserve(1));
    return this;
  }

  int16(value: number): this {
    this.#buffer.writeInt16BE(value, this.#reserve(2));
    return this;
  }

  int32(value: number): this {
    this.#buffer.writeInt32BE(value, this.#reserve(4));
    return this;
  }

  int64(value: bigint): this {
    this.#buffer.writeBigInt64BE(value, this.#reserve(8));
    return this;
  }

  /** Unsigned varint, used for compact array lengths and empty tagged-field buffers. */
  uvarint(value: number): this {
    let remaining = value;
    while (remaining >= 0x80) {
      this.#buffer[this.#reserve(1)] = (remaining & 0x7f) | 0x80;
      remaining >>>= 7;
    }
    this.#buffer[this.#reserve(1)] = remaining;
    return this;
  }

  nullableString(value: string | null): this {
    if (value === null) return this.int16(-1);
    const length = Buffer.byteLength(value);
    this.int16(length);
    this.#buffer.write(value, this.#reserve(length));
    return this;
  }

  finish(): Buffer {
    this.#buffer.writeInt32BE(this.#length - 4, 0);
    return this.#buffer.subarray(0, this.#length);
  }
}

const stats: FakeBrokerStats = { produceRequests: 0, records: 0 };
let nextProducerId = 1000n;
/** The listening port, advertised in Metadata. */
let port = 0;

function apiVersionsResponse(writer: ResponseWriter, apiVersion: number): void {
  const isFlexible = apiVersion >= FIRST_FLEXIBLE_API_VERSIONS;
  writer.int16(NO_ERROR);
  if (isFlexible) writer.uvarint(SUPPORTED_APIS.length + 1);
  else writer.int32(SUPPORTED_APIS.length);
  for (const [apiKey, minVersion, maxVersion] of SUPPORTED_APIS) {
    writer.int16(apiKey).int16(minVersion).int16(maxVersion);
    if (isFlexible) writer.uvarint(0);
  }
  if (apiVersion >= 1) writer.int32(NO_THROTTLE_MS);
  if (isFlexible) writer.uvarint(0);
}

function metadataResponse(reader: RequestReader, writer: ResponseWriter): void {
  const topicCount = reader.int32();
  const topics: string[] = [];
  for (let index = 0; index < topicCount; index++) {
    topics.push(reader.string());
  }

  writer.int32(NO_THROTTLE_MS);
  // brokers: this one, with no rack; then cluster id and controller id.
  writer.int32(1).int32(NODE_ID).nullableString(HOST).int32(port).nullableString(null);
  writer.nullableString(CLUSTER_ID).int32(NODE_ID);
  writer.int32(topics.length);
  for (const topic of topics) {
    // error code, name, is_internal, partitions
    writer.int16(NO_ERROR).nullableString(topic).int8(0).int32(PARTITION_COUNT);
    for (let partition = 0; partition < PARTITION_COUNT; partition++) {
      // error code, index, leader, leader epoch, then replicas [this node], isr [this node], offline []
      writer.int16(NO_ERROR).int32(partition).int32(NODE_ID).int32(0);
      writer.int32(1).int32(NODE_ID);
      writer.int32(1).int32(NODE_ID);
      writer.int32(0);
    }
    writer.int32(OMITTED_AUTHORIZED_OPERATIONS);
  }
  writer.int32(OMITTED_AUTHORIZED_OPERATIONS);
}

function initProducerIdResponse(writer: ResponseWriter): void {
  // throttle, error code, producer id, producer epoch
  writer.int32(NO_THROTTLE_MS).int16(NO_ERROR).int64(nextProducerId).int16(0);
  nextProducerId++;
}

/** Sums `recordCount` over the record batches in a partition's record set. */
function countRecords(recordSet: Buffer): number {
  let records = 0;
  let offset = 0;
  while (recordSet.length - offset >= BATCH_RECORD_COUNT_OFFSET + 4) {
    records += recordSet.readInt32BE(offset + BATCH_RECORD_COUNT_OFFSET);
    offset += BATCH_LOG_OVERHEAD + recordSet.readInt32BE(offset + BATCH_LENGTH_OFFSET);
  }
  return records;
}

/** Returns false for `acks = 0`, which gets no response. */
function produceResponse(reader: RequestReader, writer: ResponseWriter): boolean {
  stats.produceRequests++;
  reader.nullableString(); // transactional id
  const acks = reader.int16();
  reader.int32(); // timeout

  const topicCount = reader.int32();
  writer.int32(topicCount);
  for (let topicIndex = 0; topicIndex < topicCount; topicIndex++) {
    const topic = reader.string();
    const partitionCount = reader.int32();
    writer.nullableString(topic).int32(partitionCount);
    for (let partitionIndex = 0; partitionIndex < partitionCount; partitionIndex++) {
      const partition = reader.int32();
      const recordSet = reader.bytes();
      stats.records += recordSet === null ? 0 : countRecords(recordSet);
      // error code, base offset (nothing is stored), log append time (none), log start offset,
      // record errors [], error message
      writer.int32(partition).int16(NO_ERROR).int64(0n).int64(-1n).int64(0n);
      writer.int32(0).nullableString(null);
    }
  }
  writer.int32(NO_THROTTLE_MS);
  return acks !== 0;
}

function handleRequest(socket: Socket, request: Buffer): void {
  const reader = new RequestReader(request);
  const apiKey = reader.int16();
  const apiVersion = reader.int16();
  const correlationId = reader.int32();
  reader.nullableString(); // client id
  const writer = new ResponseWriter(correlationId);

  switch (apiKey) {
    case API_KEY_API_VERSIONS:
      apiVersionsResponse(writer, apiVersion);
      break;
    case API_KEY_METADATA:
      metadataResponse(reader, writer);
      break;
    case API_KEY_INIT_PRODUCER_ID:
      initProducerIdResponse(writer);
      break;
    case API_KEY_PRODUCE:
      if (!produceResponse(reader, writer)) return;
      break;
    default:
      console.error(`fake broker: unsupported api key ${apiKey} v${apiVersion}`);
      socket.destroy();
      return;
  }
  socket.write(writer.finish());
}

function serve(socket: Socket): void {
  socket.setNoDelay(true);
  socket.on('error', () => {});

  // Chunks are joined only once a whole frame has arrived, so large requests are copied once.
  let chunks: Buffer[] = [];
  let bufferedBytes = 0;
  let neededBytes = 4;
  socket.on('data', (chunk: Buffer) => {
    chunks.push(chunk);
    bufferedBytes += chunk.length;
    if (bufferedBytes < neededBytes) return;

    const buffered = chunks.length === 1 ? chunk : Buffer.concat(chunks, bufferedBytes);
    let offset = 0;
    while (buffered.length - offset >= 4) {
      const frameEnd = offset + 4 + buffered.readInt32BE(offset);
      if (buffered.length < frameEnd) break;
      handleRequest(socket, buffered.subarray(offset + 4, frameEnd));
      offset = frameEnd;
    }

    const rest = buffered.subarray(offset);
    chunks = rest.length > 0 ? [rest] : [];
    bufferedBytes = rest.length;
    neededBytes = rest.length >= 4 ? 4 + rest.readInt32BE(0) : 4;
  });
}

const server = createServer(serve);
server.listen(0, HOST, () => {
  const address = server.address();
  port = typeof address === 'object' && address !== null ? address.port : 0;
  console.log(port);
});

const commands = createInterface({ input: process.stdin });
commands.on('line', (line) => {
  if (line.trim() !== 'stats') return;
  console.log(JSON.stringify(stats));
  stats.produceRequests = 0;
  stats.records = 0;
});
commands.on('close', () => process.exit(0));
