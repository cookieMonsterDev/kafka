---
title: Producer API
description: Producer methods, Message, and RecordMetadata
order: 2
section: reference
---

```ts
interface Producer {
  connect(options?: ConnectOptions): Promise<void>;
  disconnect(options?: ConnectOptions): Promise<void>;
  send(record: ProducerRecord & { signal?: AbortSignal }): Promise<RecordMetadata[]>;
  sendBatch(batch: ProducerBatch & { signal?: AbortSignal }): Promise<RecordMetadata[]>;
  flush(): Promise<void>;
  transaction(): Promise<Transaction>;
  listTopics(): Promise<string[]>;
  partitionsFor(topic: string): Promise<TopicPartitionInfo[]>;
  clientInstanceId(): Buffer | null;
  isIdempotent(): boolean;
  on(eventName: string, listener: (event: unknown) => void | Promise<void>): () => void;
  readonly events: Record<string, string>;
  logger(): Logger;
  [Symbol.asyncDispose](): Promise<void>;
}
```

Source: [`producer/index.ts`](https://github.com/cookieMonsterDev/kafka/blob/master/packages/core/src/producer/index.ts).
Types: [`producer/types.ts`](https://github.com/cookieMonsterDev/kafka/blob/master/packages/core/src/producer/types.ts).
Guide: [Producer](../../guides/producer/). Config:
[ProducerConfig](../configuration/#producerconfig).
Apache: [producer configs](https://kafka.apache.org/44/configuration/producer-configs/).

## `send` / `sendBatch`

`ProducerRecord`: `topic`, `messages`, optional `acks`, `timeout`, `compression`,
`compressionLevel`. `ProducerBatch` is the same options with `topicMessages`
for several topics. `compressionLevel` overrides the producer's own default
for that one call; see [Throughput](../../guides/throughput/#compression-level).

### Linger and pipelined flushes

With `lingerMs > 0` (default `5`), calls wait up to `lingerMs` or until the pending linger buffer
reaches `batchSize` (default `16384`, excluding flushes already in flight) or `maxRequestSize`.
Synchronous calls made in the same event-loop turn coalesce into chunks up to `maxRequestSize`
before dispatching.

Up to `maxInFlightRequests` (default `5`, or uncapped with `null`) linger flush chunks may be in
flight at once across the producer, so later linger windows and `maxRequestSize` chunks can
pipeline without waiting for earlier broker responses. `flush()` drains all pending records and
resolves once every started flush has settled.

- **Idempotent and transactional producers** keep strict per-partition ordering across pipelined
  flushes through per-partition gates, while distinct partitions pipeline in parallel.
- **Non-idempotent producers** (`idempotent: false`, the default) with `maxInFlightRequests > 1`
  can reorder messages on the same partition if an earlier flush fails and retries (or awaits
  initial broker connection setup) while a later in-flight flush succeeds — the same trade-off as
  the Java client. Enable `idempotent: true` or set `maxInFlightRequests: 1` when strict
  per-partition ordering is required.

### Linger 0 and same-turn sends

`lingerMs: 0` means no added delay, not one Produce request per `send()`.
Calls made in the same event-loop turn, such as several `send()` calls before
the first `await`, leave together once that turn's synchronous code has run.
They go out as one Produce request per broker, split where the records would
exceed `maxRequestSize`. A call with a different `acks`, `timeout`,
`compression`, or `compressionLevel` from the call before it starts a new
request. Every request of the turn starts at once, in call order. An awaited
`send()` on its own, as in a sequential loop, is sent alone.

While an earlier Produce request is still waiting for its response, the next
request waits one step longer: until the I/O callbacks of the current
event-loop iteration have run (`setImmediate`). Calls from separate callbacks,
such as one `send()` per incoming HTTP request, then share it too. Every later
call joins the request that is still open, so none is sent ahead of an earlier
one, and the same `acks`, `timeout`, compression, and `maxRequestSize` splits
apply. A producer with no request in flight, and callers that resume together
on one response, send on the same turn as before. Sends inside a
[transaction](#transaction) never wait this way. Pass
`mergeWhileInFlight: false` to merge only the calls made in one turn.

Calls that share a request share its outcome, as calls batched by a positive
`lingerMs` do:

- A failed request rejects every call in it with the same error.
- The request stops at the earliest call's `deliveryTimeoutMs` deadline.
- Each call resolves with the request's `RecordMetadata` for the topics that
  call sent to.

The Java client and librdkafka also batch records that arrive close together
with `linger.ms=0`.

### `Message`

| Field       | Type                       | Notes                                 |
| ----------- | -------------------------- | ------------------------------------- |
| `key`       | `Buffer \| string \| null` | Optional                              |
| `value`     | `Buffer \| string \| null` | Required                              |
| `partition` | `number`                   | Optional explicit partition           |
| `headers`   | `RecordHeaders`            | Kafka 0.11+ (Produce v3)              |
| `timestamp` | `number`                   | ms since epoch; defaults to send time |

### `RecordMetadata`

`baseOffset`, `logAppendTime`, and `logStartOffset` are `bigint`. `errorCode` is
the per-partition Produce error. `logStartOffset` is `-1n`, as in the Java client, when the
negotiated Produce version does not carry it (before v5, Kafka 1.0).

## `transaction`

Requires `transactionalId` on the producer (InitProducerId, Kafka 0.11+).

```ts
interface Transaction {
  send(record: ProducerRecord & { signal?: AbortSignal }): Promise<RecordMetadata[]>;
  sendBatch(batch: ProducerBatch & { signal?: AbortSignal }): Promise<RecordMetadata[]>;
  sendOffsets(options: { consumerGroupId: string; topics: readonly TopicOffsets[] }): Promise<void>;
  commit(): Promise<void>;
  abort(): Promise<void>;
  isActive(): boolean;
}
```

A transaction whose `send` or `sendOffsets` failed, or whose `commit()` the
broker rejected, can only be aborted: `commit()` and the next
`producer.transaction()` reject with a `KafkaNonRetriableError` that says so
until you call `abort()`. This includes `TRANSACTION_ABORTABLE` (Kafka 3.8+,
KIP-890): abort, then begin the next transaction. If `commit()`/`abort()` fails without a broker answer
(for example, the connection dropped), call it again. A producer fenced by a
newer instance with the same `transactionalId` (`PRODUCER_FENCED` or
`INVALID_PRODUCER_EPOCH`) rejects every further transaction call; create a new
producer.

On a cluster with transaction version 2 (Kafka 4.0+), each transaction ends with
a new producer epoch and needs no AddPartitionsToTxn or AddOffsetsToTxn round trip.
On Kafka 4.4+, `sendOffsets` there also loads the metadata of the offsets' topics the
first time it sees them, so the broker can take them by topic id.
See [Compatibility](../compatibility/#implemented-surface).

`flush()` sends linger-buffered records, and with `lingerMs: 0` any calls not
yet sent, at once, and settles once their requests have. `disconnect()` calls
it first.

## `listTopics` / `partitionsFor`

Thin wrappers over cluster Metadata so you do not need Admin for “what topics
exist” or “which partitions does this topic have”:

```ts
await producer.connect();
const topics = await producer.listTopics();
const partitions = await producer.partitionsFor('events');
// [{ topic, partitionId, leader, replicas, isr, offlineReplicas }, ...]
```

`listTopics()` issues Metadata with an empty topic list (all topics the broker
will describe). `partitionsFor(topic)` refreshes that topic’s metadata if stale.

## `clientInstanceId`

KIP-714 UUID assigned by the broker after connect when
[`enableMetricsPush`](../configuration/#kafkaconfig) is on (the default) and the
broker advertises GetTelemetrySubscriptions (Kafka 3.5+). `null` until that
RPC completes, or when telemetry is off / unsupported.

```ts
await producer.connect();
const id = producer.clientInstanceId(); // Buffer | null
```

For load, spread `throughputPreset().producer` into `kafka.producer()` (sticky
partitioner and 32 MiB `bufferMemory`; linger/batch/in-flight are already
constructor defaults). See
[Throughput](../../guides/throughput/) and [Compatibility](../compatibility/).
