---
title: Process messages and batches
description: Choose eachMessage, eachBatch, stream, and delivery limits
order: 21
section: guides
---

Use [Consumer](../consumer/) for the connection and subscription basics.

## eachMessage vs eachBatch vs stream

`run({ eachMessage })` is the usual path. `eachBatch` plus
`partitionsConsumedConcurrently` is the heavy-load consume API: you get the
whole fetch batch plus `resolveOffset` / `commitOffsetsIfNecessary`, and can
process partitions in parallel. The run default for concurrency remains `1`.
Spread `throughputPreset().consumer` into `run()` to set concurrency to `4`.
See [Throughput](../throughput/). `consumer.stream()` is an async iterator over
batches; it cannot run alongside `run()`.

```ts
for await (const batch of consumer.stream()) {
  for (const message of batch.messages) {
    console.log(message.offset);
  }
}
```

`run({ signal })` stops when the signal aborts.

An `eachMessage` handler may be synchronous. When it returns a promise, the
consumer waits for it before the next message of that partition; when it
returns nothing, no promise is created for the message. Return a promise only
when there is work to wait for, such as a commit:

```ts
await consumer.run({
  autoCommit: false,
  eachMessage: ({ topic, partition, message }) => {
    console.log(message.offset);
    if (message.offset % 1000n !== 0n) return;
    return consumer.commitOffsets([{ topic, partition, offset: message.offset + 1n }]);
  },
});
```

A synchronous throw is handled like a rejected promise.

## keyConcurrency

`partitionsConsumedConcurrently` runs different partitions in parallel, but
messages within one partition still run one at a time by default. When a topic
has few partitions and `eachMessage` performs slow I/O (HTTP calls, database
writes), pass `keyConcurrency` to run multiple keys within each partition
concurrently:

```ts
await consumer.run({
  partitionsConsumedConcurrently: 4,
  keyConcurrency: 16,
  eachMessage: async ({ message }) => {
    await writeToDatabase(message.key, message.value);
  },
});
```

- **Per-key order:** messages with the same key (compared byte-for-byte) run
  strictly in offset order. Messages with a `null` key also run in offset order
  with each other, while running concurrently with non-null keys. Order across
  different keys is not guaranteed.
- **At-least-once offsets and duplicates:** the committed offset only advances
  to the highest offset below which every message has finished. If an earlier
  offset is still in flight or fails, higher offsets that finished first do not
  advance the committed offset past it and will be redelivered after a pause,
  seek, error, or revoke — keep handlers idempotent.
- **Errors:** when a handler throws or rejects, no new messages start, the other
  in-flight handlers run to completion rather than being aborted, the contiguous
  completed prefix is committed (when `autoCommit` is enabled), and the first
  error is rethrown.
- **Pause, seek, and revoke:** pausing, seeking, revoking a partition, or
  stopping the consumer stops launching new messages and waits for all in-flight
  messages to settle.
- **Lookahead window:** lookahead within a fetched batch is bounded by
  `Math.max(maxRecords, keyConcurrency)` (default `500` when `keyConcurrency` is
  at most `500`). A long consecutive run of a single hot key can fill the window
  until its earlier messages finish and the window slides forward.
- **Zero overhead when unset:** `keyConcurrency` defaults to `1`, which keeps
  the single-message sequential path unchanged.

`keyConcurrency` only applies to `eachMessage`; passing a value greater than `1`
without `eachMessage` logs a warning and is ignored.

## maxRecords

Fetch size is byte-driven (`maxBytesPerPartition`, `maxBytes`): the broker can
return a batch holding far more records than an application wants to process
before checkpointing. `run({ maxRecords })` (and `stream({ maxRecords })`)
caps how many records reach the handler per internal delivery cycle of an
already-fetched batch. It never changes the Fetch request itself —
`maxBytesPerPartition` and `maxBytes` stay exactly as configured, and the
broker keeps returning full-size batches. This only slices how many of the
already-returned records are handed to the handler at once; any remainder
carries over to the next internal cycle instead of being dropped or
re-fetched. The protocol/ecosystem term for the same idea is
[max.poll.records](https://kafka.apache.org/44/configuration/consumer-configs/#max.poll.records).

The default differs by handler:

- `eachMessage` defaults to `500`. An oversized fetched batch is delivered in
  slices of at most 500 records.
- `eachBatch` is unlimited unless `maxRecords` is set explicitly — a batch
  handler is designed to receive a whole batch by default. Setting
  `maxRecords` splits an oversized batch into smaller sub-batches instead,
  each with its own `resolveOffset`.

With the default auto-commit settings (`autoCommitInterval` and
`autoCommitThreshold` both unset), offsets are committed once after each
fetched batch is processed, not between its slices, so a process that crashes
partway through a batch replays that batch from its start. To commit between
slices, set `autoCommitThreshold` (a record count) or `autoCommitInterval`
(milliseconds): the consumer then checks whether a commit is due after every
slice as well as after every batch. An error thrown by the handler, a
rebalance, and `disconnect()` still commit what was processed.

```ts
await consumer.run({
  maxRecords: 100,
  eachMessage: async ({ message }) => {
    console.log(message.offset);
  },
});
```

This is unrelated to the share consumer's `maxRecords` (a ShareFetch wire
field capping records per ShareFetch response; see
[`ShareConsumerConfig`](../../reference/configuration/#shareconsumerconfig)
and [Share groups](../share-consumers/#share-groups-kip-932)).

## Hooks

`hooks` is a set of ordered async callbacks, not an interceptor SPI - there is
no `ConsumerInterceptor` class to implement. `onConsume` fires immediately
before the user's handler runs: once per message in `eachMessage` mode, once
per batch in `eachBatch` mode (exactly one of `message`/`batch` is set on the
event, matching the active mode). `onCommit` fires once per offset-commit
attempt - auto-commit or a manual `commitOffsets()` call - after the broker
responds, with `error` set on failure. Each array runs in registration order,
one hook is always awaited before the next starts, and a hook that throws is
caught, logged, and never affects consumption or the commit - it neither
blocks a message/batch nor turns a successful commit into a failure (or vice
versa).

```ts
const consumer = kafka.consumer({
  groupId: 'my-group',
  hooks: {
    onConsume: [({ topic, partition, message }) => console.log('consuming', topic, partition, message?.offset)],
    onCommit: [
      ({ topics, error }) => {
        if (error) console.error('commit failed', error);
        else console.log('committed', topics.length, 'topic(s)');
      },
    ],
  },
});
```
