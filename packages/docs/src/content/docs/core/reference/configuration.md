---
title: Configuration
description: KafkaConfig, ProducerConfig, ConsumerConfig, and AdminConfig
order: 5
section: reference
---

Defaults are product choices for this client; see [Compatibility](../compatibility/)
for the constructor-defaults table. Source:
[`types/index.ts`](https://github.com/cookieMonsterDev/kafka/blob/master/packages/core/src/types/index.ts).

## `KafkaConfig`

| Field                               | Default          | Notes                                                                                                                                                                                                                                                    |
| ----------------------------------- | ---------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `brokers`                           | none             | Bootstrap `host:port`, or `() => string[] \| Promise<string[]>`. Optional here only because a [`kafka.config.*` file](../config-file/) can supply it instead — `new Kafka()` throws if neither this call nor a config file resolves one                  |
| `config`                            | `undefined`      | Whether `new Kafka()` reads a `kafka.config.*` file — `undefined` discovers only when `brokers` is omitted, `true`/`false` force it on/off, a string is an explicit path. See [Config file](../config-file/)                                             |
| `ssl`                               | off              | `true` or `tls.ConnectionOptions`. [SSL](https://kafka.apache.org/44/security/encryption-and-authentication-using-ssl/)                                                                                                                                  |
| `sasl`                              | off              | [SASL](https://kafka.apache.org/44/security/authentication-using-sasl/). SCRAM also accepts `tokenId` / `tokenHmac` for [delegation-token login](../../guides/security/)                                                                                 |
| `clientId`                          | `''`             | [client.id](https://kafka.apache.org/44/configuration/producer-configs/#client.id)                                                                                                                                                                       |
| `connectionTimeout`                 | `1000`           | Socket connect / TLS handshake, ms                                                                                                                                                                                                                       |
| `connectionsMaxIdleMs`              | `540000`         | Close a socket after this many ms idle (no send/receive, no in-flight requests). `0` disables. [connections.max.idle.ms](https://kafka.apache.org/44/configuration/producer-configs/#connections.max.idle.ms)                                            |
| `socketConnectionSetupTimeoutMaxMs` | `30000`          | Cap for exponential growth of the connect timeout after consecutive failures. [socket.connection.setup.timeout.max.ms](https://kafka.apache.org/44/configuration/producer-configs/#socket.connection.setup.timeout.max.ms)                               |
| `clientDnsLookup`                   | `'useAllDnsIps'` | `'useAllDnsIps'` resolves every A/AAAA and races them (RFC 8305 happy-eyeballs). `'canonicalBootstrap'` follows CNAME/PTR for GSSAPI FQDN. [client.dns.lookup](https://kafka.apache.org/44/configuration/producer-configs/#client.dns.lookup)            |
| `reconnectBackoffMs`                | `50`             | Wait before reconnecting a dropped socket. `0` disables. [reconnect.backoff.ms](https://kafka.apache.org/44/configuration/producer-configs/#reconnect.backoff.ms)                                                                                        |
| `reconnectBackoffMaxMs`             | `1000`           | Cap for reconnect backoff. [reconnect.backoff.max.ms](https://kafka.apache.org/44/configuration/producer-configs/#reconnect.backoff.max.ms)                                                                                                              |
| `authenticationTimeout`             |                  | SASL handshake, ms                                                                                                                                                                                                                                       |
| `reauthenticationThreshold`         |                  | Reauth before session expiry, ms                                                                                                                                                                                                                         |
| `requestTimeout`                    |                  | Per-request, ms                                                                                                                                                                                                                                          |
| `enforceRequestTimeout`             | `true`           |                                                                                                                                                                                                                                                          |
| `metadataRecovery`                  | `'rebootstrap'`  | On `REBOOTSTRAP_REQUIRED` or an exhausted broker set, drop discovered metadata and reconnect to the original bootstrap list; on 4.4+ also catch [misrouted connections](../compatibility/#implemented-surface). `'none'` keeps retrying known brokers.   |
| `retry`                             | see below        |                                                                                                                                                                                                                                                          |
| `logLevel`                          | `logLevel.INFO`  | Override with `KAFKA_LOG_LEVEL`                                                                                                                                                                                                                          |
| `logCreator`                        | console          | Custom sink                                                                                                                                                                                                                                              |
| `metrics`                           | off              | `true` uses the global `@opentelemetry/api` meter (optional peer); `{ meter }` supplies any compatible `Meter`. See [Observability](../../guides/observability/)                                                                                         |
| `enableMetricsPush`                 | `true`           | KIP-714: subscribe and push client metrics to the broker when it advertises GetTelemetrySubscriptions (Kafka 3.5+). No-ops if the API is missing. [enable.metrics.push](https://kafka.apache.org/44/configuration/producer-configs/#enable.metrics.push) |
| `apiVersions`                       | unset            | Per-Kafka API version caps (`{ Fetch: 12, Produce: 9 }`, by API name or api key) bounded to `min(clientMax, brokerMax, cap)`. Validated at construction; capping below a feature's floor disables or rejects that feature                                |

Retry defaults (`packages/core/src/retry/defaults.ts`): `retries: 5`,
`initialRetryTime: 300`, `maxRetryTime: 30000`, `multiplier: 2`, `factor: 0.2`.

`sasl.mechanism` is `plain`, `scram-sha-256`, `scram-sha-512`, `oauthbearer`,
or `gssapi`. GSSAPI fields: `serviceName` (default `kafka`), optional
`principal`, `keytab`, `krb5`, `authorizationIdentity`, and `gssProvider`.
See [Security](../../guides/security/).

## `ProducerConfig`

| Field                    | Default                       | Notes                                                                                                                                                                                                                                                                                                                         |
| ------------------------ | ----------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `idempotent`             | `false`                       | Explicit opt-in. [enable.idempotence](https://kafka.apache.org/44/configuration/producer-configs/#enable.idempotence)                                                                                                                                                                                                         |
| `transactionalId`        |                               | [transactional.id](https://kafka.apache.org/44/configuration/producer-configs/#transactional.id)                                                                                                                                                                                                                              |
| `transactionTimeout`     |                               | [transaction.timeout.ms](https://kafka.apache.org/44/configuration/producer-configs/#transaction.timeout.ms)                                                                                                                                                                                                                  |
| `acks`                   | `-1`                          | [acks](https://kafka.apache.org/44/configuration/producer-configs/#acks)                                                                                                                                                                                                                                                      |
| `compression`            | none                          | [compression.type](https://kafka.apache.org/44/configuration/producer-configs/#compression.type)                                                                                                                                                                                                                              |
| `compressionLevel`       | codec default                 | Honored by GZIP (zlib `level`, `0`-`9`) and ZSTD (`zlib.constants.ZSTD_c_compressionLevel`, roughly `1`-`22`). No-op for Snappy and LZ4 — see [Throughput](../../guides/throughput/#compression-level)                                                                                                                        |
| `lingerMs`               | `5`                           | `0` adds no delay; same-turn calls still share a request ([details](../producer/#linger-0-and-same-turn-sends)). Positive values pipeline flushes up to `maxInFlightRequests` ([details](../producer/#linger-and-pipelined-flushes)). [linger.ms](https://kafka.apache.org/44/configuration/producer-configs/#linger.ms)      |
| `batchSize`              | `16384`                       | Pending linger-buffered bytes across all partitions (excluding flushes already in flight), not per partition as in Java. Pass `0` to not batch by size. [batch.size](https://kafka.apache.org/44/configuration/producer-configs/#batch.size)                                                                                  |
| `createPartitioner`      | murmur2                       | `Partitioners.StickyPartitioner` adds opt-in KIP-794 sticky routing (enabled by `throughputPreset()`)                                                                                                                                                                                                                         |
| `metadataMaxAge`         | `300000`                      |                                                                                                                                                                                                                                                                                                                               |
| `allowAutoTopicCreation` | `true`                        | [auto.create.topics.enable](https://kafka.apache.org/44/configuration/broker-configs/#auto.create.topics.enable)                                                                                                                                                                                                              |
| `maxInFlightRequests`    | `5`                           | Caps in-flight requests per broker connection and concurrent linger flush chunks across the producer ([details](../producer/#linger-and-pipelined-flushes)). Pass `null` to uncap. [max.in.flight.requests.per.connection](https://kafka.apache.org/44/configuration/producer-configs/#max.in.flight.requests.per.connection) |
| `bufferMemory`           | unset (unlimited)             | Soft cap on linger-buffered bytes. The preset sets 32 MiB. [buffer.memory](https://kafka.apache.org/44/configuration/producer-configs/#buffer.memory)                                                                                                                                                                         |
| `retry`                  | 5, or unlimited if idempotent | [retries](https://kafka.apache.org/44/configuration/producer-configs/#retries)                                                                                                                                                                                                                                                |
| `deliveryTimeoutMs`      | `120000`                      | End-to-end deadline for one `send`/`sendBatch` call — `lingerMs`, any `bufferMemory` wait, and every retry, together. `0` disables it. [delivery.timeout.ms](https://kafka.apache.org/44/configuration/producer-configs/#delivery.timeout.ms)                                                                                 |
| `maxRequestSize`         | `1048576`                     | Cap, in bytes, on the uncompressed records of one Produce request. Enforced client-side before the broker ever sees the request. [max.request.size](https://kafka.apache.org/44/configuration/producer-configs/#max.request.size)                                                                                             |
| `mergeWhileInFlight`     | `true`                        | With `lingerMs: 0`, calls from separate callbacks also share a request while one is in flight ([details](../producer/#linger-0-and-same-turn-sends)). `false` merges only same-turn calls                                                                                                                                     |
| `hooks`                  | unset                         | Ordered async `onSend`/`onAck` hooks (not an interceptor SPI). See [Producer hooks](../../guides/producer/#hooks)                                                                                                                                                                                                             |

## `throughputPreset()`

Named load profile. Does not change constructor defaults. Call it and spread:

```ts
import { throughputPreset } from '@cookiemonsterdev/kafka-core';

const { producer, consumer } = throughputPreset();
kafka.producer({ ...producer });
await kafka.consumer({ groupId }).run({
  ...consumer,
  eachBatch: async ({ batch }) => {
    for (const message of batch.messages) {
      void message;
    }
  },
});
```

| Fragment   | Fields                                                                                      |
| ---------- | ------------------------------------------------------------------------------------------- |
| `producer` | sticky partitioner, `bufferMemory` 32 MiB (linger/batch/in-flight are constructor defaults) |
| `consumer` | `partitionsConsumedConcurrently: 4` (a `run()` option)                                      |

See [Throughput](../../guides/throughput/) and [Compatibility](../compatibility/).

## `ConsumerConfig`

| Field                  | Default                    | Notes                                                                                                                                                                                                                                                                                                                                                                                                                          |
| ---------------------- | -------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `groupId`              | required for `subscribe()` | [group.id](https://kafka.apache.org/44/configuration/consumer-configs/#group.id). Optional for `assign()` (see [Assign mode](../../guides/consumer/#assign-mode)); needed there only to call `commitOffsets`                                                                                                                                                                                                                   |
| `groupProtocol`        | `'classic'`                | [group.protocol](https://kafka.apache.org/44/configuration/consumer-configs/#group.protocol). `'consumer'` opts into KIP-848 (Kafka 4.0+)                                                                                                                                                                                                                                                                                      |
| `sessionTimeout`       | `30000`                    | [session.timeout.ms](https://kafka.apache.org/44/configuration/consumer-configs/#session.timeout.ms). Unused when `groupProtocol: 'consumer'`                                                                                                                                                                                                                                                                                  |
| `rebalanceTimeout`     | `60000`                    | [max.poll.interval.ms](https://kafka.apache.org/44/configuration/consumer-configs/#max.poll.interval.ms)                                                                                                                                                                                                                                                                                                                       |
| `heartbeatInterval`    | `3000`                     | [heartbeat.interval.ms](https://kafka.apache.org/44/configuration/consumer-configs/#heartbeat.interval.ms). Unused when `groupProtocol: 'consumer'`                                                                                                                                                                                                                                                                            |
| `leaveGroupTimeout`    | `requestTimeout` (`30000`) | Max ms `disconnect()` / `stop()` waits to leave the consumer group (`LeaveGroup` or KIP-848 leave heartbeat) and close fetch sessions. Unbounded when `enforceRequestTimeout: false` unless set explicitly; classic static members skip `LeaveGroup`. On timeout, logs a warning and closes connections                                                                                                                        |
| `commitLingerMs`       | `0`                        | Window in ms to coalesce manual `commitOffsets()` calls into a single `OffsetCommit` carrying the highest offset per partition. `0` disables coalescing. Every caller's promise settles with that request's result; partitions revoked, lost, or unowned in the meantime are dropped before sending (resolving without sending when none remain), and a rebalance or `disconnect()` / `stop()` flushes the pending batch first |
| `partitionAssigners`   | `[roundRobin]`             | Classic protocol only. KIP-848 uses server-side assignment                                                                                                                                                                                                                                                                                                                                                                     |
| `groupRemoteAssignor`  |                            | [group.remote.assignor](https://kafka.apache.org/44/configuration/consumer-configs/#group.remote.assignor). `'uniform' \| 'range'`, KIP-848 only (`groupProtocol: 'consumer'`); ignored otherwise                                                                                                                                                                                                                              |
| `readUncommitted`      | `false`                    | Isolation defaults to `read_committed`. [isolation.level](https://kafka.apache.org/44/configuration/consumer-configs/#isolation.level)                                                                                                                                                                                                                                                                                         |
| `autoOffsetReset`      |                            | [auto.offset.reset](https://kafka.apache.org/44/configuration/consumer-configs/#auto.offset.reset). `'earliest'`, `'latest'`, `'none'`, or `'by_duration:<ISO-8601>'` (KIP-1106)                                                                                                                                                                                                                                               |
| `rackId`               | `''`                       | [client.rack](https://kafka.apache.org/44/configuration/consumer-configs/#client.rack)                                                                                                                                                                                                                                                                                                                                         |
| `groupInstanceId`      |                            | [group.instance.id](https://kafka.apache.org/44/configuration/consumer-configs/#group.instance.id). See [Static membership](../../guides/consumer-rebalances/#static-membership-groupinstanceid)                                                                                                                                                                                                                               |
| `maxBytesPerPartition` | `1048576`                  | [max.partition.fetch.bytes](https://kafka.apache.org/44/configuration/consumer-configs/#max.partition.fetch.bytes)                                                                                                                                                                                                                                                                                                             |
| `minBytes`             | `1`                        | [fetch.min.bytes](https://kafka.apache.org/44/configuration/consumer-configs/#fetch.min.bytes)                                                                                                                                                                                                                                                                                                                                 |
| `maxBytes`             | `10485760`                 | [fetch.max.bytes](https://kafka.apache.org/44/configuration/consumer-configs/#fetch.max.bytes)                                                                                                                                                                                                                                                                                                                                 |
| `maxWaitTimeInMs`      | `5000`                     | [fetch.max.wait.ms](https://kafka.apache.org/44/configuration/consumer-configs/#fetch.max.wait.ms)                                                                                                                                                                                                                                                                                                                             |
| `checkCrcs`            | `true`                     | Verify each fetched batch's CRC. `false` skips the check for throughput — see [Throughput](../../guides/throughput/#checkcrcs). [check.crcs](https://kafka.apache.org/44/configuration/consumer-configs/#check.crcs)                                                                                                                                                                                                           |
| `retry`                | `{ retries: 5 }`           |                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `hooks`                | unset                      | Ordered async `onConsume`/`onCommit` hooks (not an interceptor SPI). See [Consumer hooks](../../guides/consumer/#hooks)                                                                                                                                                                                                                                                                                                        |

While a partition has a fetched batch waiting behind the one being processed, fetches from its
broker for the other partitions skip the long poll: they return whatever is available at once,
ignoring `minBytes` and `maxWaitTimeInMs`.

`committed`, `position`, and `currentLag` on `Consumer` read committed
offsets, fetch position, and lag without any extra config. See
[Consumer](../../guides/consumer/#committed-offsets-position-and-lag) and
[`committed` / `position` / `currentLag`](../consumer/#committed--position--currentlag).

## `ShareConsumerConfig`

| Field               | Default          | Notes                                                                              |
| ------------------- | ---------------- | ---------------------------------------------------------------------------------- |
| `groupId`           | required         | Share group id (KIP-932)                                                           |
| `heartbeatInterval` | `3000`           | Membership heartbeat interval, ms. The broker may override via ShareGroupHeartbeat |
| `maxWaitTimeInMs`   | `5000`           | ShareFetch max wait, ms                                                            |
| `minBytes`          | `1`              | ShareFetch min bytes                                                               |
| `maxBytes`          | `50MiB`          | ShareFetch max bytes                                                               |
| `maxRecords`        | `500`            | ShareFetch max records                                                             |
| `batchSize`         | `100`            | ShareFetch batch size                                                              |
| `shareAcquireMode`  | `0`              | ShareFetch v2 (Kafka 4.2+): `0` batch-optimized, `1` record-limit (KIP-1206)       |
| `rackId`            | `''`             | Optional rack for assignment                                                       |
| `retry`             | `{ retries: 5 }` |                                                                                    |

Requires Kafka 4.1+ with share groups enabled. See [Consumer](../../guides/consumer/#share-groups-kip-932).

## `AdminConfig`

| Field                  | Default                            | Notes                                                                                                                                                                                                                                |
| ---------------------- | ---------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `retry`                | inherited from `KafkaConfig.retry` |                                                                                                                                                                                                                                      |
| `bootstrapControllers` | unset                              | KIP-919: controller `host:port` list (or a function) instead of `KafkaConfig.brokers` for this admin instance. Requires DescribeCluster v1 (Kafka 3.7+). See [Admin: Controller bootstrap](../../guides/admin/#controller-bootstrap) |

Admin [admin configs](https://kafka.apache.org/44/configuration/admin-configs/).
