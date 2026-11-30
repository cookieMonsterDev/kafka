---
title: Broker image tuning
description: Kafka 4.4 broker results under stock G1, Kafka's own G1 flags, ZGC, two heap sizes and the native image, and why this project keeps the upstream image
order: 13
section: reference
---

Should this project ship a Kafka Docker image with tuned JVM settings? This page answers that question from [issue #280](https://github.com/cookieMonsterDev/kafka/issues/280). It compares the official `apache/kafka:4.4.0` image under five JVM profiles, and the official native-binary image, on one self-hosted workload.

**Recommendation: keep the upstream image and its defaults.** No profile sustained more load than the stock image reproducibly. ZGC sustained less in every pass, a larger heap did not help, and garbage collection pauses were far shorter than the stalls that broke the latency target. This project ships no tuned image and no opt-in Compose profile.

## Read this first

- All results come from one machine. Three brokers shared a Docker Desktop VM and one virtual disk, which is a weak model of dedicated broker hosts. Dedicated Linux hosts with separate disks could rank the profiles differently.
- Three to five cluster starts per profile rule out a large reproducible gain, not a small one. The spread between starts of one profile is as large as the spread between profiles.
- These results are about the broker, not the client. Client benchmarks are on the [Benchmarks](../benchmarks/) page.

## Profiles

Every profile runs three combined KRaft brokers with a two-vCPU quota and a 2 GiB memory limit each.

| Profile          | Image                 | Heap     | Change from the stock image                       |
| ---------------- | --------------------- | -------- | ------------------------------------------------- |
| Stock            | `apache/kafka`        | 1 GiB    | None. The image's default heap, set explicitly    |
| Kafka's G1 flags | `apache/kafka`        | 1 GiB    | Kafka's own G1 flags from `kafka-run-class.sh`    |
| ZGC              | `apache/kafka`        | 1 GiB    | `-XX:+UseZGC`                                     |
| Heap 512 MiB     | `apache/kafka`        | 512 MiB  | Smaller heap, more memory left for the page cache |
| Heap 1536 MiB    | `apache/kafka`        | 1536 MiB | Larger heap, less memory left for the page cache  |
| Native binary    | `apache/kafka-native` | 1 GiB    | GraalVM native binary with its serial collector   |

The official image never applies Kafka's own G1 flags. Its launcher always appends a class-data-sharing archive to `KAFKA_JVM_PERFORMANCE_OPTS`, so the variable is never empty, and `kafka-run-class.sh` applies its defaults only when it is empty. The stock image therefore runs G1 with the JVM's own defaults. To restore Kafka's flags, set the variable on the broker container:

```sh
KAFKA_JVM_PERFORMANCE_OPTS="-server -XX:+UseG1GC -XX:MaxGCPauseMillis=20 -XX:InitiatingHeapOccupancyPercent=35 -XX:+ExplicitGCInvokesConcurrent -XX:MaxInlineLevel=15"
```

The launcher still appends its archive to the value.

## Sustained load

The highest offered load each cluster start held for 60 seconds within the [latency target](#workload), in thousands of records per second. The load ladder is 4,000, then 12,000 to 60,000 in steps of 6,000, which bounds the precision.

```chart
{
  "description": "Bar chart of the median sustained load per profile, in thousands of records per second: stock 30, Kafka's G1 flags 42, ZGC 18, heap 512 MiB 24, heap 1536 MiB 12, native binary 12. The table below lists every cluster start.",
  "chart": {
    "type": "bar",
    "height": 340
  },
  "plotOptions": {
    "bar": {
      "horizontal": true,
      "barHeight": "70%"
    }
  },
  "title": {
    "text": "Higher is better (thousand records/s)"
  },
  "subtitle": {
    "text": "Median across cluster starts. Starts of one profile vary as much as profiles do."
  },
  "series": [
    {
      "name": "Median sustained load",
      "data": [30, 42, 18, 24, 12, 12]
    }
  ],
  "xaxis": {
    "categories": ["Stock", "Kafka's G1 flags", "ZGC", "Heap 512 MiB", "Heap 1536 MiB", "Native binary"],
    "title": {
      "text": "thousand records per second"
    },
    "max": 60
  }
}
```

| Profile          | Each cluster start | Median |
| ---------------- | ------------------ | ------ |
| Stock            | 24, 36, 36, 30, 24 | 30     |
| Kafka's G1 flags | 48, 12, 42, 24, 42 | 42     |
| ZGC              | 18, 24, 12         | 18     |
| Heap 512 MiB     | 24, 18, 36         | 24     |
| Heap 1536 MiB    | 12, 12, 36         | 12     |
| Native binary    | 4, 24, 12          | 12     |

Kafka's G1 flags have the highest median, but their five starts range from 12 to 48 and contain the whole stock range of 24 to 36.

## Latency at a fixed load

The median across cluster starts of the latency in a 20-second window at 4,000 records/s, where every profile passed. Acknowledgement latency ends at the producer's delivery report; consumer latency ends when the live consumer reads the record.

| Profile          | Acknowledgement p99 | Acknowledgement p99.9 | Consumer p99 | Consumer p99.9 | Longest GC pause |
| ---------------- | ------------------- | --------------------- | ------------ | -------------- | ---------------- |
| Stock            | 9.3 ms              | 26.1 ms               | 9.6 ms       | 27.5 ms        | 16–23 ms         |
| Kafka's G1 flags | 8.1 ms              | 15.9 ms               | 8.3 ms       | 16.5 ms        | 8 ms             |
| ZGC              | 7.8 ms              | 12.9 ms               | 7.9 ms       | 13.3 ms        | under 0.1 ms     |
| Heap 512 MiB     | 9.1 ms              | 24.3 ms               | 9.3 ms       | 25.4 ms        | 7 ms             |
| Heap 1536 MiB    | 11.1 ms             | 32.6 ms               | 11.9 ms      | 34.1 ms        | 19–29 ms         |
| Native binary    | 12.0 ms             | 25.4 ms               | 12.6 ms      | 26.8 ms        | 18–21 ms         |

The pause column gives the range across cluster starts. Every profile is far inside the target at this load. Kafka's G1 flags halved the longest pause in all five starts, and consumer p99.9 was 14–21 ms in four of them against 21–37 ms for stock.

## Memory and CPU

Memory is the median per broker across the 60-second windows, where every JVM profile held over 1.9 GiB of its 2 GiB limit. CPU is the median use of the three brokers together at 4,000 records/s, out of a six-vCPU quota. It reached 2.7 cores at the highest loads.

| Profile          | Broker process | File cache | CPU at 4,000 records/s |
| ---------------- | -------------- | ---------- | ---------------------- |
| Stock            | 954 MiB        | 1,053 MiB  | 0.59 cores             |
| Kafka's G1 flags | 958 MiB        | 1,005 MiB  | 0.57 cores             |
| ZGC              | 1,135 MiB      | 821 MiB    | 0.56 cores             |
| Heap 512 MiB     | 644 MiB        | 1,363 MiB  | 0.63 cores             |
| Heap 1536 MiB    | 1,255 MiB      | 771 MiB    | 0.69 cores             |
| Native binary    | 201 MiB        | 1,668 MiB  | 0.76 cores             |

## Pauses and stalls

Garbage collection pauses do not explain the missed targets. In every 60-second window that missed the target, a record was delayed far longer than the longest pause in that window.

```chart
{
  "description": "Grouped bar chart of the 60-second windows that missed the latency target. Longest GC pause per profile in milliseconds: stock 30, Kafka's G1 flags 38, ZGC 0.1, heap 512 MiB 49, heap 1536 MiB 47, native binary 226. Median slowest record per window: stock 368, Kafka's G1 flags 359, ZGC 1,431, heap 512 MiB 301, heap 1536 MiB 925, native binary 234. The table below lists the ranges.",
  "chart": {
    "type": "bar",
    "height": 420
  },
  "plotOptions": {
    "bar": {
      "horizontal": true,
      "barHeight": "85%"
    }
  },
  "title": {
    "text": "Windows that missed the target (ms)"
  },
  "subtitle": {
    "text": "Longest GC pause against the median slowest record per window."
  },
  "series": [
    {
      "name": "Longest GC pause",
      "data": [30, 38, 0.1, 49, 47, 226]
    },
    {
      "name": "Slowest record, median per window",
      "data": [368, 359, 1431, 301, 925, 234]
    }
  ],
  "xaxis": {
    "categories": ["Stock", "Kafka's G1 flags", "ZGC", "Heap 512 MiB", "Heap 1536 MiB", "Native binary"],
    "title": {
      "text": "milliseconds"
    },
    "max": 1600
  }
}
```

| Profile          | Windows that missed | Longest GC pause | Slowest record per window |
| ---------------- | ------------------- | ---------------- | ------------------------- |
| Stock            | 11                  | 30 ms            | 159–720 ms                |
| Kafka's G1 flags | 7                   | 38 ms            | 274–727 ms                |
| ZGC              | 11                  | 0.1 ms           | 185 ms–41.3 s             |
| Heap 512 MiB     | 5                   | 49 ms            | 227 ms–2.0 s              |
| Heap 1536 MiB    | 8                   | 47 ms            | 191 ms–2.1 s              |
| Native binary    | 7                   | 226 ms           | 184–414 ms                |

Pressure counters recorded during the last seven cluster starts show no memory stall and no CPU throttling in any window, and at most 1.1% I/O stall. The cause was not isolated. The remaining candidates are the shared virtual disk, scheduling of the Docker VM, the forwarded ports between the clients and the brokers, and the load generator itself.

## Findings

- **No profile beats stock reproducibly.** Every JVM profile overlaps the stock range in at least one cluster start, and no profile stays above it.
- **Kafka's G1 flags help only at moderate load.** They halve the longest pause and lower p99.9 at 4,000 records/s, but the gain under load is too irregular to make them a default.
- **ZGC sustained less under load.** Its stop-the-world phases are negligible and its fixed-load latency is the lowest, yet it sustained less than stock in each of the three passes. It holds about 180 MiB more process memory for the same heap, and in one 60-second window the brokers delivered 28,500 of 48,000 records/s with records delayed by 41 seconds. Its logs record no allocation stall.
- **A larger heap does not help.** Two of three 1536 MiB starts sustained only 12,000 records/s and the third matched stock. A 512 MiB heap left 300 MiB more for the page cache without sustaining more.
- **The native image is not a production alternative.** Its broker process holds 190–450 MiB, but it sustained 4,000, 24,000 and 12,000 records/s against 24,000 to 36,000 for stock, and its serial collector paused for up to 226 ms. Its own launcher warns that the image is experimental and meant for local testing and development.

## Setup

### Environment

- Official `apache/kafka:4.4.0` image index `sha256:833b867a9585a141da455dc2b57431c65cbccb27f11c91f694444cca9f777e0f`, with Temurin OpenJDK 25.0.4.1+1-LTS.
- Official `apache/kafka-native:4.4.0` image index `sha256:11fde816adf384402de9f3e57aeaf2c3722ba0671610247817688d07441714b4`, built with GraalVM CE 25.0.2+10.1.
- Both images ran as Linux arm64 on an Apple M5 with 10 CPU cores and 32 GiB RAM, macOS 27.2.1, on AC power with Low Power Mode off.
- Docker Engine 29.9.2 and Compose 5.6.1. The LinuxKit 7.0.14 VM had six vCPUs and 9.7 GiB RAM, and four unrelated service containers shared it.
- Each broker had a two-vCPU quota and a 2 GiB cgroup v2 memory limit with swap disabled. All log directories were ext4 volumes on the same virtual block device.
- The JVM profiles ran the project's Kafka 4.4 integration fixture, with its authorizer, TLS and SASL listeners. The clients ran on the host with librdkafka 2.12.1.
- 22 cluster starts on 2026-11-30, none failed.

### Workload

A producer writes 1 KiB records and one live consumer reads every partition. Each cluster start uses one topic with six partitions, two partition leaders on each broker, replication factor three and two minimum in-sync replicas. The producer is idempotent, waits for all in-sync replicas, spreads records evenly across partitions, and batches up to 16 KiB with a 5 ms linger, without compression. The consumer runs in assign mode with a 5 ms maximum fetch wait. Every window checks that each record arrives exactly once.

Latency runs from a record's **scheduled** send time, so delay that builds up before a record is enqueued counts. A window passes when it delivers at least 99% of the offered rate and both latencies meet **p99 ≤100 ms and p99.9 ≤250 ms**. These are targets chosen for this investigation.

Each cluster start keeps one topic, one producer and one consumer through four phases:

1. **Warm-up:** 20 seconds at 4,000 records/s, not reported.
2. **Fixed load:** 20 seconds at 4,000 records/s.
3. **Search:** 12-second windows from 12,000 records/s in steps of 6,000, up to 60,000. A rate ends the search only after failing twice.
4. **Sustained:** 60-second windows, descending from the highest rate that passed the search and stopping at the first pass. That rate is the result.

The first fifteen cluster starts ran the five JVM profiles in forward, reverse and interleaved order. The native starts and two more starts each of stock and Kafka's G1 flags ran in a second block. The stock results of both blocks overlap.
