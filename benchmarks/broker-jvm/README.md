# Kafka 4.4 broker JVM experiment

This experiment answers [issue #280](https://github.com/cookieMonsterDev/kafka/issues/280): should this repository ship a Kafka Docker image with tuned JVM settings? It runs one self-hosted workload against the official `apache/kafka:4.4.0` image under five JVM profiles, and against the official native-binary image.

**Recommendation: keep the upstream image and its defaults.** No profile sustained more load than the stock image reproducibly, ZGC sustained less in every pass, a larger heap did not help, and garbage collection pauses were far shorter than the stalls that broke the latency target. The measurements are in [Results](#results) and the raw rows in [results.csv](results.csv).

## Profiles

Every profile runs three combined KRaft brokers with a two-vCPU quota and a 2 GiB memory limit each.

| Profile    | Image                 | Heap     | Change from the stock image                           |
| ---------- | --------------------- | -------- | ----------------------------------------------------- |
| `stock`    | `apache/kafka`        | 1 GiB    | None. The heap is the image's default, set explicitly |
| `g1flags`  | `apache/kafka`        | 1 GiB    | Kafka's own G1 flags from `kafka-run-class.sh`        |
| `zgc`      | `apache/kafka`        | 1 GiB    | `-XX:+UseZGC`                                         |
| `heap512`  | `apache/kafka`        | 512 MiB  | Smaller heap, more memory left for the page cache     |
| `heap1536` | `apache/kafka`        | 1536 MiB | Larger heap, less memory left for the page cache      |
| `native`   | `apache/kafka-native` | 1 GiB    | GraalVM native binary with its serial collector       |

The `g1flags` profile exists because of how the official image starts. Its launcher, `/etc/kafka/docker/launch`, always appends a class-data-sharing archive to `KAFKA_JVM_PERFORMANCE_OPTS`, and the fixture's [entrypoint](../../packages/core/scripts/format-and-start.sh), which the JVM profiles start through, repeats that step. The variable is therefore never empty and `kafka-run-class.sh` skips its default `-XX:+UseG1GC -XX:MaxGCPauseMillis=20 -XX:InitiatingHeapOccupancyPercent=35 -XX:+ExplicitGCInvokesConcurrent -XX:MaxInlineLevel=15`. The stock image runs G1 with the JVM's own defaults. Setting the variable to those flags restores them, and the launcher still appends the archive.

## Results

Three cluster starts per profile, and five for `stock` and `g1flags`. All 22 trials completed, on 2026-11-30.

"Sustained" is the highest offered load, in thousands of records per second, that a trial held for 60 seconds within the [latency target](#workload-and-decision-rule). The load ladder is 4,000, then 12,000 to 60,000 in steps of 6,000, which bounds the precision. The latency columns are the median across trials of the consumer-observed latency in the 20-second window at 4,000 records/s.

| Profile    | Sustained, per trial | Median | p99 at 4,000/s | p99.9 at 4,000/s |
| ---------- | -------------------- | ------ | -------------- | ---------------- |
| `stock`    | 24, 36, 36, 30, 24   | 30     | 9.6 ms         | 27.5 ms          |
| `g1flags`  | 48, 12, 42, 24, 42   | 42     | 8.3 ms         | 16.5 ms          |
| `zgc`      | 18, 24, 12           | 18     | 7.9 ms         | 13.3 ms          |
| `heap512`  | 24, 18, 36           | 24     | 9.3 ms         | 25.4 ms          |
| `heap1536` | 12, 12, 36           | 12     | 11.9 ms        | 34.1 ms          |
| `native`   | 4, 24, 12            | 12     | 12.6 ms        | 26.8 ms          |

Memory is the median per broker across the 60-second windows, where every JVM profile held over 1.9 GiB of its 2 GiB limit. CPU is the median use of the three brokers together at 4,000 records/s, out of a six-vCPU quota; it reached 2.7 cores at the highest loads. The pause column is the longest garbage collection pause in any measured window of any trial.

| Profile    | Broker process | File cache | CPU at 4,000/s | Longest GC pause |
| ---------- | -------------- | ---------- | -------------- | ---------------- |
| `stock`    | 954 MiB        | 1,053 MiB  | 0.59 cores     | 39 ms            |
| `g1flags`  | 958 MiB        | 1,005 MiB  | 0.57 cores     | 56 ms            |
| `zgc`      | 1,135 MiB      | 821 MiB    | 0.56 cores     | 0.1 ms           |
| `heap512`  | 644 MiB        | 1,363 MiB  | 0.63 cores     | 49 ms            |
| `heap1536` | 1,255 MiB      | 771 MiB    | 0.69 cores     | 47 ms            |
| `native`   | 201 MiB        | 1,668 MiB  | 0.76 cores     | 226 ms           |

What the numbers show:

- **No profile beats stock reproducibly.** The spread between cluster starts of one profile is as large as the spread between profiles. `g1flags` has the highest median, but its five trials range from 12 to 48 and contain the whole stock range of 24 to 36.
- **At a fixed load every profile is far inside the target.** Kafka's G1 flags halve the longest pause in that window, from 16–23 ms to about 8 ms in all five trials, and p99.9 was 14–21 ms in four of them against 21–37 ms for stock. The second `g1flags` trial was its worst at 46 ms. A smaller heap shortens the pauses as much, without the lower p99.9.
- **ZGC sustained less under load.** Its stop-the-world phases are negligible and its fixed-load latency is the lowest, yet it sustained less than stock in each of the three passes. It holds about 180 MiB more process memory for the same heap, and in one 60-second window the brokers delivered 28,500 of 48,000 records/s with records delayed by 41 seconds. Its logs record no allocation stall, and the experiment did not isolate why it falls behind.
- **A larger heap does not help.** Two of three `heap1536` trials sustained only 12,000 records/s and the third matched stock. A smaller heap left 300 MiB more for the page cache without sustaining more.
- **Garbage collection pauses do not explain the missed targets.** The 42 failed 60-second windows of the JVM profiles each contained a record delayed by at least 159 ms, and by seconds in the worst of them, while the longest pause in those windows was 49 ms. Pressure counters recorded during the last seven trials show no memory stall and no CPU throttling in any window, and at most 1.1% I/O stall. The cause was not isolated. The remaining candidates are the shared virtual disk, scheduling of the Docker VM, the forwarded ports between the clients and the brokers, and the load generator itself, which produces and consumes on one Python thread.
- **The native image is not a production alternative.** Its broker process holds 190–450 MiB, but sustained 4,000, 24,000 and 12,000 records/s against 24,000 to 36,000 for stock, and its serial collector paused for up to 226 ms. Its own launcher warns that the image is experimental and meant for local testing and development.

### Recommendation

- Keep the upstream image and its defaults. The repository ships no tuned image and no opt-in Compose profile.
- Kafka's G1 flags are the cheapest change to try. They lowered p99.9 at moderate load in four of five trials without a lower median sustained rate, and they cost one environment variable: `KAFKA_JVM_PERFORMANCE_OPTS`, set to the flags quoted under [Profiles](#profiles). The gain is too small and too irregular under load to make them a default here.
- No candidate was worth shipping, so the core integration suite was not run against one.

### Limits of this result

- One machine and one workload. The three brokers share a Docker Desktop VM, its six vCPUs and one virtual disk with four unrelated containers, which is a weak model of dedicated broker hosts. Dedicated Linux hosts with separate disks could rank the profiles differently.
- Three to five cluster starts per profile cannot resolve small differences. The result rules out a large reproducible gain, not a small one.
- The native trials and the fourth and fifth `stock` and `g1flags` trials ran in a second block after the others. The stock results of both blocks overlap, 24 to 36 in the first and 24 to 30 in the second.

## Reproduce

Run from the repository root on a machine with Docker Compose, Node.js 24+ and Python 3.13, with loopback ports 19092, 19095 and 19098 free. Allow 10 GiB of free disk in the Docker VM and about three hours.

```sh
work=$(mktemp -d)
python3.13 -m venv "$work/venv"
. "$work/venv/bin/activate"
python -m pip install confluent-kafka==2.12.2
node benchmarks/broker-jvm/matrix.mjs "$work/runs"
```

[The runner](matrix.mjs) starts each trial on a fresh copy of the [4.4 integration fixture](../../packages/core/test/assets/docker-compose.kraft-4-4.yml), copies out its logs, and removes its containers and volumes. It writes `results.csv` when the last trial ends. It holds the same machine-wide lock as the client benchmark and, on macOS, stops when the machine is on battery or in Low Power Mode. After an interruption, delete the directory of the unfinished trial and run the same command to continue with the remaining trials.

The launcher in [cluster.py](cluster.py) leaves the images unmodified. The JVM profiles keep the fixture's entrypoint, authorizer, TLS and SASL listeners and JMX options, so they measure the fixture's broker configuration and not a bare image. The launcher changes the fixture in these ways:

- It publishes only the plaintext client ports, on loopback.
- It disables the fixture's five-second health check, which would start another JVM inside every broker's memory limit.
- It stores each log directory on its own anonymous volume and checks retention every five seconds.
- It writes a GC log with phase detail to a file in each JVM broker.
- The `native` profile starts through its image's own launcher, without the fixture's SCRAM credentials. It runs as root, because that image has no log directory an unprivileged user can write, and passes the heap size as arguments to the binary.

## Environment

- Fixture and benchmark base commit `b61624af20ce1292bd604d41a4c05c3ffb4c90c3`.
- Official `apache/kafka:4.4.0` image index `sha256:833b867a9585a141da455dc2b57431c65cbccb27f11c91f694444cca9f777e0f`, with Temurin OpenJDK 25.0.4.1+1-LTS. Official `apache/kafka-native:4.4.0` image index `sha256:11fde816adf384402de9f3e57aeaf2c3722ba0671610247817688d07441714b4`, built with GraalVM CE 25.0.2+10.1. Both ran as Linux arm64.
- Apple M5 with 10 CPU cores and 32 GiB RAM, macOS 27.2.1, on AC power with Low Power Mode off. Docker Engine 29.9.2 and Compose 5.6.1. The LinuxKit 7.0.14 VM had six vCPUs and 9.7 GiB RAM, and four unrelated service containers shared it.
- Each broker had a two-vCPU quota, unpinned, and a 2 GiB cgroup v2 memory limit with swap disabled. All log directories were ext4 volumes on the same virtual block device.
- The clients ran on the host with CPython 3.13.18, confluent-kafka 2.12.2 and librdkafka 2.12.1.

## Workload and decision rule

A producer writes 1 KiB records and one live consumer reads every partition. Each trial uses one topic with six partitions, two partition leaders on each broker, replication factor three and two minimum in-sync replicas. The producer is idempotent, waits for all in-sync replicas, spreads records evenly across partitions, and batches up to 16 KiB with a 5 ms linger. Values hold an eight-byte record number and 1,016 padding bytes, without compression, keys or headers. The consumer runs in assign mode with a 1-byte fetch minimum and a 5 ms maximum fetch wait. Every window checks that each record number arrives exactly once.

The topic keeps 256 MiB per replica in 128 MiB segments. A trial writes more than the Docker VM's disk holds, and the live consumer never reads old segments.

Latency runs from a record's **scheduled** send time to its delivery report, or to the moment the live consumer reads it, on one monotonic clock. Delay that builds up before a record is enqueued counts. A window passes when it delivers at least 99% of the offered rate including drain time, and both latencies meet p99 ≤100 ms and p99.9 ≤250 ms. These are targets chosen for the experiment.

Each trial keeps one topic, one producer and one consumer through four phases:

1. **Warm-up:** 20 seconds at 4,000 records/s, not reported.
2. **Fixed load:** 20 seconds at 4,000 records/s.
3. **Search:** 12-second windows from 12,000 records/s in steps of 6,000, up to 60,000. One stall of 120 ms fails a window this short, so a rate ends the search only after failing twice.
4. **Sustained:** 60-second windows, descending from the highest rate that passed the search, down to the fixed load of 4,000, and stopping at the first pass. That rate is the trial's result.

The first fifteen trials ran the five JVM profiles in forward, reverse and interleaved order, as listed in [the runner](matrix.mjs). Pilot runs made before Low Power Mode was turned off are excluded.

## Columns in results.csv

[summarize.py](summarize.py) writes one row per window.

- `ack_*` and `read_*` are the latency to the delivery report and to the consumer. `slow_seconds` counts the seconds of the window whose slowest consumed record took over 100 ms, and `read_max_ms` is the slowest record.
- A sampler in each broker reads its cgroup every two seconds. `cluster_cpu_cores` is the CPU time of the three brokers per second of wall time. The memory columns are medians across brokers and samples: `broker_memory_mib` is the cgroup total including cache, `process_pss_mib` is the proportional set size of the broker process, and `file_cache_mib` is the cgroup's `file` minus `shmem`.
- `gc_pauses` and `max_pause_ms` cover completed G1 pauses, ZGC stop-the-world phases and the native binary's collections logged inside the window, across all brokers.
- `memory_stall_pct` and `io_stall_pct` are the share of the window in which at least one broker task was stalled on memory or I/O, from the cgroup's [pressure counters](https://docs.kernel.org/accounting/psi.html), averaged across brokers. `cpu_throttled_pct` is the time the CPU quota throttled the broker. The second block of trials recorded these three; they are empty for the first fifteen.
