"""Pace records by scheduled time and measure delivery and live consumption on one clock."""

import json
import math
import struct
import sys
import time
from array import array
from pathlib import Path

from cluster import BOOTSTRAP
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

PARTITIONS = 6
FIXED_RATE = 4000
SEARCH_RATES = range(12000, 60001, 6000)
WARMUP_SECONDS = 20
FIXED_SECONDS = 20
SEARCH_SECONDS = 12
SUSTAINED_SECONDS = 60
# A window passes when it delivers this share of the offered rate, drain time
# included, and both latencies stay within the two targets.
MIN_DELIVERED_SHARE = 0.99
P99_TARGET_MS = 100
P999_TARGET_MS = 250
# A window that has not drained this long after its last scheduled record fails the trial.
DRAIN_TIMEOUT_SECONDS = 60
# Records produced or consumed per loop iteration, so neither side starves the other.
BURST_RECORDS = 512
CLIENT_CONFIG = {"bootstrap.servers": BOOTSTRAP}
PADDING = bytes(1016)
MIB = 1024**2
NS_PER_SECOND = 1_000_000_000


def quantiles_ms(latencies_ns):
    ordered = sorted(latencies_ns)
    return [
        round(ordered[math.ceil(len(ordered) * quantile) - 1] / 1e6, 2)
        for quantile in (0.99, 0.999)
    ]


def measure(topic, rate, seconds, producer, consumer):
    total = rate * seconds
    ack_ns = array("q")
    read_ns = array("q")
    seen = bytearray(total)
    slowest_read_ns = [0] * seconds
    start = time.monotonic_ns()
    epoch = time.time()
    sent = 0

    def due(record_number):
        return start + record_number * NS_PER_SECOND // rate

    def delivered(error, msg):
        if error:
            raise RuntimeError(error)
        (record_number,) = struct.unpack_from(">Q", msg.value())
        ack_ns.append(time.monotonic_ns() - due(record_number))

    while len(ack_ns) < total or len(read_ns) < total:
        now = time.monotonic_ns()
        if now - start > (seconds + DRAIN_TIMEOUT_SECONDS) * NS_PER_SECOND:
            raise TimeoutError(
                f"{topic}: sent {sent}, acknowledged {len(ack_ns)}, received {len(read_ns)}"
            )
        ready = min(
            total, (now - start) * rate // NS_PER_SECOND + 1, sent + BURST_RECORDS
        )
        while sent < ready:
            try:
                producer.produce(
                    topic,
                    struct.pack(">Q", sent) + PADDING,
                    partition=sent % PARTITIONS,
                    on_delivery=delivered,
                )
            except BufferError:
                break
            sent += 1
        producer.poll(0)
        for msg in consumer.consume(BURST_RECORDS, timeout=0):
            if msg.error():
                raise RuntimeError(msg.error())
            (record_number,) = struct.unpack_from(">Q", msg.value())
            if record_number >= total or seen[record_number]:
                raise ValueError(f"unexpected record number {record_number}")
            seen[record_number] = 1
            latency = time.monotonic_ns() - due(record_number)
            read_ns.append(latency)
            scheduled_second = record_number // rate
            slowest_read_ns[scheduled_second] = max(
                slowest_read_ns[scheduled_second], latency
            )
        if sent == ready:
            time.sleep(0.00025)
    achieved = total / ((time.monotonic_ns() - start) / NS_PER_SECOND)
    ack_ms = quantiles_ms(ack_ns)
    read_ms = quantiles_ms(read_ns)
    return {
        "rate": rate,
        "records": total,
        "seconds": seconds,
        "start": epoch,
        "end": time.time(),
        "achieved": round(achieved, 1),
        "ack_ms": ack_ms,
        "read_ms": read_ms,
        # Slowest consumed record among those scheduled in each second of the window.
        "read_peak_ms": [round(latency / 1e6, 1) for latency in slowest_read_ns],
        "pass": achieved >= MIN_DELIVERED_SHARE * rate
        and all(
            p99 <= P99_TARGET_MS and p999 <= P999_TARGET_MS
            for p99, p999 in (ack_ms, read_ms)
        ),
    }


def main(directory):
    admin = AdminClient(CLIENT_CONFIG)
    # Explicit replica and leader order removes random leader-placement effects.
    replicas = [[(p + i) % 3 + 1 for i in range(3)] for p in range(PARTITIONS)]
    producer = Producer(
        {
            **CLIENT_CONFIG,
            "acks": "all",
            "enable.idempotence": True,
            "linger.ms": 5,
            "batch.size": 16384,
            "compression.type": "none",
            "queue.buffering.max.kbytes": 65536,
        }
    )
    consumer = Consumer(
        {
            **CLIENT_CONFIG,
            "group.id": "bench",
            "enable.auto.commit": False,
            "fetch.wait.max.ms": 5,
            "fetch.min.bytes": 1,
        }
    )
    try:
        topic = "live-records"
        admin.create_topics(
            [
                NewTopic(
                    topic,
                    num_partitions=PARTITIONS,
                    replica_assignment=replicas,
                    config={
                        "min.insync.replicas": "2",
                        # A trial writes more than the Docker VM's disk holds. The live
                        # consumer never reads old segments, so each replica keeps little.
                        "segment.bytes": str(128 * MIB),
                        "retention.bytes": str(256 * MIB),
                        "file.delete.delay.ms": "1000",
                    },
                )
            ]
        )[topic].result(30)
        consumer.assign([TopicPartition(topic, p, 0) for p in range(PARTITIONS)])
        producer.list_topics(topic, timeout=10)
        consumer.poll(0.25)

        def run_window(rate, seconds, phase):
            """Measure one window, append it to steps.jsonl and return whether it passed."""
            try:
                result = measure(topic, rate, seconds, producer, consumer)
            except Exception as error:
                (directory / "failure.json").write_text(
                    json.dumps({"rate": rate, "phase": phase, "error": str(error)})
                )
                raise
            result["phase"] = phase
            line = json.dumps(result)
            print(line, flush=True)
            with (directory / "steps.jsonl").open("a") as stream:
                print(line, file=stream)
            return result["pass"]

        run_window(FIXED_RATE, WARMUP_SECONDS, "warmup")
        fixed_passed = run_window(FIXED_RATE, FIXED_SECONDS, "fixed")
        passing = [FIXED_RATE] if fixed_passed else []
        for rate in SEARCH_RATES:
            passed = run_window(rate, SEARCH_SECONDS, "search")
            if not passed:
                # One stall of 120 ms puts over 1% of a 12-second window late, so a
                # rate ends the search only after failing twice.
                passed = run_window(rate, SEARCH_SECONDS, "search")
            if not passed:
                break
            passing.append(rate)
        for rate in reversed(passing):
            if run_window(rate, SUSTAINED_SECONDS, "sustained"):
                break
    finally:
        consumer.close()


if __name__ == "__main__":
    main(Path(sys.argv[1]))
