"""Reduce the broker samples and GC logs into one row per load window."""

import csv
import json
import re
import statistics
import sys
from datetime import datetime
from pathlib import Path

from cluster import BROKERS
from load import P99_TARGET_MS

# JVM unified logging, decorated with wall-clock time in epoch milliseconds.
JVM_PAUSE = re.compile(
    r"^\[(\d+)ms\]\[gc(?:,phases)?\s*\] GC\(\d+\) (?:[YO]: )?Pause .* ([\d.]+)ms$"
)
# The native binary's collections on stdout, prefixed by `docker logs --timestamps`.
NATIVE_PAUSE = re.compile(r"^(\S+) \[[\d.]+s\] GC\(\d+\) Pause .* ([\d.]+)ms$")
MIB = 1024**2
# Sample columns, in the order the sampler in cluster.py prints them. Trials recorded
# before the pressure counters were added stop at CPU_USEC.
(
    TIME_S,
    MEMORY_BYTES,
    FILE_CACHE_BYTES,
    PSS_KIB,
    CPU_USEC,
    MEMORY_STALL_USEC,
    IO_STALL_USEC,
    THROTTLED_USEC,
) = range(8)


def pause_within(line, start, end):
    """Return the length in milliseconds of a GC pause logged inside the window."""
    match = JVM_PAUSE.match(line)
    if match:
        logged = int(match[1]) / 1000
    else:
        match = NATIVE_PAUSE.match(line)
        if not match:
            return None
        logged = datetime.fromisoformat(match[1]).timestamp()
    return float(match[2]) if start <= logged <= end else None


def broker_metrics(directory, start, end):
    cpu = []
    memory = []
    file_cache = []
    process = []
    pauses = []
    stalls = {MEMORY_STALL_USEC: [], IO_STALL_USEC: [], THROTTLED_USEC: []}
    for broker in BROKERS:
        samples = []
        for line in (directory / f"{broker}-resources.txt").read_text().splitlines():
            sample = list(map(int, line.split()))
            # Sample timestamps are truncated to seconds. Drop boundary seconds.
            if start <= sample[TIME_S] and sample[TIME_S] + 1 <= end:
                samples.append(sample)
        if len(samples) < 2:
            raise ValueError(f"Insufficient samples in {directory}/{broker}")
        first, last = samples[0], samples[-1]
        elapsed_usec = (last[TIME_S] - first[TIME_S]) * 1e6
        cpu.append((last[CPU_USEC] - first[CPU_USEC]) / elapsed_usec)
        for column, shares in stalls.items():
            if column < len(first):
                shares.append(100 * (last[column] - first[column]) / elapsed_usec)
        for sample in samples:
            memory.append(sample[MEMORY_BYTES] / MIB)
            file_cache.append(sample[FILE_CACHE_BYTES] / MIB)
            process.append(sample[PSS_KIB] / 1024)
        with (directory / f"{broker}-gc.log").open() as stream:
            for line in stream:
                pause_ms = pause_within(line, start, end)
                if pause_ms is not None:
                    pauses.append(pause_ms)

    def mean_share(column):
        shares = stalls[column]
        return round(statistics.mean(shares), 1) if shares else None

    return {
        "cluster_cpu_cores": round(sum(cpu), 2),
        "broker_memory_mib": round(statistics.median(memory), 1),
        "process_pss_mib": round(statistics.median(process), 1),
        "file_cache_mib": round(statistics.median(file_cache), 1),
        "gc_pauses": len(pauses),
        "max_pause_ms": max(pauses, default=None),
        "memory_stall_pct": mean_share(MEMORY_STALL_USEC),
        "io_stall_pct": mean_share(IO_STALL_USEC),
        "cpu_throttled_pct": mean_share(THROTTLED_USEC),
    }


def rows(root):
    for path in sorted(root.glob("*/steps.jsonl")):
        profile, repeat = path.parent.name.split("-")
        for line in path.read_text().splitlines():
            step = json.loads(line)
            if step["phase"] == "warmup":
                continue
            yield dict(
                profile=profile,
                repeat=int(repeat),
                phase=step["phase"],
                offered_rps=step["rate"],
                delivered_rps=step["achieved"],
                records=step["records"],
                ack_p99_ms=step["ack_ms"][0],
                ack_p999_ms=step["ack_ms"][1],
                read_p99_ms=step["read_ms"][0],
                read_p999_ms=step["read_ms"][1],
                passed=step["pass"],
                # Seconds whose slowest consumed record missed the p99 target, and the slowest record.
                slow_seconds=sum(peak > P99_TARGET_MS for peak in step["read_peak_ms"]),
                read_max_ms=max(step["read_peak_ms"]),
                **broker_metrics(path.parent, step["start"], step["end"]),
            )


if __name__ == "__main__":
    root = Path(sys.argv[1])
    for trial in sorted(path for path in root.iterdir() if path.is_dir()):
        failure = trial / "failure.json"
        if failure.exists():
            print(f"Failed trial {trial.name}: {failure.read_text()}", file=sys.stderr)
        elif not (trial / "steps.jsonl").exists():
            print(f"Trial {trial.name} recorded no window", file=sys.stderr)
    results = list(rows(root))
    if not results:
        sys.exit(f"No measured window under {root}")
    writer = csv.DictWriter(sys.stdout, results[0].keys(), lineterminator="\n")
    writer.writeheader()
    writer.writerows(results)
