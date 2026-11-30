"""Run each profile in fresh volumes using the repository's Kafka 4.4 fixture."""

import json
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path

from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient

HERE = Path(__file__).resolve().parent
FIXTURE = HERE.parents[1] / "packages/core/test/assets/docker-compose.kraft-4-4.yml"
IMAGE = "apache/kafka@sha256:833b867a9585a141da455dc2b57431c65cbccb27f11c91f694444cca9f777e0f"
NATIVE_IMAGE = "apache/kafka-native@sha256:11fde816adf384402de9f3e57aeaf2c3722ba0671610247817688d07441714b4"
BOOTSTRAP = "127.0.0.1:19092,127.0.0.1:19095,127.0.0.1:19098"
BROKERS = ("kafka1", "kafka2", "kafka3")
GC_LOG_PATH = "/tmp/broker-gc.log"
LOG_DIRECTORY = "/var/lib/kafka/data"
# The image's launcher appends its CDS archive to KAFKA_JVM_PERFORMANCE_OPTS, so the variable is
# never empty and kafka-run-class.sh skips these defaults. The stock arm runs the JVM's own G1 settings.
KAFKA_SCRIPT_G1_FLAGS = (
    "-server -XX:+UseG1GC -XX:MaxGCPauseMillis=20 -XX:InitiatingHeapOccupancyPercent=35"
    " -XX:+ExplicitGCInvokesConcurrent -XX:MaxInlineLevel=15"
)
# Heap size in MiB and the JVM flags added to the image's own.
PROFILES = {
    "stock": (1024, None),
    "g1flags": (1024, KAFKA_SCRIPT_G1_FLAGS),
    "zgc": (1024, "-XX:+UseZGC"),
    "heap512": (512, None),
    "heap1536": (1536, None),
    "native": (1024, None),
}


def command_output(*args):
    return subprocess.check_output(args, text=True).strip()


def compose_config(project, profile):
    """Return the fixture's Compose project with the profile's image, limits and JVM options."""
    config = json.loads(
        command_output(
            "docker", "compose", "-f", str(FIXTURE), "config", "--format", "json"
        )
    )
    config["name"] = project
    config.pop("networks", None)
    heap_mib, jvm_flags = PROFILES[profile]
    heap_flags = f"-Xms{heap_mib}m -Xmx{heap_mib}m"
    for service in config["services"].values():
        for key in ("container_name", "networks", "labels"):
            service.pop(key, None)
        service.update(
            image=IMAGE,
            cpus=2,
            mem_limit="2g",
            memswap_limit="2g",
            restart="no",
            healthcheck={"disable": True},
        )
        env = service["environment"]
        env.update(
            KAFKA_HEAP_OPTS=heap_flags,
            KAFKA_GC_LOG_OPTS=f"-Xlog:gc*,gc+phases=debug:file={GC_LOG_PATH}:timemillis,tags",
            KAFKA_LOG_DIRS=LOG_DIRECTORY,
            # The default five-minute check would let a trial outgrow its topic retention.
            KAFKA_LOG_RETENTION_CHECK_INTERVAL_MS="5000",
        )
        if jvm_flags:
            env["KAFKA_JVM_PERFORMANCE_OPTS"] = jvm_flags
        if profile == "native":
            # The native binary reads heap and GC options from its arguments and logs
            # collections to stdout. Its image has no log directory that the
            # unprivileged user can write, so the broker runs as root.
            service.update(image=NATIVE_IMAGE, user="0")
            del service["entrypoint"]
            env["KAFKA_OPTS"] += f" {heap_flags} -XX:+PrintGC"
        port = int(service["ports"][0]["published"])
        service["ports"] = [f"127.0.0.1:{port + 10000}:9092"]
        env["KAFKA_ADVERTISED_LISTENERS"] = env["KAFKA_ADVERTISED_LISTENERS"].replace(
            f"PLAINTEXT_HOST://localhost:{port}",
            f"PLAINTEXT_HOST://127.0.0.1:{port + 10000}",
        )
        service["volumes"].append({"type": "volume", "target": LOG_DIRECTORY})
    return config


# One line of cgroup and process counters every two seconds. summarize.py names the columns.
SAMPLER_SCRIPT = """
while true; do
    echo "$(date +%s) $(cat /sys/fs/cgroup/memory.current) $(awk '/^file /{f=$2} /^shmem /{s=$2} END{print f-s}' /sys/fs/cgroup/memory.stat) $(awk '/^Pss:/{print $2}' /proc/1/smaps_rollup) $(awk '/^usage_usec /{print $2}' /sys/fs/cgroup/cpu.stat) $(awk -F= '/^some /{print $NF}' /sys/fs/cgroup/memory.pressure) $(awk -F= '/^some /{print $NF}' /sys/fs/cgroup/io.pressure) $(awk '/^throttled_usec /{print $2}' /sys/fs/cgroup/cpu.stat)"
    sleep 2
done
"""
STARTUP_FACTS_SCRIPT = (
    f"tr '\\0' '\\n' < /proc/1/cmdline | grep '^-X'; head -4 {GC_LOG_PATH};"
    f" cat /sys/fs/cgroup/cpu.max /sys/fs/cgroup/memory.max; df -T {LOG_DIRECTORY}"
)


def wait_for_brokers():
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP, "log_level": 0})
    for _ in range(60):
        try:
            if len(admin.list_topics(timeout=2).brokers) == len(BROKERS):
                return
        except KafkaException as error:
            print(f"Waiting for brokers: {error}", file=sys.stderr)
        time.sleep(1)
    raise RuntimeError("three brokers did not register")


def save_gc_log(profile, compose, name, container_id, directory):
    gc_log = directory / f"{name}-gc.log"
    if profile == "native":
        with gc_log.open("w") as stream:
            subprocess.run(
                ["docker", "logs", "--timestamps", container_id],
                stdout=stream,
                stderr=subprocess.STDOUT,
                check=False,
            )
    else:
        subprocess.run(
            [*compose, "cp", f"{name}:{GC_LOG_PATH}", str(gc_log)], check=False
        )


def run(profile, directory):
    directory.mkdir(parents=True)
    project = "jvm280-" + uuid.uuid4().hex[:10]
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "compose.json"
        path.write_text(json.dumps(compose_config(project, profile)))
        compose = ["docker", "compose", "-p", project, "-f", str(path)]
        samplers = []
        sample_streams = []
        containers = {}
        try:
            subprocess.run([*compose, "up", "-d"], check=True)
            wait_for_brokers()
            for name in BROKERS:
                container_id = command_output(*compose, "ps", "-q", name)
                containers[name] = container_id
                startup_facts = command_output(
                    "docker", "exec", container_id, "sh", "-c", STARTUP_FACTS_SCRIPT
                )
                (directory / f"{name}-startup.txt").write_text(startup_facts + "\n")
                stream = (directory / f"{name}-resources.txt").open("w")
                sample_streams.append(stream)
                samplers.append(
                    subprocess.Popen(
                        ["docker", "exec", container_id, "sh", "-c", SAMPLER_SCRIPT],
                        stdout=stream,
                    )
                )
            try:
                subprocess.run(
                    [sys.executable, "-B", str(HERE / "load.py"), str(directory)],
                    check=True,
                )
            finally:
                for name, container_id in containers.items():
                    save_gc_log(profile, compose, name, container_id, directory)
                    with (directory / f"{name}-state.txt").open("w") as state:
                        subprocess.run(
                            [
                                "docker",
                                "inspect",
                                "--format",
                                "{{json .State}}",
                                container_id,
                            ],
                            stdout=state,
                            check=False,
                        )
        finally:
            subprocess.run([*compose, "down", "-v", "-t", "5"], check=True)
            for sampler in samplers:
                sampler.wait(timeout=15)
            for stream in sample_streams:
                stream.close()


if __name__ == "__main__":
    run(sys.argv[1], Path(sys.argv[2]))
