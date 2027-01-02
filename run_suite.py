#!/usr/bin/env python3
"""Run Apache Kafka system tests against Java or aiokafka clients."""

import argparse
import datetime as dt
import difflib
import hashlib
import json
import os
import re
from pathlib import Path
import shutil
import signal
import subprocess
import tarfile
import tempfile
import time
import uuid
from collections import Counter

from artifact_archive import archive_case, evidence_files
from historical_kafka import HISTORICAL_VERSIONS, build_historical_image

ROOT = Path(__file__).resolve().parent
WORK = ROOT / ".work"
SUITE_REF = "be816b82d25370ceac697ccf7c88cea873e9b4e3"
BROKER_IMAGE = "apache/kafka:4.1.1@sha256:0bc1bb2478f45b6cea78864df86acdc11e8df2c5172477819a4d12942cbe5d40"
GROUP_MODE_TRANSACTION_FILE = "core/group_mode_transactions_test.py"
GROUP_MODE_TRANSACTION = GROUP_MODE_TRANSACTION_FILE + "::GroupModeTransactionsTest.test_transactions"
GROUP_MODE_SOURCE_SHA256 = "3e92e442b24b5fac1e3d4112a5c4510d55f619740994c7ddf45ce152e35107b1"
MIXED_VERSION_TRANSACTION = "core/transactions_mixed_versions_test.py::TransactionsMixedVersionsTest.test_transactions_mixed_versions"
UPGRADE_TRANSACTION = "core/transactions_upgrade_test.py::TransactionsUpgradeTest.test_transactions_upgrade"
TESTS = {
    "smoke": (
        "client/pluggable_test.py::PluggableConsumerTest.test_start_stop",
        4,
        {"metadata_quorum": "ISOLATED_KRAFT"},
    ),
    "group": (
        "client/consumer_test.py::OffsetValidationTest.test_group_consumption",
        7,
        {"metadata_quorum": "ISOLATED_KRAFT", "group_protocol": "classic"},
    ),
    "replication": (
        "core/replication_test.py::ReplicationTest.test_replication_with_broker_failure",
        7,
        {"metadata_quorum": "ISOLATED_KRAFT", "failure_mode": "clean_shutdown",
         "broker_type": "leader", "security_protocol": "PLAINTEXT", "enable_idempotence": True},
    ),
}
# Keep each profile tied to an exact upstream parameterization.
GROUP_PARAMETERS = TESTS["group"][2]
for mode in ("all", "rolling"):
    TESTS[f"consumer-bounce-{mode}"] = (
        "client/consumer_test.py::OffsetValidationTest.test_consumer_bounce", 7,
        {**GROUP_PARAMETERS, "clean_shutdown": True, "bounce_mode": mode},
    )
TESTS["consumer-failure"] = (
    "client/consumer_test.py::OffsetValidationTest.test_consumer_failure", 7,
    {**GROUP_PARAMETERS, "clean_shutdown": True, "enable_autocommit": False},
)
for mode in ("clean", "hard"):
    TESTS[f"broker-failure-{mode}"] = (
        "client/consumer_test.py::OffsetValidationTest.test_broker_failure", 7,
        {**GROUP_PARAMETERS, "clean_shutdown": mode == "clean", "enable_autocommit": False},
    )
for mode in ("hard_shutdown", "clean_bounce", "hard_bounce"):
    symbol, workers, params = TESTS["replication"]
    TESTS[f"replication-{mode.replace('_', '-')}"] = (symbol, workers, {**params, "failure_mode": mode})

# Additional classic-group recovery parameterizations.
for name in ("consumer-failure", "broker-failure-clean", "broker-failure-hard"):
    symbol, workers, params = TESTS[name]
    TESTS[f"{name}-auto-commit"] = (symbol, workers, {**params, "enable_autocommit": True})
TESTS["broker-rolling-bounce"] = (
    "client/consumer_test.py::OffsetValidationTest.test_broker_rolling_bounce", 7, GROUP_PARAMETERS,
)
for mode in ("all", "rolling"):
    for static in (True, False):
        membership = "static" if static else "dynamic"
        TESTS[f"{membership}-consumer-bounce-{mode}"] = (
            "client/consumer_test.py::OffsetValidationTest.test_static_consumer_bounce_with_eager_assignment", 7,
            {**GROUP_PARAMETERS, "clean_shutdown": True, "static_membership": static,
             "bounce_mode": mode, "num_bounces": 5},
        )
    TESTS[f"static-consumer-rejoin-{mode}"] = (
        "client/consumer_test.py::OffsetValidationTest.test_static_consumer_persisted_after_rejoin", 7,
        {**GROUP_PARAMETERS, "bounce_mode": mode},
    )
for conflicts in (1, 2):
    for stage in ("all", "stable"):
        TESTS[f"static-fencing-{conflicts}-{stage}"] = (
            "client/consumer_test.py::OffsetValidationTest.test_fencing_static_consumer", 10,
            {**GROUP_PARAMETERS, "num_conflict_consumers": conflicts, "fencing_stage": stage},
        )

for bounce in (False, True):
    for from_zero in (False, True):
        mode = "bounce" if bounce else "live"
        offset = "zero" if from_zero else "retained"
        TESTS[f"reassign-{mode}-{offset}"] = (
            "core/reassign_partitions_test.py::ReassignPartitionsTest.test_reassign_partitions", 8,
            {**GROUP_PARAMETERS, "bounce_brokers": bounce, "reassign_from_offset_zero": from_zero},
        )

for quorum_suffix, metadata_quorum in (
    ("", "ISOLATED_KRAFT"),
    ("-combined-kraft", "COMBINED_KRAFT"),
):
    for name, target, mode in (
        ("broker-bounce", "brokers", "clean_bounce"),
        ("broker-hard-bounce", "brokers", "hard_bounce"),
        ("copier-bounce", "clients", "clean_bounce"),
        ("copier-hard-bounce", "clients", "hard_bounce"),
    ):
        for ordered in (True, False):
            workload = "ordered" if ordered else "multipartition"
            for suffix, group_metadata, transactions_v2 in (
                ("", False, False),
                ("-group-metadata", True, False),
                ("-v2", False, True),
                ("-group-metadata-v2", True, True),
            ):
                for group_suffix, group_protocol in (("", "classic"), ("-consumer-protocol", "consumer")):
                    TESTS[f"transactions-{workload}-{name}{suffix}{quorum_suffix}{group_suffix}"] = (
                        "core/transactions_test.py::TransactionsTest.test_transactions", 9,
                        {**GROUP_PARAMETERS, "metadata_quorum": metadata_quorum, "group_protocol": group_protocol,
                         "failure_mode": mode, "bounce_target": target,
                         "check_order": ordered, "use_group_metadata": group_metadata,
                         "use_transactions_v2": transactions_v2},
                    )

for name, target, mode in (
    ("broker-bounce", "brokers", "clean_bounce"),
    ("broker-hard-bounce", "brokers", "hard_bounce"),
    ("copier-bounce", "clients", "clean_bounce"),
    ("copier-hard-bounce", "clients", "hard_bounce"),
):
    TESTS[f"group-mode-transactions-{name}"] = (
        GROUP_MODE_TRANSACTION, 10,
        {"metadata_quorum": "ISOLATED_KRAFT", "bounce_target": target, "failure_mode": mode},
    )

for version in HISTORICAL_VERSIONS:
    TESTS[f"mixed-version-transactions-{version}"] = (
        MIXED_VERSION_TRANSACTION, 8,
        {"metadata_quorum": "ISOLATED_KRAFT", "old_kafka_version": version, "group_protocol": None},
    )
    TESTS[f"upgrade-transactions-{version}"] = (
        UPGRADE_TRANSACTION, 8,
        {"metadata_quorum": "ISOLATED_KRAFT", "from_kafka_version": version, "group_protocol": None},
    )


def is_mixed_version_transaction(test_name):
    return TESTS[test_name][0] == MIXED_VERSION_TRANSACTION


def is_upgrade_transaction(test_name):
    return TESTS[test_name][0] == UPGRADE_TRANSACTION


def is_group_mode_transaction(test_name):
    return TESTS[test_name][0] == GROUP_MODE_TRANSACTION


def is_transaction(test_name):
    return (is_group_mode_transaction(test_name) or is_mixed_version_transaction(test_name) or is_upgrade_transaction(test_name)
            or TESTS[test_name][0] == TESTS["transactions-ordered-broker-bounce"][0])


def supports_aiokafka_consumer(test_name):
    return TESTS[test_name][2].get("group_protocol") != "consumer"


def consumer_choices(test_name, selection):
    if not supports_aiokafka_consumer(test_name):
        if selection == "aiokafka":
            raise ValueError(f"{test_name} requires Java consumers for the KIP-848 group protocol")
        return ["java"]
    return ["java", "aiokafka"] if selection == "both" else [selection]


def supports_aiokafka_copier(test_name):
    params = TESTS[test_name][2]
    # The upstream group_protocol parameter applies to the verifying consumers.
    # The copier always uses assigned partitions in this test method.
    return (TESTS[test_name][0] == TESTS["transactions-ordered-broker-bounce"][0]
            and not (params["use_group_metadata"] or params["use_transactions_v2"]))


def copier_choices(test_name, selection):
    if not is_transaction(test_name):
        return ["java"]
    if not supports_aiokafka_copier(test_name):
        if selection == "aiokafka":
            raise ValueError(f"{test_name} requires the Java transactional copier")
        return ["java"]
    return ["java", "aiokafka"] if selection == "both" else [selection]


def transaction_workload(test_name):
    """Return the number of input partitions and seeded records."""
    if is_group_mode_transaction(test_name):
        return (9, 100000)
    if is_mixed_version_transaction(test_name):
        return (1, 1000)
    if is_upgrade_transaction(test_name):
        return (1, 4500)
    return (1, 33333) if TESTS[test_name][2]["check_order"] else (2, 100000)


def transaction_copier_count(test_name):
    return 3 if is_group_mode_transaction(test_name) else transaction_workload(test_name)[0]


def corrected_group_mode_source(source):
    """Repair the pinned upstream assertion inputs without changing any assertions."""
    if hashlib.sha256(source).hexdigest() != GROUP_MODE_SOURCE_SHA256:
        raise ValueError("Unreviewed group-mode transaction source; reassess its assertion correction")
    original = source.decode("utf-8")
    corrected = original.replace(
        "return seed_producer.acked_by_partition",
        "return {tp.partition: values for tp, values in seed_producer.acked_by_partition.items()}",
        1,
    ).replace(
        "            output_message_set = set(output_messages_by_partition[p])",
        "            input_messages = input_messages_by_partition[p]\n"
        "            output_messages = output_messages_by_partition[p]\n"
        "            concurrently_consumed_messages = concurrently_consumed_message_by_partition[p]\n\n"
        "            output_message_set = set(output_messages_by_partition[p])",
        1,
    )
    return corrected


def group_mode_source(suite):
    return (suite / "tests/kafkatest/tests" / GROUP_MODE_TRANSACTION_FILE).read_bytes()


def prepare_group_mode_source(suite, directory):
    source = group_mode_source(suite)
    corrected = corrected_group_mode_source(source)
    patched = directory / "group_mode_transactions_test.py"
    patched.write_bytes(corrected.encode("utf-8"))
    diff = directory / "upstream-test.patch"
    diff.write_text("".join(difflib.unified_diff(source.decode("utf-8").splitlines(keepends=True),
                                              corrected.splitlines(keepends=True),
                                              fromfile="a/" + GROUP_MODE_TRANSACTION_FILE,
                                              tofile="b/" + GROUP_MODE_TRANSACTION_FILE)))
    return patched, {"original_sha256": GROUP_MODE_SOURCE_SHA256,
                     "corrected_sha256": hashlib.sha256(patched.read_bytes()).hexdigest(),
                     "source": patched.name, "diff": diff.name}


def is_console(test_name):
    return test_name.startswith("reassign-") or is_transaction(test_name)


def is_replication(test_name):
    return TESTS[test_name][0] == TESTS["replication"][0]


# Expected complete process lifetimes per participating consumer worker.
def consumer_lifetimes(name):
    if is_transaction(name):
        return [1, 1]
    if name == "smoke" or is_replication(name) or is_console(name):
        return [1]
    if name.startswith("consumer-bounce-"):
        return [6, 6, 6]
    if name.startswith(("static-consumer-bounce-", "dynamic-consumer-bounce-")):
        return [1, 6, 6]
    if name.startswith("static-consumer-rejoin-"):
        return [2, 2, 2]
    if name.startswith("static-fencing-"):
        return [1] * (3 + TESTS[name][2]["num_conflict_consumers"])
    return [1, 1, 1]


TEST_CLIENT_COUNTS = {
    name: (0 if name == "smoke" else 2 if name.startswith("reassign-") and not TESTS[name][2]["reassign_from_offset_zero"] else 1,
           sum(consumer_lifetimes(name)))
    for name in TESTS
}
CLIENT_GLOBALS = {
    "VerifiableConsumer": {
        "class": "kafkatest.services.verifiable_client.VerifiableClientApp",
        "exec_cmd": "python3 -u /adapters/verifiable_consumer.py --event-log /home/ducker/aiokafka-consumer-events.jsonl",
        "pids": "pgrep -f '^python3 -u /adapters/verifiable_consumer.py '",
        "kill_signal": 15,
    },
    "VerifiableProducer": {
        "class": "kafkatest.services.verifiable_client.VerifiableClientApp",
        "exec_cmd": "python3 -u /adapters/verifiable_producer.py --event-log /home/ducker/aiokafka-producer-events.jsonl",
        "pids": "pgrep -f '^python3 -u /adapters/verifiable_producer.py '",
        "kill_signal": 15,
    },
}


def run(command, **kwargs):
    return subprocess.run(command, check=True, text=True, **kwargs)


def revision(path, ref):
    return run(["git", "-C", str(path), "rev-parse", f"{ref}^{{commit}}"], capture_output=True).stdout.strip()


def prepare_suite(path, ref):
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=path.parent, prefix="suite-") as temp:
            checkout = Path(temp) / "kafka"
            if len(ref) == 40 and all(character in "0123456789abcdef" for character in ref.lower()):
                checkout.mkdir()
                run(["git", "-C", str(checkout), "init", "--quiet"])
                run(["git", "-C", str(checkout), "fetch", "--depth", "1", "https://github.com/apache/kafka.git", ref])
                run(["git", "-C", str(checkout), "checkout", "--detach", "FETCH_HEAD"])
            else:
                branch = [] if ref == "HEAD" else ["--branch", ref]
                run(["git", "clone", "--depth", "1", *branch, "https://github.com/apache/kafka.git", str(checkout)])
            checkout.rename(path)
    expected = revision(path, ref) if ref != "HEAD" else revision(path, "HEAD")
    head = revision(path, "HEAD")
    if expected != head:
        raise ValueError(f"Kafka suite directory {path} is at {head}, expected {expected}")
    status = run(["git", "-C", str(path), "status", "--porcelain", "--", "tests"], capture_output=True).stdout
    if status:
        raise ValueError(f"Kafka tests in {path} have local changes")
    return head


def docker_env():
    env = os.environ.copy()
    if not shutil.which("docker"):
        desktop_bin = Path("/Applications/Docker.app/Contents/Resources/bin")
        if (desktop_bin / "docker").is_file():
            env["PATH"] = str(desktop_bin) + os.pathsep + env["PATH"]
    return env


class Docker:
    def __init__(self):
        self.env = docker_env()

    def run(self, *args, **kwargs):
        kwargs.setdefault("timeout", 45)
        return subprocess.run(["docker", *args], env=self.env, text=True, **kwargs)

    def checked(self, *args, **kwargs):
        return self.run(*args, check=True, **kwargs)

    def output(self, *args):
        return self.checked(*args, capture_output=True).stdout.strip()


def build_image(docker, args, client_ref, result_root):
    label = hashlib.sha256(f"{args.broker_image}:{client_ref}".encode()).hexdigest()[:16]
    image = f"aiokafka-kafkatest:{label}"
    with tempfile.TemporaryDirectory(dir=WORK, prefix="build-") as temp:
        archive = Path(temp) / "aiokafka.tar"
        run(["git", "-C", str(args.aiokafka_source), "archive", "--format=tar", f"--output={archive}", client_ref])
        print(f"Building worker image {image}; log: {result_root / 'build.log'}", flush=True)
        with (result_root / "build.log").open("w") as log:
            docker.checked("build", "--progress=plain", "-f", str(ROOT / "docker/Dockerfile"),
                           "--build-arg", f"KAFKA_IMAGE={args.broker_image}", "-t", image, temp,
                           stdout=log, stderr=subprocess.STDOUT, timeout=1200)
    return image


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


def cluster_file(path, workers):
    nodes = []
    for worker in workers:
        nodes.append({
            "externally_routable_ip": worker,
            "ssh_config": {
                "host": worker, "hostname": worker, "port": 22,
                "user": "ducker", "identityfile": "/home/ducker/.ssh/id_rsa", "password": "",
            },
        })
    write_json(path, {"nodes": nodes})


def collect_worker_logs(docker, workers, directory, console=False, copier=False):
    console_workers = {event["worker"] for event in read_fault_evidence(directory)
                       if event["event"] == "start" and event["role"] == "consumer"} if console else set()
    for worker in workers:
        with (directory / f"{worker}.container.log").open("w") as log:
            docker.run("logs", worker, stdout=log, stderr=subprocess.STDOUT)
        for role in (("producer", "consumer", "transactional_copier") if copier else ("producer", "consumer")):
            docker.run("cp", f"{worker}:/home/ducker/aiokafka-{role}-events.jsonl",
                       str(directory / f"{worker}.{role}.events.jsonl"), capture_output=True)
        if worker in console_workers:
            for stream in ("stdout", "stderr"):
                docker.run("cp", f"{worker}:/mnt/console_consumer/console_consumer.{stream}",
                           str(directory / f"{worker}.console.{stream}"), capture_output=True)


def read_upstream_result(directory, test_path, parameters):
    reports = list((directory / "ducktape").glob("*/report.json"))
    reports = [report for report in reports if not report.parent.is_symlink()]
    if len(reports) != 1:
        return None
    report = json.loads(reports[0].read_text())
    _, test_symbol = test_path.split("::", 1)
    cls_name, method_name = test_symbol.split(".")
    tests = report["results"]
    if len(tests) != 1:
        return None
    test = tests[0]
    if (test["cls_name"], test["function_name"], test["injected_args"]) != (cls_name, method_name, parameters):
        return None
    result = {"test_id": test["test_id"], "status": test["test_status"],
              "duration_seconds": test["run_time_seconds"]}
    if test["test_status"] != "PASS":
        result["failure_summary"] = test.get("summary")
    return result


def read_coordinator_discoveries(directory):
    """Native aiokafka coordinator discovery messages from retained service logs."""
    discoveries = {}
    pattern = re.compile(r"Discovered coordinator (\d+) for group (\S+)")
    for file, stream in evidence_files(directory, "verifiable_consumer.stdout"):
        matches = pattern.findall(stream.read())
        if matches:
            discoveries[file.parent.name] = [{"coordinator": int(node), "group": group} for node, group in matches]
    return discoveries


def read_adapter_evidence(directory, role):
    worker_events = {
        file.name: [json.loads(line) for line in file.read_text().splitlines()]
        for file in sorted(directory.glob(f"*.{role}.events.jsonl"))
    }
    events = [event for stream in worker_events.values() for event in stream]
    evidence = {
        "started": sum(event.get("name") == "startup_complete" and event.get("client") == "aiokafka"
                       and event.get("role") == role for event in events),
        "stopped": sum(event.get("name") == "shutdown_complete" for event in events),
    }
    evidence["workers"] = {
        worker: {"started": sum(event.get("name") == "startup_complete" for event in stream),
                 "stopped": sum(event.get("name") == "shutdown_complete" for event in stream)}
        for worker, stream in worker_events.items()
    }
    if role == "producer":
        for worker, stream in worker_events.items():
            evidence["workers"][worker].update(
                records_acked=sum(event.get("name") == "producer_send_success" for event in stream),
                seed=any(event.get("name") == "startup_complete" and event.get("message_create_time") is not None
                         for event in stream),
            )
        evidence.update(
            records_acked=sum(event.get("name") == "producer_send_success" for event in events),
            send_errors=sum(event.get("name") == "producer_send_error" for event in events),
            records_acked_by_partition=dict(Counter(str(event["partition"]) for event in events
                                                    if event.get("name") == "producer_send_success" and "partition" in event)),
        )
    elif role == "transactional_copier":
        for worker, stream in worker_events.items():
            evidence["workers"][worker]["events"] = stream
        evidence.update(
            transaction_outcomes={"committed": sum(event.get("name") == "transaction_committed" for event in events),
                                  "aborted": sum(event.get("name") == "transaction_aborted" and event.get("reason") == "random" for event in events)},
            records_committed=sum(event["count"] for event in events if event.get("name") == "transaction_committed"),
        )
    else:
        for worker, stream in worker_events.items():
            startups = [event for event in stream if event.get("name") == "startup_complete"]
            evidence["workers"][worker].update(
                records_consumed=sum(event["count"] for event in stream if event.get("name") == "records_consumed"),
                groups=[event.get("group_id") for event in startups],
                isolation_levels=[event.get("isolation_level") for event in startups],
            )
        evidence.update(
            records_consumed=sum(event["count"] for event in events if event.get("name") == "records_consumed"),
            record_events=sum(event.get("name") == "record_data" for event in events),
            successful_commits=sum(event.get("name") == "offsets_committed" and bool(event.get("success")) for event in events),
            auto_commits=sum(event.get("name") == "auto_commit_success" for event in events),
            fenced=sum(event.get("name") == "consumer_fenced" for event in events),
            assignments=sum(event.get("name") == "partitions_assigned" for event in events),
            coordinator_discoveries=read_coordinator_discoveries(directory),
        )
    return evidence


def verified_participation(test_name, evidence):
    producer_count, consumer_count = TEST_CLIENT_COUNTS[test_name]
    producer = evidence.get("producer")
    if producer is not None:
        if producer["started"] != producer_count or producer["stopped"] != producer_count or not producer["records_acked"]:
            return False
        workers = producer["workers"].values()
        if len(producer["workers"]) != producer_count or any(
            counts["started"] != 1 or counts["stopped"] != 1 or not counts["records_acked"] for counts in workers
        ):
            return False
        if sum(counts["seed"] for counts in workers) != producer_count - 1:
            return False
    consumer = evidence.get("consumer")
    if consumer is not None:
        if consumer["started"] != consumer_count or consumer["stopped"] != consumer_count:
            return False
        expected = consumer_lifetimes(test_name)
        workers = consumer["workers"].values()
        if sorted(counts["started"] for counts in workers) != expected or any(
            counts["started"] != counts["stopped"] for counts in workers
        ):
            return False
        if test_name.startswith("static-consumer-rejoin-") and not any(
            len({entry["coordinator"] for entry in sequence}) > 1
            for sequence in consumer["coordinator_discoveries"].values()
        ):
            return False
        if test_name.startswith("static-fencing-"):
            return consumer["fenced"] == TESTS[test_name][2]["num_conflict_consumers"] and consumer["assignments"] >= 3
        if is_transaction(test_name):
            return (sorted(group for counts in workers for group in counts["groups"] if group is not None)
                    == ["concurrent_consumer", "verifying_consumer"]
                    and all(counts["isolation_levels"] == ["read_committed"]
                            and counts["records_consumed"] == transaction_workload(test_name)[1] for counts in workers))
        commits = consumer["auto_commits"] if TESTS[test_name][2].get("enable_autocommit") or is_console(test_name) else consumer["successful_commits"]
        if test_name != "smoke" and not (consumer["records_consumed"] and commits):
            return False
        if is_replication(test_name) and consumer["record_events"] != consumer["records_consumed"]:
            return False
    return True


def read_fault_evidence(directory):
    """Extract service starts and SSH signals from the original Ducktape log."""
    logs = [stream.read().splitlines() for _, stream in evidence_files(directory, "test_log.debug")]
    if len(logs) != 1:
        return []
    consumer_start = re.compile(r"Running (?:VerifiableConsumer|ConsoleConsumer)-\S+ node \d+ on (\S+)")
    producer_start = re.compile(r"Running VerifiableProducer-\S+ node \d+ on (\S+)")
    copier_start = re.compile(r"Running TransactionalMessageCopier-\S+ node \d+ on (\S+)")
    kafka_start = re.compile(r"Attempting to start KafkaService \w+ on \S+@(\S+) with command:")
    copier_command = re.compile(r"\S+@(\S+): Running ssh command: .*? --transactional-id (copier-\d+) "
                               r".*? --input-partition (-?\d+)\b")
    copier_finish = re.compile(r"\b(copier-\d+) : Finished message copy")
    kill = re.compile(r"\S+@(\S+): Running ssh command: kill -([1-9]\d*) (\d+)\s*$")
    feature_upgrade = re.compile(r"\S+@(\S+): Running ssh command: /opt/kafka-dev/bin/kafka-features\.sh\s+"
                                 r"--bootstrap-server \S+\s+upgrade\s+(--metadata \S+|--feature transaction\.version=\d+)\s*$")
    events = []
    roles = {}
    copier_starts = {}
    copier_workers = {}
    kafka_roles = []
    kafka_node_id = None
    teardown = False
    for line in logs[0]:
        if " - runner_client - " in line and "Tearing down..." in line:
            teardown = True
        # KafkaService logs the generated properties before each process start.
        if line.startswith("process.roles="):
            kafka_roles = sorted(line.split("=", 1)[1].split(","))
        if match := re.fullmatch(r"node.id=(\d+)", line):
            kafka_node_id = int(match[1])
        for pattern, role in ((consumer_start, "consumer"), (producer_start, "producer"),
                              (kafka_start, "kafka"), (copier_start, "transactional_copier")):
            if match := pattern.search(line):
                worker = match[1]
                roles[worker] = role
                event = {"event": "start", "role": role, "worker": worker, "teardown": teardown, "log": line}
                events.append(event)
                if role == "transactional_copier":
                    copier_starts[worker] = event
                if role == "kafka":
                    event["process_roles"] = kafka_roles
                    if kafka_node_id is not None:
                        event["node_id"] = kafka_node_id
                    if install := re.search(r"/opt/kafka-(dev|\d+\.\d+\.\d+)/bin/kafka-server-start\.sh", line):
                        event["kafka_install"] = install[1]
                    kafka_roles = []
                    kafka_node_id = None
        if match := copier_command.search(line):
            worker, transactional_id, partition = match.groups()
            if worker in copier_starts:
                copier_starts[worker].update(transactional_id=transactional_id, input_partition=int(partition),
                                             use_group_metadata=bool(re.search(r"\s--use-group-metadata(?:\s|$)", line)),
                                             command_log=line)
                if re.search(r"\s--group-mode(?:\s|$)", line):
                    copier_starts[worker]["group_mode"] = True
                copier_workers[transactional_id] = worker
        for message, event in (("Executing parition reassignment...", "reassign_execute"),
                               ("Verifying partition reassignment...", "reassign_verify")):
            if message in line:
                events.append({"event": event, "role": "kafka", "teardown": teardown, "log": line})
        if match := copier_finish.search(line):
            transactional_id = match[1]
            events.append({"event": "copy_finished", "role": "transactional_copier",
                           "worker": copier_workers.get(transactional_id), "transactional_id": transactional_id,
                           "teardown": teardown, "log": line})
        if match := re.search(r"Number of (acked|consumed) records: (\d+)$", line):
            events.append({"event": "delivery_count", "role": "producer" if match[1] == "acked" else "consumer",
                           "count": int(match[2]), "teardown": teardown, "log": line})
        if match := kill.search(line):
            worker, sig, pid = match.groups()
            events.append({"event": "signal", "role": roles.get(worker, "other"), "worker": worker,
                           "signal": int(sig), "pid": int(pid), "teardown": teardown, "log": line})
        if match := feature_upgrade.search(line):
            worker, command = match.groups()
            feature, level = ("metadata.version", command.split()[1]) if command.startswith("--metadata ") else (
                "transaction.version", command.split("=", 1)[1])
            events.append({"event": "feature_upgrade", "role": "kafka", "worker": worker,
                           "feature": feature, "level": level, "teardown": teardown, "log": line})
    return events


def verified_faults(test_name, events):
    if test_name in ("smoke", "group"):
        return True
    active = [event for event in events if not event["teardown"]]
    role = "consumer" if "consumer-bounce-" in test_name or test_name.startswith("consumer-failure") else "kafka"
    expected_signal = 9 if "hard" in test_name else 15
    starts = [event for event in active if event["role"] == role and event["event"] == "start"]
    signals = [event for event in active if event["role"] == role and event["event"] == "signal"
               and event["signal"] == expected_signal]
    if is_transaction(test_name):
        return verified_transaction_faults(test_name, active)
    if test_name.startswith("reassign-"):
        bounces = 2 if TESTS[test_name][2]["bounce_brokers"] else 0
        return (len(starts) == 5 + bounces and len(signals) == bounces
                and sum(event["event"] == "reassign_execute" for event in active) == 1
                and any(event["event"] == "reassign_verify" for event in active))
    if test_name.startswith("consumer-bounce-"):
        return len(starts) == len(signals) == 18
    if test_name.startswith(("static-consumer-bounce-", "dynamic-consumer-bounce-")):
        return len(starts) == len(signals) == 13
    if test_name.startswith("static-consumer-rejoin-"):
        consumer_events = [event for event in active if event["role"] == "consumer"]
        return (len(starts) == 5 and len(signals) == 2
                and sum(event["event"] == "start" for event in consumer_events) == 6
                and sum(event["event"] == "signal" and event["signal"] == 15 for event in consumer_events) == 3)
    if test_name.startswith("static-fencing-"):
        return sum(event["event"] == "start" and event["role"] == "consumer" for event in active) == sum(consumer_lifetimes(test_name))
    if test_name == "broker-rolling-bounce":
        return len(starts) == 13 and len(signals) == 10
    if test_name.startswith("consumer-failure"):
        # The target owner stops first; the other two stop after recovery.
        return len(starts) == len(signals) == 3
    if is_replication(test_name) and TESTS[test_name][2]["failure_mode"].endswith("bounce"):
        return len(starts) == 9 and len(signals) == 5
    return len(signals) == 1


def verified_transaction_faults(test_name, active):
    params = TESTS[test_name][2]
    expected_signal = 9 if params.get("failure_mode") == "hard_bounce" else 15
    mixed = is_mixed_version_transaction(test_name)
    upgrade = is_upgrade_transaction(test_name)
    copier_events = [event for event in active if event["role"] == "transactional_copier"]
    copier_starts = [event for event in copier_events if event["event"] == "start"]
    kafka_events = [event for event in active if event["role"] == "kafka"]
    kafka_starts = [event for event in kafka_events if event["event"] == "start"]
    kafka_signals = [event for event in kafka_events if event["event"] == "signal"]
    process_roles = {}
    for event in kafka_starts:
        worker, roles = event["worker"], event.get("process_roles", [])
        if roles not in (["broker"], ["controller"], ["broker", "controller"]):
            return False
        if process_roles.setdefault(worker, roles) != roles:
            return False
    brokers = {worker for worker, roles in process_roles.items() if "broker" in roles}
    controllers = {worker for worker, roles in process_roles.items() if "controller" in roles}
    combined = params["metadata_quorum"] == "COMBINED_KRAFT"
    if len(brokers) != 3 or len(controllers) != 1 or bool(brokers & controllers) != combined:
        return False
    group_mode = is_group_mode_transaction(test_name)
    num_copiers = transaction_copier_count(test_name)
    workers = {event["worker"] for event in copier_starts}
    if (len(workers) != num_copiers or any(event.get("worker") not in workers for event in copier_events)
            or len({event["worker"] for event in active
                    if event["role"] == "consumer" and event["event"] == "start"}) != 2):
        return False
    identities = set()
    restarts = 0
    copy_intervals = []
    for worker in workers:
        stream = [event for event in copier_events if event["worker"] == worker]
        starts = [event for event in stream if event["event"] == "start"]
        partition = starts[0].get("input_partition")
        transactional_id = starts[0].get("transactional_id")
        if (transactional_id not in {f"copier-{index}" for index in range(num_copiers)}
                or transactional_id in identities):
            return False
        identities.add(transactional_id)
        if partition != (-1 if group_mode else int(transactional_id.split("-")[1])):
            return False
        if any(event.get("transactional_id") != transactional_id or event.get("input_partition") != partition
               or event.get("use_group_metadata", False) != params.get("use_group_metadata", group_mode or mixed or upgrade)
               or event.get("group_mode", False) != group_mode
               for event in starts):
            return False
        if stream[-1].get("transactional_id") != transactional_id:
            return False
        worker_restarts = len(starts) - 1
        if ([event["event"] for event in stream]
                != ["start", *(["signal", "start"] * worker_restarts), "copy_finished"]
                or not all(event["signal"] == expected_signal for event in stream if event["event"] == "signal")):
            return False
        restarts += worker_restarts
        if worker_restarts > 3:
            return False
        copy_intervals.append((active.index(stream[0]), active.index(stream[-1])))
    if upgrade:
        return not restarts and verified_upgrade_sequence(test_name, active, kafka_events, copy_intervals[0])
    # In combined KRaft the controller shares a process with one broker, so
    # bouncing all three brokers also restarts the only controller.
    bounced_brokers = brokers if params.get("bounce_target") == "brokers" else set()
    if ({event["worker"] for event in kafka_signals} != bounced_brokers
            or not all(event["signal"] == expected_signal for event in kafka_signals)):
        return False
    for worker in process_roles:
        expected = ["start", "signal", "start"] if worker in bounced_brokers else ["start"]
        if [entry["event"] for entry in kafka_events if entry["worker"] == worker] != expected:
            return False
    if mixed:
        producer_starts = [i for i, event in enumerate(active) if event["role"] == "producer" and event["event"] == "start"]
        consumer_starts = [i for i, event in enumerate(active) if event["role"] == "consumer" and event["event"] == "start"]
        start, finish = copy_intervals[0]
        return (not restarts and len(producer_starts) == 1 and len(consumer_starts) == 2
                and producer_starts[0] < start < consumer_starts[0] < consumer_starts[1] and finish < consumer_starts[1])
    if params["bounce_target"] == "clients":
        # Upstream attempts three restarts per copier, skipping finished copiers.
        return restarts >= 1
    if restarts:
        return False
    # At least one copier must be active at the first broker failure.
    first_failure = active.index(kafka_signals[0])
    return any(start < first_failure < finish for start, finish in copy_intervals)


def verified_upgrade_sequence(test_name, active, kafka_events, copy_interval):
    """Check both rolling restart rounds and the intervening feature upgrades."""
    old = TESTS[test_name][2]["from_kafka_version"]
    initial = kafka_events[:4]
    if len(initial) != 4 or any(event["event"] != "start" or event.get("kafka_install") != old for event in initial):
        return False
    by_id = {event.get("node_id"): event for event in initial}
    if set(by_id) != {1, 2, 3, 3001} or len({event["worker"] for event in initial}) != 4:
        return False
    if any(by_id[node]["process_roles"] != (["controller"] if node == 3001 else ["broker"]) for node in by_id):
        return False

    def restart(node_id):
        worker = by_id[node_id]["worker"]
        return [("signal", worker, 15), ("start", worker, node_id, "dev")]

    expected = [entry for node_id in (3001, 1, 2, 3) for entry in restart(node_id)]
    expected += [("feature_upgrade", by_id[1]["worker"], "metadata.version", "4.1-IV1"),
                 ("feature_upgrade", by_id[1]["worker"], "transaction.version", "2")]
    expected += [entry for node_id in (1, 2, 3) for entry in restart(node_id)]
    observed = []
    for event in kafka_events[4:]:
        kind, worker = event["event"], event["worker"]
        if kind == "signal":
            observed.append((kind, worker, event["signal"]))
        elif kind == "start":
            observed.append((kind, worker, event.get("node_id"), event.get("kafka_install")))
        elif kind == "feature_upgrade":
            observed.append((kind, worker, event["feature"], event["level"]))
        else:
            return False
    if observed != expected:
        return False

    producer_starts = [i for i, event in enumerate(active) if event["role"] == "producer" and event["event"] == "start"]
    consumers = [i for i, event in enumerate(active) if event["role"] == "consumer" and event["event"] == "start"]
    start, finish = copy_interval
    first_stop = active.index(kafka_events[4])
    last_start = active.index(kafka_events[-1])
    if (len(producer_starts) != 1 or len(consumers) != 2
            or not active.index(initial[-1]) < producer_starts[0] < start < consumers[0] < first_stop < finish
            or not max(finish, last_start) < consumers[1]):
        return False
    concurrent = active[consumers[0]]["worker"]
    stops = [i for i, event in enumerate(active) if event["role"] == "consumer" and event["event"] == "signal"
             and event["worker"] == concurrent and event["signal"] == 15]
    return len(stops) == 1 and max(finish, last_start) < stops[0] < consumers[1]


def verified_console_delivery(test_name, evidence, events):
    if not test_name.startswith("reassign-"):
        return True
    counts = {event["role"]: event["count"] for event in events if event["event"] == "delivery_count"}
    if not counts.get("producer") or not counts.get("consumer"):
        return False
    if "producer" in evidence:
        main_acked = sum(worker["records_acked"] for worker in evidence["producer"]["workers"].values() if not worker["seed"])
        if main_acked != counts["producer"]:
            return False
    if "consumer" in evidence and evidence["consumer"]["records_consumed"] != counts["consumer"]:
        return False
    return True


def read_transaction_delivery(directory):
    """Count the actual numeric output of both upstream console processes."""
    counts = {}
    for file, stream in evidence_files(directory, "console_consumer.stdout"):
        count = 0
        for line in stream:
            try:
                int(line.strip())
            except ValueError:
                continue
            count += 1
        worker = file.parent.name
        if worker in counts:
            raise ValueError(f"multiple console output files for {worker}")
        counts[worker] = count
    return counts


def read_group_mode_delivery(directory):
    """Count records by partition as printed by the upstream console formatter."""
    delivery = {}
    pattern = re.compile(r"Partition:(\d+)\t-?\d+")
    for file, stream in evidence_files(directory, "console_consumer.stdout"):
        worker = file.parent.name
        if worker in delivery:
            raise ValueError(f"multiple console output files for {worker}")
        delivery[worker] = dict(Counter(match[1] for line in stream if (match := pattern.fullmatch(line.rstrip("\r\n")))))
    return delivery


def verified_group_mode_delivery(test_name, delivery, evidence, events):
    partitions, total = transaction_workload(test_name)
    workers = {event["worker"] for event in events if event["role"] == "consumer"
               and event["event"] == "start" and not event["teardown"]}
    if len(workers) != 2 or workers != delivery.keys():
        return False
    counts = list(delivery.values())
    if (counts[0] != counts[1] or sum(counts[0].values()) != total
            or not counts[0].keys() <= {str(partition) for partition in range(partitions)}):
        return False
    if "producer" in evidence:
        producer = evidence["producer"]
        return not producer["send_errors"] and producer["records_acked_by_partition"] == counts[0]
    return True


def read_mixed_version_evidence(directory):
    versions = {}
    version_line = re.compile(r"Kafka version: (\d+\.\d+\.\d+) \(org\.apache\.kafka\.common\.utils\.AppInfoParser\)")
    for file, stream in evidence_files(directory, "server-start-stdout-stderr.log"):
        observed = {match[1] for line in stream if (match := version_line.search(line))}
        versions[file.parent.name] = sorted(observed)
    coordinators = {}
    coordinator_line = re.compile(r"Discovered transaction coordinator ([^:\s]+):\d+ \(id: (\d+)\b")
    for file, stream in evidence_files(directory, "transactional_message_copier.log"):
        observed = {(match[1], int(match[2])) for line in stream if (match := coordinator_line.search(line))}
        coordinators[file.parent.name] = [{"worker": worker, "node_id": node_id} for worker, node_id in sorted(observed)]
    topic_file = directory / "mixed-version-topics.json"
    topics = json.loads(topic_file.read_text()) if topic_file.exists() else {}
    return {"broker_versions": versions, "topic_snapshot": topics, "transaction_coordinators": coordinators}


def verified_mixed_version_evidence(test_name, topology, events, delivery, evidence):
    old = TESTS[test_name][2]["old_kafka_version"]
    active = [event for event in events if not event["teardown"]]
    starts = [event for event in active if event["role"] == "kafka" and event["event"] == "start"]
    versions = topology["broker_versions"]
    if len(starts) != 4 or {event["worker"] for event in starts} != versions.keys():
        return False
    brokers = {}
    for event in starts:
        node_id = event.get("node_id")
        if event.get("process_roles") == ["broker"]:
            if node_id in brokers or node_id not in (1, 2, 3):
                return False
            brokers[node_id] = event["worker"]
        elif event.get("process_roles") != ["controller"]:
            return False
        current = event.get("process_roles") == ["broker"] and node_id == 1
        if (event.get("kafka_install") != ("dev" if current else old)
                or versions[event["worker"]] != (["4.1.1"] if current else [old])):
            return False
    if set(brokers) != {1, 2, 3}:
        return False

    snapshot = topology["topic_snapshot"]
    expected = {"input-topic": (1, [1, 2, 3]), "output-topic": (1, [1, 2, 3]),
                "__transaction_state": (50, [3, 2, 1])}
    descriptions = snapshot.get("descriptions", {})
    if snapshot.get("error") or descriptions.keys() != expected.keys():
        return False
    partition_line = re.compile(r"Topic:\s+(\S+)\s+Partition:\s+(\d+)\s+Leader:\s+(\d+)\s+Replicas:\s+([\d,]+)\s+Isr:\s+([\d,]+)")
    for topic, (count, replicas) in expected.items():
        partitions = {}
        for line in descriptions[topic].splitlines():
            if match := partition_line.search(line):
                observed_topic, part, leader, assigned, isr = match.groups()
                partition = int(part)
                if (observed_topic != topic or partition in partitions or int(leader) != replicas[0]
                        or list(map(int, assigned.split(","))) != replicas or set(map(int, isr.split(","))) != set(replicas)):
                    return False
                partitions[partition] = True
        if set(partitions) != set(range(count)):
            return False

    copiers = {event["worker"] for event in active if event["role"] == "transactional_copier" and event["event"] == "start"}
    coordinators = topology["transaction_coordinators"]
    consumers = {event["worker"] for event in active if event["role"] == "consumer" and event["event"] == "start"}
    return (len(copiers) == 1 and copiers == coordinators.keys()
            and all(entries == [{"worker": brokers[3], "node_id": 3}] for entries in coordinators.values())
            and len(consumers) == 2 and consumers == delivery.keys()
            and ("producer" not in evidence or not evidence["producer"]["send_errors"]))


def read_upgrade_evidence(directory):
    """Associate the actual Kafka version with each completed server startup."""
    version_line = re.compile(r"Kafka version: (\d+\.\d+\.\d+) \(org\.apache\.kafka\.common\.utils\.AppInfoParser\)")
    started_line = re.compile(r"\[KafkaRaftServer nodeId=(\d+)\] Kafka Server started \(kafka\.server\.KafkaRaftServer\)")
    servers = {}
    for file, stream in evidence_files(directory, "server-start-stdout-stderr.log"):
        if file.parent.name in servers:
            raise ValueError(f"multiple Kafka startup logs for {file.parent.name}")
        starts = servers.setdefault(file.parent.name, [])
        version = None
        for line in stream:
            if match := version_line.search(line):
                version = match[1]
            if match := started_line.search(line):
                starts.append({"node_id": int(match[1]), "version": version})
                version = None
    snapshot = directory / "upgrade-features.json"
    features = json.loads(snapshot.read_text()) if snapshot.exists() else {}
    return {"server_startups": servers, "feature_snapshot": features}


def verified_upgrade_evidence(test_name, upgrade, events, delivery, evidence):
    old = TESTS[test_name][2]["from_kafka_version"]
    active = [event for event in events if not event["teardown"]]
    expected = {}
    for event in active:
        if event["role"] == "kafka" and event["event"] == "start":
            version = {old: old, "dev": "4.1.1"}.get(event.get("kafka_install"))
            if version is None:
                return False
            expected.setdefault(event["worker"], []).append({"node_id": event.get("node_id"), "version": version})
    if len(expected) != 4 or upgrade["server_startups"] != expected:
        return False
    consumers = [event["worker"] for event in active if event["role"] == "consumer" and event["event"] == "start"]
    snapshot = upgrade["feature_snapshot"]
    if (len(consumers) != 2 or set(consumers) != delivery.keys() or snapshot.get("error")
            or snapshot.get("worker") != consumers[1]):
        return False
    features = re.findall(r"^Feature:\s+(\S+)[^\n]*?\bFinalizedVersionLevel:\s+(\S+)",
                          snapshot.get("description", ""), re.MULTILINE)
    return (len(dict(features)) == len(features)
            and dict(features).get("metadata.version") == "4.1-IV1"
            and dict(features).get("transaction.version") == "2"
            and ("producer" not in evidence or not evidence["producer"]["send_errors"]))


def read_transaction_outcomes(directory):
    outcomes = {"committed": 0, "aborted": 0}
    pattern = re.compile(r"Received transactional response EndTxnResponseData\([^)]*errorCode=0,.*?\).*?for request EndTxnRequestData\([^)]*committed=(true|false)\)")
    for _, stream in evidence_files(directory, "transactional_message_copier.log"):
        for line in stream:
            if match := pattern.search(line):
                outcomes["committed" if match[1] == "true" else "aborted"] += 1
    return outcomes


def read_java_transaction_protocols(directory):
    """Record the transaction protocol actually used to stage offsets by each Java copier."""
    protocols = {}
    pattern = re.compile(r"Begin adding offsets .* to transaction( with transaction protocol V2)? "
                         r"\(org\.apache\.kafka\.clients\.producer\.internals\.TransactionManager\)")
    for file, stream in evidence_files(directory, "transactional_message_copier.log"):
        counts = protocols.setdefault(file.parent.name, {"v1": 0, "v2": 0})
        for line in stream:
            if match := pattern.search(line):
                counts["v2" if match[1] else "v1"] += 1
    return protocols


def verified_java_transaction_protocol(test_name, protocols, events):
    workers = {event["worker"] for event in events if event["role"] == "transactional_copier"
               and event["event"] == "start" and not event["teardown"]}
    if is_upgrade_transaction(test_name):
        if len(workers) != 1 or workers != protocols.keys():
            return False
        # Copying begins on the old transaction protocol. It can finish during
        # the binary roll, before transaction.version is raised to 2.
        active = [event for event in events if not event["teardown"]]
        upgrades = [i for i, event in enumerate(active) if event["event"] == "feature_upgrade"
                    and event["feature"] == "transaction.version"]
        finishes = [i for i, event in enumerate(active) if event["event"] == "copy_finished"]
        counts = next(iter(protocols.values()))
        return (counts["v1"] > 0 and len(upgrades) == len(finishes) == 1
                and (counts["v2"] == 0 or upgrades[0] < finishes[0]))
    expected, other = ("v2", "v1") if TESTS[test_name][2].get("use_transactions_v2") else ("v1", "v2")
    return (len(workers) == transaction_copier_count(test_name) and workers == protocols.keys()
            and all(counts[expected] > 0 and counts[other] == 0 for counts in protocols.values()))


def read_java_group_mode_membership(directory):
    """Capture real group generations and member IDs used in transactional offset staging."""
    pattern = re.compile(r"Begin adding offsets .* for consumer group GroupMetadata\(groupId = ([^,]+), "
                         r"generationId = (-?\d+), memberId = ([^,]*), groupInstanceId = [^)]*\) to transaction")
    synced_group = re.compile(r"Successfully synced group in generation Generation\{generationId=(\d+), "
                              r"memberId='([^']+)', protocol='[^']+'\}")
    membership = {}
    for file, stream in evidence_files(directory, "transactional_message_copier.log"):
        worker = file.parent.name
        if worker in membership:
            raise ValueError(f"multiple copier logs for {worker}")
        counts = Counter()
        synced = set()
        for line in stream:
            if match := pattern.search(line):
                counts[(match[1], int(match[2]), match[3])] += 1
            if match := synced_group.search(line):
                synced.add((int(match[1]), match[2]))
        membership[worker] = {
            "offset_staging": [{"group_id": group, "generation_id": generation, "member_id": member, "count": count}
                               for (group, generation, member), count in sorted(counts.items())],
            "synced": [{"generation_id": generation, "member_id": member} for generation, member in sorted(synced)],
        }
    return membership


def verified_java_group_mode_membership(test_name, membership, protocols, events):
    workers = {event["worker"] for event in events if event["role"] == "transactional_copier"
               and event["event"] == "start" and not event["teardown"]}
    if len(workers) != transaction_copier_count(test_name) or workers != membership.keys() or workers != protocols.keys():
        return False
    members = set()
    restarted = {event["worker"] for event in events if event["role"] == "transactional_copier"
                 and event["event"] == "signal" and not event["teardown"]}
    rejoined = False
    for worker, data in membership.items():
        entries = data["offset_staging"]
        synced = {(entry["generation_id"], entry["member_id"]) for entry in data["synced"]}
        if (not entries or sum(entry["count"] for entry in entries) != protocols[worker]["v1"]
                or any(entry["group_id"] != "grouped-transactions-test-consumer-group"
                       or entry["generation_id"] <= 0 or not entry["member_id"]
                       or (entry["generation_id"], entry["member_id"]) not in synced for entry in entries)):
            return False
        worker_members = {member for _, member in synced}
        if members & worker_members:
            return False
        members.update(worker_members)
        if worker in restarted and len(worker_members) > 1:
            rejoined = True
    return not restarted or rejoined


def read_java_consumer_group_protocols(directory):
    """Record effective Java console configs and completed KIP-848 assignments."""
    consumers = {}
    config_property = re.compile(r"\s*(group\.id|group\.protocol|isolation\.level)\s+=\s+(\S+)\s*$")
    stable_member = re.compile(r"Member \S+ with epoch ([1-9]\d*) transitioned from \S+ to STABLE\. "
                               r"\(org\.apache\.kafka\.clients\.consumer\.internals\.ConsumerMembershipManager\)")
    for file, stream in evidence_files(directory, "console_consumer.log"):
        worker = file.parent.name
        if worker in consumers:
            raise ValueError(f"multiple console consumer logs for {worker}")
        config = {key: set() for key in ("group.id", "group.protocol", "isolation.level")}
        epochs = []
        for line in stream:
            if match := config_property.fullmatch(line):
                config[match[1]].add(match[2])
            if match := stable_member.search(line):
                epochs.append(int(match[1]))
        consumers[worker] = {"config": {key: sorted(values) for key, values in config.items()},
                             "stable_member_epochs": epochs}
    return consumers


def verified_java_consumer_group_protocols(consumers, events, delivery):
    workers = [event["worker"] for event in events if event["role"] == "consumer"
               and event["event"] == "start" and not event["teardown"]]
    if (len(workers) != 2 or len(set(workers)) != 2 or set(workers) != consumers.keys()
            or consumers.keys() != delivery.keys()):
        return False
    for worker, group_id in zip(workers, ("concurrent_consumer", "verifying_consumer")):
        evidence = consumers[worker]
        if (evidence["config"] != {"group.id": [group_id], "group.protocol": ["consumer"],
                                   "isolation.level": ["read_committed"]}
                or not evidence["stable_member_epochs"]
                or not all(epoch > 0 for epoch in evidence["stable_member_epochs"])):
            return False
    return True


def verified_transaction_delivery(test_name, evidence, counts):
    _, total = transaction_workload(test_name)
    if len(counts) != 2 or any(count != total for count in counts.values()):
        return False
    if "producer" in evidence and evidence["producer"]["records_acked"] != total:
        return False
    if "consumer" in evidence:
        return counts == {worker.removesuffix(".consumer.events.jsonl"): data["records_consumed"]
                          for worker, data in evidence["consumer"]["workers"].items()}
    return True


def verified_transactional_copier(test_name, evidence, events):
    """Reconcile each partition's transaction evidence across copier lifetimes."""
    num_partitions, total = transaction_workload(test_name)
    if len(evidence["workers"]) != num_partitions or not all(evidence["transaction_outcomes"].values()):
        return False
    partitions = {}
    for filename, data in evidence["workers"].items():
        worker = filename.removesuffix(".transactional_copier.events.jsonl")
        result = verify_copier_worker(worker, data, events, num_partitions, total)
        if result is None:
            return False
        partition, target = result
        if partition in partitions:
            return False
        partitions[partition] = target
    return sum(partitions.values()) == total and evidence["started"] == sum(
        data["started"] for data in evidence["workers"].values())


def verify_copier_worker(worker, data, events, num_partitions, total):
    faults = [event for event in events if event["role"] == "transactional_copier"
              and not event["teardown"] and event.get("worker") == worker]
    signals = [event for event in faults if event["event"] == "signal"]
    if sum(event["event"] == "start" for event in faults) != len(signals) + 1:
        return None
    lifetimes = []
    for event in data["events"]:
        if event["name"] == "startup_complete":
            lifetimes.append([])
        if not lifetimes:
            return None
        lifetimes[-1].append(event)
    if len(lifetimes) != data["started"] or len(lifetimes) != len(signals) + 1:
        return None
    partition = lifetimes[0][0].get("input_partition")
    target = lifetimes[0][0].get("end_offset")
    if partition not in range(num_partitions) or not isinstance(target, int) or not 0 < target <= total:
        return None
    if any(event.get("transactional_id") != f"copier-{partition}" or event.get("input_partition") != partition
           for event in faults if event["event"] == "start"):
        return None
    offset, possible_offset = 0, None
    for i, lifetime in enumerate(lifetimes):
        startup = lifetime[0]
        if any(startup.get(key) != value for key, value in {
            "client": "aiokafka", "role": "transactional_copier",
            "transactional_id": f"copier-{partition}", "group_id": "transactions-test-consumer-group",
            "input_topic": "input-topic", "output_topic": "output-topic", "input_partition": partition,
            "isolation_level": "read_committed", "auto_commit": False, "end_offset": target,
        }.items()):
            return None
        start = startup.get("start_offset")
        # A SIGKILL can land after EndTxn succeeds and before its event is
        # written. Only an initiated commit may account for that gap.
        if start != offset and (possible_offset is None or start != possible_offset):
            return None
        signal = signals[i] if i < len(signals) else None
        if signal is not None and startup.get("pid") != signal["pid"]:
            return None
        result = verify_copier_lifetime(lifetime[1:], start, signal, target)
        if result is None:
            return None
        offset, possible_offset = result
    return (partition, target) if offset == target and possible_offset is None else None


def verify_copier_lifetime(events, start, signal, target):
    offset, staged = start, None
    committing = False
    for i, event in enumerate(events):
        name = event["name"]
        if name == "committed_offset_verified":
            if staged is not None or offset != target or event.get("offset") != offset:
                return None
            # The broker readback must immediately precede final shutdown,
            # unless the process is killed before emitting that event.
            if signal is not None and signal["signal"] == 9 and i == len(events) - 1:
                continue
            if i != len(events) - 2 or events[-1]["name"] != "shutdown_complete":
                return None
            continue
        if name == "shutdown_complete":
            if (i != len(events) - 1 or staged is not None
                    or event.get("remaining") != target - offset or event.get("consumed") != offset - start):
                return None
            if signal is None:
                if offset != target or i == 0 or events[i - 1]["name"] != "committed_offset_verified":
                    return None
            elif signal["signal"] != 15 or offset == target:
                return None
            return offset, None
        if name == "transaction_aborted" and event.get("rewound_offset") != offset:
            return None
        count, next_offset = event.get("count", 0), event.get("offset")
        if not 0 < count <= 750 or next_offset != offset + count or next_offset > target:
            return None
        if name == "transaction_offsets_staged":
            if staged is not None:
                return None
            staged = next_offset
        elif name == "transaction_commit_started":
            if staged != next_offset or committing:
                return None
            committing = True
        elif name == "transaction_aborted" and event.get("reason") == "error":
            if staged is not None:
                return None
        elif name in ("transaction_aborted", "transaction_committed"):
            if staged != next_offset or committing != (name == "transaction_committed"):
                return None
            staged = None
            committing = False
            if name == "transaction_committed":
                offset = next_offset
        else:
            return None
    if signal is not None and signal["signal"] == 9:
        return offset, staged if committing else None
    return None


def peak_memory_mib(directory):
    samples = directory / "resources.jsonl"
    if not samples.exists():
        return None
    factors = {"B": 1 / 1024**2, "KiB": 1 / 1024, "MiB": 1, "GiB": 1024, "TiB": 1024**2}
    peak = 0.0
    for line in samples.read_text().splitlines():
        sample_total = 0.0
        for container in json.loads(line)["containers"]:
            usage = container["MemUsage"].split(" / ")[0]
            for unit, factor in reversed(factors.items()):
                if usage.endswith(unit):
                    sample_total += float(usage[:-len(unit)]) * factor
                    break
        peak = max(peak, sample_total)
    return round(peak, 1) if peak else None


def max_resource_sample_gap_seconds(directory):
    samples = directory / "resources.jsonl"
    if not samples.exists():
        return None
    times = [dt.datetime.fromisoformat(json.loads(line)["timestamp"]) for line in samples.read_text().splitlines()]
    return round(max(((later - earlier).total_seconds() for earlier, later in zip(times, times[1:])), default=0), 2)


def run_case(docker, image, suite, test_name, producer, consumer, result_root, timeout,
             aiokafka_session_timeout_ms=None, transactional_copier="java"):
    if consumer == "aiokafka" and not supports_aiokafka_consumer(test_name):
        raise ValueError(f"{test_name} requires Java consumers for the KIP-848 group protocol")
    if transactional_copier == "aiokafka" and not supports_aiokafka_copier(test_name):
        raise ValueError(f"{test_name} does not support the aiokafka transactional copier")
    test_path, node_count, parameters = TESTS[test_name]
    case_name = f"{test_name}-{producer}-{consumer}" if producer else f"{test_name}-{consumer}"
    if is_transaction(test_name) and transactional_copier == "aiokafka":
        case_name += "-copier-aiokafka"
    directory = result_root / case_name
    directory.mkdir()
    group_mode = is_group_mode_transaction(test_name)
    mixed_version = is_mixed_version_transaction(test_name)
    upgrade = is_upgrade_transaction(test_name)
    source_mount = []
    upstream_test_patch = None
    if group_mode:
        patched, upstream_test_patch = prepare_group_mode_source(suite, directory)
        source_mount = ["--mount", f"type=bind,src={patched},dst=/suite/tests/kafkatest/tests/{GROUP_MODE_TRANSACTION_FILE},readonly"]
    prefix = f"aiokafka-kafkatest-{uuid.uuid4().hex[:10]}"
    network = prefix
    workers = [f"{prefix}-worker-{number:02d}" for number in range(1, node_count + 1)]
    driver = f"{prefix}-driver"
    created = []
    network_created = False
    started = time.monotonic()
    status, returncode = "infrastructure_error", None
    cluster_file(directory / "cluster.json", workers)
    globals_config = {}
    if producer == "aiokafka":
        globals_config["VerifiableProducer"] = CLIENT_GLOBALS["VerifiableProducer"]
    if consumer == "aiokafka" and not is_console(test_name):
        globals_config["VerifiableConsumer"] = CLIENT_GLOBALS["VerifiableConsumer"].copy()
        if aiokafka_session_timeout_ms is not None:
            globals_config["VerifiableConsumer"]["exec_cmd"] += f" --session-timeout {aiokafka_session_timeout_ms}"
    command = ["ducktape", "--cluster-file", "/results/cluster.json",
               "--results-root", "/results/ducktape", "--globals", json.dumps(globals_config),
               "--parameters", json.dumps(parameters),
               f"/suite/tests/kafkatest/tests/{test_path}"]
    write_json(directory / "command.json", command)
    print(f"Running {case_name} ({node_count} workers); {directory}", flush=True)
    try:
        docker.checked("network", "create", network, stdout=subprocess.DEVNULL)
        network_created = True
        for worker in workers:
            docker.checked("run", "-d", "--init", "--network", network, "--hostname", worker,
                           "--name", worker, "--memory", "1200m", "--memory-swap", "1200m",
                           "--mount", f"type=bind,src={ROOT / 'adapters'},dst=/adapters,readonly",
                           image, stdout=subprocess.DEVNULL)
            created.append(worker)

        console_bridge = []
        if is_transaction(test_name) or (is_console(test_name) and consumer == "aiokafka"):
            console_bridge = ["--env", "PYTHONPATH=/suite/tests:/adapters/console_bridge",
                              "--env", f"AIOKAFKA_CONSOLE_CLIENT={consumer}",
                              "--env", f"AIOKAFKA_TRANSACTIONAL_COPIER={transactional_copier}",
                              "--env", "KAFKATEST_FIX_ISOLATED_TRANSACTION_VERSION=1"]
        if mixed_version:
            console_bridge += ["--env", "KAFKATEST_OBSERVE_MIXED_VERSION_TOPICS=1"]
        if upgrade:
            console_bridge += ["--env", "KAFKATEST_OBSERVE_UPGRADE_FEATURES=1"]
        docker.checked("run", "-d", "--init", "--network", network, "--name", driver, *console_bridge,
                       "--mount", f"type=bind,src={ROOT / 'adapters'},dst=/adapters,readonly",
                       "--memory", "800m", "--memory-swap", "800m",
                       "--mount", f"type=bind,src={suite},dst=/suite,readonly",
                       *source_mount,
                       "--mount", f"type=bind,src={directory},dst=/results",
                       image, "sleep", "infinity", stdout=subprocess.DEVNULL)
        created.append(driver)
        # Do not begin the scenario until the isolated SSH workers are usable.
        for worker in workers:
            for attempt in range(20):
                ssh = docker.run("exec", driver, "ssh", "-i", "/home/ducker/.ssh/id_rsa", "-o", "BatchMode=yes",
                                 "-o", "StrictHostKeyChecking=no", "-o", "ConnectTimeout=2",
                                 f"ducker@{worker}", "true", capture_output=True)
                if ssh.returncode == 0:
                    break
                time.sleep(1)
            else:
                raise RuntimeError(f"SSH unavailable on {worker}: {ssh.stderr.strip()}")

        with (directory / "console.log").open("w") as log, (directory / "resources.jsonl").open("w") as resources:
            process = subprocess.Popen(["docker", "exec", driver, *command], env=docker.env,
                                       stdout=log, stderr=subprocess.STDOUT, text=True)
            deadline = time.monotonic() + timeout
            while process.poll() is None:
                sample = docker.run("stats", "--no-stream", "--format", "{{json .}}", *created, capture_output=True)
                if sample.returncode == 0:
                    resources.write(json.dumps({"timestamp": dt.datetime.now(dt.timezone.utc).isoformat(),
                                                "containers": [json.loads(line) for line in sample.stdout.splitlines()]}) + "\n")
                    resources.flush()
                if time.monotonic() >= deadline:
                    process.terminate()
                    try:
                        process.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()
                    status = "timeout"
                    break
                time.sleep(2)
            else:
                returncode = process.returncode
                status = "passed" if returncode == 0 else "ducktape_failed"
    except (subprocess.SubprocessError, RuntimeError) as exc:
        (directory / "infrastructure-error.txt").write_text(f"{exc}\n")
        print(f"Infrastructure error: {exc}", flush=True)
    finally:
        try:
            collect_worker_logs(docker, [worker for worker in workers if worker in created], directory,
                                console=is_console(test_name),
                                copier=is_transaction(test_name) and transactional_copier == "aiokafka")
        except (OSError, subprocess.SubprocessError) as exc:
            (directory / "log-collection-error.txt").write_text(f"{exc}\n")
        cleanup_errors = []
        cleanup_commands = [("rm", "-f", name) for name in reversed(created)]
        if network_created:
            cleanup_commands.append(("network", "rm", network))
        for cleanup_command in cleanup_commands:
            try:
                docker.checked(*cleanup_command, capture_output=True, timeout=15)
            except (OSError, subprocess.SubprocessError) as exc:
                cleanup_errors.append(str(exc))
        upstream, evidence, fault_evidence = None, {}, []
        transaction_delivery = {}
        transaction_outcomes = {}
        transaction_protocols = {}
        java_consumer_group_protocols = {}
        group_mode_delivery = {}
        java_group_mode_membership = {}
        mixed_version_evidence = {}
        upgrade_evidence = {}
        try:
            upstream = read_upstream_result(directory, test_path, parameters)
            fault_evidence = read_fault_evidence(directory)
            if is_transaction(test_name):
                if group_mode:
                    group_mode_delivery = read_group_mode_delivery(directory)
                    transaction_delivery = {worker: sum(counts.values()) for worker, counts in group_mode_delivery.items()}
                    java_group_mode_membership = read_java_group_mode_membership(directory)
                else:
                    transaction_delivery = read_transaction_delivery(directory)
                if mixed_version:
                    mixed_version_evidence = read_mixed_version_evidence(directory)
                if upgrade:
                    upgrade_evidence = read_upgrade_evidence(directory)
                if parameters.get("group_protocol") == "consumer":
                    java_consumer_group_protocols = read_java_consumer_group_protocols(directory)
                if transactional_copier == "aiokafka":
                    evidence["transactional_copier"] = read_adapter_evidence(directory, "transactional_copier")
                    transaction_outcomes = evidence["transactional_copier"]["transaction_outcomes"]
                else:
                    transaction_outcomes = read_transaction_outcomes(directory)
                    transaction_protocols = read_java_transaction_protocols(directory)
            for role, client in (("producer", producer), ("consumer", consumer)):
                if client == "aiokafka":
                    evidence[role] = read_adapter_evidence(directory, role)
        except (OSError, ValueError, KeyError, RuntimeError, tarfile.TarError) as exc:
            (directory / "evidence-error.txt").write_text(f"{exc}\n")
            if status == "passed":
                status = "inconclusive"
        if status == "passed":
            if upstream is None or upstream["status"] != "PASS":
                status = "inconclusive"
            elif (is_transaction(test_name) and parameters.get("group_protocol") == "consumer"
                  and not verified_java_consumer_group_protocols(java_consumer_group_protocols, fault_evidence,
                                                                transaction_delivery)):
                status = "inconclusive"
            elif group_mode and not (verified_group_mode_delivery(test_name, group_mode_delivery, evidence, fault_evidence)
                                     and verified_java_group_mode_membership(test_name, java_group_mode_membership,
                                                                            transaction_protocols, fault_evidence)):
                status = "inconclusive"
            elif mixed_version and not verified_mixed_version_evidence(test_name, mixed_version_evidence, fault_evidence,
                                                                      transaction_delivery, evidence):
                status = "inconclusive"
            elif upgrade and not verified_upgrade_evidence(test_name, upgrade_evidence, fault_evidence,
                                                          transaction_delivery, evidence):
                status = "inconclusive"
            elif not (verified_participation(test_name, evidence) and verified_faults(test_name, fault_evidence)
                      and verified_console_delivery(test_name, evidence, fault_evidence)
                      and (not is_transaction(test_name) or (verified_transaction_delivery(test_name, evidence, transaction_delivery)
                                                           and all(transaction_outcomes.values())
                                                           and (verified_java_transaction_protocol(test_name, transaction_protocols, fault_evidence)
                                                                if transactional_copier == "java" else verified_transactional_copier(
                                                                    test_name, evidence["transactional_copier"], fault_evidence))))):
                status = "inconclusive"
        elif status == "ducktape_failed" and upstream is None:
            status = "infrastructure_error"
        result = {"test": test_name, "client": consumer, "producer": producer, "consumer": consumer, "status": status,
                  "aiokafka_session_timeout_ms": aiokafka_session_timeout_ms if consumer == "aiokafka" else None,
                  "timeout_seconds": timeout,
                  "ducktape_exit_code": returncode, "duration_seconds": round(time.monotonic() - started, 2),
                  "upstream": upstream, "adapter_evidence": evidence,
                  "fault_evidence": fault_evidence,
                  "peak_sampled_container_memory_mib": peak_memory_mib(directory),
                  "max_resource_sample_gap_seconds": max_resource_sample_gap_seconds(directory),
                  "cleanup_errors": cleanup_errors}
        if is_transaction(test_name):
            result["transaction_delivery"] = transaction_delivery
            result["transaction_outcomes"] = transaction_outcomes
            result["transactional_copier"] = transactional_copier
            if parameters.get("group_protocol") == "consumer":
                result["java_consumer_group_protocols"] = java_consumer_group_protocols
            if transactional_copier == "java":
                result["java_transaction_protocols"] = transaction_protocols
            if group_mode:
                result["upstream_test_patch"] = upstream_test_patch
                result["group_mode_partition_delivery"] = group_mode_delivery
                result["java_group_mode_membership"] = java_group_mode_membership
            if mixed_version:
                result["mixed_version_evidence"] = mixed_version_evidence
            if upgrade:
                result["upgrade_evidence"] = upgrade_evidence
        write_json(directory / "result.json", result)
        try:
            result["artifact_archive"] = archive_case(directory)
        except (OSError, RuntimeError, subprocess.SubprocessError, tarfile.TarError) as exc:
            result["artifact_archive"] = f"error: {exc}"
            if result["status"] == "passed":
                result["status"] = "inconclusive"
        write_json(directory / "result.json", result)
        print(json.dumps({key: value for key, value in result.items() if key != "fault_evidence"}), flush=True)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--aiokafka-source", type=Path, required=True)
    parser.add_argument("--aiokafka-ref", default="HEAD")
    parser.add_argument("--suite-dir", type=Path, default=WORK / "kafka-4.1.1")
    parser.add_argument("--suite-ref", default=SUITE_REF)
    parser.add_argument("--broker-image", default=BROKER_IMAGE)
    parser.add_argument("--test", choices=[*TESTS, "all"], action="append",
                        help="repeat to run selected profiles; default: all")
    parser.add_argument("--consumer", "--client", choices=["java", "aiokafka", "both"], default="both",
                        help="both selects aiokafka wherever supported; default: both")
    parser.add_argument("--producer", choices=["java", "aiokafka", "both"],
                        help="default: both for replication/reassignment, Java for group; smoke uses no producer")
    parser.add_argument("--transactional-copier", choices=["java", "aiokafka", "both"], default="java",
                        help="transaction profiles only; both selects aiokafka where supported; default: java")
    parser.add_argument("--aiokafka-session-timeout-ms", type=int,
                        help="diagnostic session timeout for aiokafka VerifiableConsumer; upstream explicit settings take precedence")
    parser.add_argument("--timeout", type=int, help="per-case timeout in seconds (default: 1200 for transaction upgrades, 600 otherwise)")
    args = parser.parse_args()
    if not shutil.which("zstd"):
        parser.error("zstd is required to archive test artifacts")
    if args.timeout is not None and args.timeout <= 0:
        parser.error("--timeout must be positive")
    tests = TESTS if not args.test or "all" in args.test else dict.fromkeys(args.test)
    if args.transactional_copier != "java" and not any(is_transaction(test) for test in tests):
        parser.error("--transactional-copier requires a transaction profile")
    try:
        copiers_by_test = {test: copier_choices(test, args.transactional_copier) for test in tests}
        consumers_by_test = {test: consumer_choices(test, args.consumer) for test in tests}
    except ValueError as exc:
        parser.error(str(exc))
    if args.aiokafka_session_timeout_ms is not None:
        if args.aiokafka_session_timeout_ms <= 0:
            parser.error("--aiokafka-session-timeout-ms must be positive")
        if args.consumer == "java" or any(is_console(test) for test in tests):
            parser.error("--aiokafka-session-timeout-ms requires aiokafka VerifiableConsumer profiles")
    WORK.mkdir(exist_ok=True)
    suite = args.suite_dir.resolve()
    suite_ref = prepare_suite(suite, args.suite_ref)
    if any(is_group_mode_transaction(test) for test in tests):
        corrected_group_mode_source(group_mode_source(suite))
    client_ref = revision(args.aiokafka_source.resolve(), args.aiokafka_ref)
    result_root = ROOT / "results" / (dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ-") + uuid.uuid4().hex[:6])
    result_root.mkdir(parents=True)
    docker = Docker()
    image = build_image(docker, args, client_ref, result_root)
    inputs = {
        "kafka_suite_revision": suite_ref, "kafka_broker_image": args.broker_image,
        "aiokafka_revision": client_ref, "worker_image_id": docker.output("image", "inspect", "--format", "{{.Id}}", image),
        "aiokafka_session_timeout_ms": args.aiokafka_session_timeout_ms,
        "transactional_copier": args.transactional_copier,
        "runner_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "artifact_archive_sha256": hashlib.sha256((ROOT / "artifact_archive.py").read_bytes()).hexdigest(),
        "historical_kafka_sha256": hashlib.sha256((ROOT / "historical_kafka.py").read_bytes()).hexdigest(),
        "historical_dockerfile_sha256": hashlib.sha256((ROOT / "docker/Historical.Dockerfile").read_bytes()).hexdigest(),
        "historical_distributions": {},
        "adapter_sha256": {str(file.relative_to(ROOT / "adapters")): hashlib.sha256(file.read_bytes()).hexdigest()
                           for file in sorted((ROOT / "adapters").rglob("*.py"))},
        "docker_info": docker.output("info", "--format", "{{json .MemTotal}} {{json .NCPU}} {{json .Architecture}}"),
    }
    write_json(result_root / "inputs.json", inputs)
    summary = []
    historical_images = {}
    for test in tests:
        case_image = image
        timeout = args.timeout if args.timeout is not None else (1200 if is_upgrade_transaction(test) else 600)
        if is_mixed_version_transaction(test) or is_upgrade_transaction(test):
            params = TESTS[test][2]
            version = params.get("old_kafka_version") or params["from_kafka_version"]
            if version not in historical_images:
                historical_images[version], inputs["historical_distributions"][version] = build_historical_image(
                    docker, image, WORK / "historical-kafka", version, ROOT / "docker/Historical.Dockerfile", result_root)
                write_json(result_root / "inputs.json", inputs)
            case_image = historical_images[version]
        producer_selection = args.producer or ("both" if is_replication(test) or is_console(test) else "java")
        producers = ["java", "aiokafka"] if producer_selection == "both" else [producer_selection]
        if TEST_CLIENT_COUNTS[test][0] == 0:
            producers = [None]
        for producer in producers:
            for consumer in consumers_by_test[test]:
                for copier in copiers_by_test[test]:
                    summary.append(run_case(docker, case_image, suite, test, producer, consumer, result_root, timeout,
                                            args.aiokafka_session_timeout_ms, transactional_copier=copier))
                    write_json(result_root / "summary.json", summary)
    return 0 if all(case["status"] == "passed" and not case["cleanup_errors"] for case in summary) else 1


if __name__ == "__main__":
    # Treat a termination request like Ctrl-C so the active case's finally block runs.
    signal.signal(signal.SIGTERM, lambda *_: signal.default_int_handler())
    raise SystemExit(main())
