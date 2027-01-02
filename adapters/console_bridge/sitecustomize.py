"""Driver-side ConsoleConsumer launch and process lookup for selected cases.

Ducktape's ConsoleConsumer has no VerifiableClientApp hook. Keep its original
service, lifecycle, output parser and test assertions, replacing only the
console executable and its JVM-specific process lookup on this driver.
"""

import os
import signal
import json
from pathlib import Path

from ducktape.cluster.remoteaccount import RemoteAccount
from kafkatest.services.console_consumer import ConsoleConsumer
from kafkatest.services.kafka import KafkaService


original_start_cmd = ConsoleConsumer.start_cmd
original_java_pids = RemoteAccount.java_pids
original_kill = RemoteAccount.kill_java_processes
original_kafka_init = KafkaService.__init__
original_kafka_start = KafkaService.start


def kafka_init(self, *args, **kwargs):
    original_kafka_init(self, *args, **kwargs)
    if self.use_transactions_v2 and self.controller_quorum is not self:
        self.controller_quorum.use_transactions_v2 = True


def mixed_version_kafka_start(self, *args, **kwargs):
    result = original_kafka_start(self, *args, **kwargs)
    # Observe the topics after the upstream service creates them, before seeding.
    topics = ("input-topic", "output-topic", "__transaction_state")
    if self.topics and set(self.topics) == set(topics):
        evidence = {"descriptions": {}}
        try:
            for topic in topics:
                evidence["descriptions"][topic] = self.describe_topic(topic)
        except Exception as exc:
            # Evidence collection must leave the upstream workload and assertions runnable.
            evidence["error"] = str(exc)
        Path("/results/mixed-version-topics.json").write_text(json.dumps(evidence, indent=2) + "\n")
    return result


def start_cmd(self, node):
    if os.environ.get("KAFKATEST_OBSERVE_UPGRADE_FEATURES") == "1" and self.group_id == "verifying_consumer":
        # The upstream verifier starts after the second rolling restart. Observe
        # the finalized features from the current client on its unused worker.
        command = f"timeout 30s {self.kafka.path.script('kafka-features.sh')} --bootstrap-server {self.kafka.bootstrap_servers()} describe"
        evidence = {"worker": node.account.hostname, "command": command}
        try:
            evidence["description"] = "\n".join(line.rstrip("\r\n") for line in node.account.ssh_capture(command))
        except Exception as exc:
            evidence["error"] = str(exc)
        Path("/results/upgrade-features.json").write_text(json.dumps(evidence, indent=2) + "\n")
    command = original_start_cmd(self, node)
    if os.environ.get("AIOKAFKA_CONSOLE_CLIENT", "aiokafka") != "aiokafka":
        return command
    if self.wait_until_partitions_assigned or self.jmx_object_names:
        raise ValueError("The aiokafka console adapter does not provide JMX metrics")
    script = self.path.script("kafka-console-consumer.sh", node)
    if command.count(script) != 1:
        raise ValueError("Unexpected upstream console consumer command")
    return command.replace(script, "python3 -u /adapters/console_consumer.py --event-log /home/ducker/aiokafka-consumer-events.jsonl", 1)


def java_pids(self, match):
    if match != "ConsoleConsumer":
        return original_java_pids(self, match)
    return [int(pid) for pid in self.ssh_capture("pgrep -f '^python3 -u /adapters/console_consumer.py '", allow_fail=True)]


def kill_java_processes(self, match, clean_shutdown=True, allow_fail=False):
    if match != "ConsoleConsumer":
        return original_kill(self, match, clean_shutdown, allow_fail)
    for pid in self.java_pids(match):
        self.signal(pid, signal.SIGTERM if clean_shutdown else signal.SIGKILL, allow_fail=allow_fail)


# Ducktape copies logs before the upstream service deletes its work directory.
ConsoleConsumer.logs["consumer_stdout"]["collect_default"] = True
ConsoleConsumer.logs["consumer_stderr"]["collect_default"] = True

if (os.environ.get("AIOKAFKA_CONSOLE_CLIENT", "aiokafka") == "aiokafka"
        or os.environ.get("KAFKATEST_OBSERVE_UPGRADE_FEATURES") == "1"):
    ConsoleConsumer.start_cmd = start_cmd

if os.environ.get("AIOKAFKA_CONSOLE_CLIENT", "aiokafka") == "aiokafka":
    RemoteAccount.java_pids = java_pids
    RemoteAccount.kill_java_processes = kill_java_processes

if os.environ.get("AIOKAFKA_TRANSACTIONAL_COPIER") == "aiokafka":
    import transactional_copier_bridge

if os.environ.get("KAFKATEST_FIX_ISOLATED_TRANSACTION_VERSION") == "1":
    KafkaService.__init__ = kafka_init

if os.environ.get("KAFKATEST_OBSERVE_MIXED_VERSION_TOPICS") == "1":
    KafkaService.start = mixed_version_kafka_start
