"""Checks for evidence requirements specific to restart scenarios."""

import json
from pathlib import Path
import tempfile
import unittest

from run_suite import read_adapter_evidence, read_fault_evidence, verified_console_delivery, verified_faults, verified_participation


class RecoveryEvidenceTest(unittest.TestCase):
    def test_consumer_bounces_require_six_lifetimes_per_worker(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            for worker in range(3):
                events = [{"name": "startup_complete", "client": "aiokafka", "role": "consumer"},
                          {"name": "records_consumed", "count": 1},
                          {"name": "offsets_committed", "success": True},
                          {"name": "shutdown_complete"}]
                (directory / f"worker-{worker}.consumer.events.jsonl").write_text(
                    "\n".join(json.dumps(event) for event in events * 6))
            evidence = read_adapter_evidence(directory, "consumer")
            self.assertTrue(verified_participation("consumer-bounce-all", {"consumer": evidence}))
            counts = list(evidence["workers"].values())
            counts[0]["started"] -= 1
            counts[1]["started"] += 1
            self.assertFalse(verified_participation("consumer-bounce-all", {"consumer": evidence}))

    def test_fault_trace_excludes_teardown_and_liveness_checks(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            log = directory / "ducktape" / "run" / "test_log.debug"
            log.parent.mkdir(parents=True)
            log.write_text(
                "Attempting to start KafkaService concurrently on ducker@worker with command: kafka-server-start.sh\n"
                "ducker@worker: Running ssh command: kill -9 123\n"
                "ducker@worker: Running ssh command: kill -0 123\n"
                " - runner_client - log: Tearing down...\n"
                "ducker@worker: Running ssh command: kill -15 123\n"
            )
            events = read_fault_evidence(directory)
            self.assertEqual(3, len(events))
            self.assertTrue(verified_faults("replication-hard-shutdown", events))
            self.assertFalse(verified_faults("replication", events))

    def test_retained_reassignment_needs_main_producer_and_seed(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            for worker, timestamp in (("seed", 1000), ("main", None)):
                events = [{"name": "startup_complete", "client": "aiokafka", "role": "producer",
                           "message_create_time": timestamp}, {"name": "producer_send_success"},
                          {"name": "shutdown_complete"}]
                (directory / f"{worker}.producer.events.jsonl").write_text(
                    "\n".join(json.dumps(event) for event in events))
            evidence = read_adapter_evidence(directory, "producer")
            self.assertTrue(verified_participation("reassign-live-retained", {"producer": evidence}))
            counts = [{"event": "delivery_count", "role": "producer", "count": 1},
                      {"event": "delivery_count", "role": "consumer", "count": 1}]
            self.assertTrue(verified_console_delivery("reassign-live-retained", {"producer": evidence}, counts))
            counts[0]["count"] = 2
            self.assertFalse(verified_console_delivery("reassign-live-retained", {"producer": evidence}, counts))
            evidence["workers"]["main.producer.events.jsonl"]["records_acked"] = 0
            self.assertFalse(verified_participation("reassign-live-retained", {"producer": evidence}))

    def test_auto_commit_requires_native_commit_evidence(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            for worker in range(3):
                events = [{"name": "startup_complete", "client": "aiokafka", "role": "consumer"},
                          {"name": "records_consumed", "count": 100},
                          {"name": "auto_commit_success"}, {"name": "shutdown_complete"}]
                (directory / f"{worker}.consumer.events.jsonl").write_text(
                    "\n".join(json.dumps(event) for event in events))
            evidence = read_adapter_evidence(directory, "consumer")
            self.assertTrue(verified_participation("consumer-failure-auto-commit", {"consumer": evidence}))
            evidence["auto_commits"] = 0
            evidence["successful_commits"] = 3
            self.assertFalse(verified_participation("consumer-failure-auto-commit", {"consumer": evidence}))
