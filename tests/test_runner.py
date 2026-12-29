"""Checks for evidence requirements specific to restart scenarios."""

import json
from pathlib import Path
import tempfile
import unittest

from run_suite import read_adapter_evidence, read_signal_trace, verified_participation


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

    def test_signal_trace_retains_real_upstream_commands(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            log = directory / "ducktape" / "run" / "test_log.debug"
            log.parent.mkdir(parents=True)
            signal = "worker: Running ssh command: kill -9 123"
            log.write_text(f"other log line\n{signal}\nworker: Running ssh command: kill -0 123\n")
            self.assertEqual([signal], read_signal_trace(directory))
