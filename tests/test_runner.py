"""Checks for evidence requirements specific to restart scenarios."""

import json
from pathlib import Path
import tempfile
import tarfile
import unittest
import shutil

from artifact_archive import archive_case

from run_suite import (read_adapter_evidence, read_fault_evidence, read_group_mode_delivery, read_java_consumer_group_protocols,
                       read_java_group_mode_membership, verified_group_mode_delivery, verified_java_group_mode_membership,
                       read_mixed_version_evidence, verified_mixed_version_evidence,
                       read_upgrade_evidence, verified_upgrade_evidence,
                       read_java_transaction_protocols, read_transaction_outcomes,
                       verified_console_delivery, verified_faults, verified_participation, verified_transaction_delivery,
                       verified_java_consumer_group_protocols, verified_java_transaction_protocol, verified_transactional_copier)


class RecoveryEvidenceTest(unittest.TestCase):
    def test_upgrade_requires_both_rolling_rounds_and_finalized_features(self):
        profile = "upgrade-transactions-3.3.2"
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            run = directory / "ducktape" / "run"
            lines = []

            def start(node_id, installation):
                role = "controller" if node_id == 3001 else "broker"
                worker = f"worker-{node_id}"
                lines.extend([f"node.id={node_id}", f"process.roles={role}",
                              f"Attempting to start KafkaService serially on ducker@{worker} with command: "
                              f"/opt/kafka-{installation}/bin/kafka-server-start.sh /mnt/kafka/kafka.properties"])
                log = run / worker / "server-start-stdout-stderr.log"
                log.parent.mkdir(parents=True, exist_ok=True)
                version = "4.1.1" if installation == "dev" else installation
                with log.open("a") as stream:
                    stream.write(f"INFO Kafka version: {version} (org.apache.kafka.common.utils.AppInfoParser)\n"
                                 f"INFO [KafkaRaftServer nodeId={node_id}] Kafka Server started (kafka.server.KafkaRaftServer)\n")

            def restart(node_id):
                lines.append(f"ducker@worker-{node_id}: Running ssh command: kill -15 123")
                start(node_id, "dev")

            for node_id in (3001, 1, 2, 3):
                start(node_id, "3.3.2")
            lines += ["Running VerifiableProducer-0-123 node 1 on seed",
                      "Running TransactionalMessageCopier-0-123 node 1 on copier",
                      "ducker@copier: Running ssh command: java --transactional-id copier-0 "
                      "--consumer-group transactions-test-consumer-group --input-partition 0 --use-group-metadata",
                      "Running ConsoleConsumer-0-123 node 1 on concurrent"]
            restart(3001)
            lines.append("copier-0 : Finished message copy")
            for node_id in (1, 2, 3):
                restart(node_id)
            lines += ["ducker@worker-1: Running ssh command: /opt/kafka-dev/bin/kafka-features.sh "
                      "--bootstrap-server worker-1:9092,worker-2:9092 upgrade --metadata 4.1-IV1",
                      "ducker@worker-1: Running ssh command: /opt/kafka-dev/bin/kafka-features.sh "
                      "--bootstrap-server worker-1:9092,worker-2:9092 upgrade --feature transaction.version=2"]
            for node_id in (1, 2, 3):
                restart(node_id)
            lines += ["ducker@concurrent: Running ssh command: kill -15 456",
                      "Running ConsoleConsumer-0-456 node 1 on verifying"]
            (run / "test_log.debug").write_text("\n".join(lines))
            description = "Feature: metadata.version\tSupportedMinVersion: 3.3-IV0\tSupportedMaxVersion: 4.1-IV1\tFinalizedVersionLevel: 4.1-IV1\tEpoch: 5\n"
            description += "Feature: transaction.version\tSupportedMinVersion: 0\tSupportedMaxVersion: 2\tFinalizedVersionLevel: 2\tEpoch: 5\n"
            (directory / "upgrade-features.json").write_text(json.dumps({"worker": "verifying", "description": description}))
            faults = read_fault_evidence(directory)
            upgrade = read_upgrade_evidence(directory)
            delivery = {"concurrent": 4500, "verifying": 4500}
            self.assertTrue(verified_faults(profile, faults))
            self.assertTrue(verified_upgrade_evidence(profile, upgrade, faults, delivery, {}))
            self.assertTrue(verified_transaction_delivery(profile, {}, delivery))
            upgrade["feature_snapshot"]["description"] = description.replace("FinalizedVersionLevel: 2", "FinalizedVersionLevel: 0")
            self.assertFalse(verified_upgrade_evidence(profile, upgrade, faults, delivery, {}))
            upgrade["feature_snapshot"]["description"] = description
            self.assertTrue(verified_java_transaction_protocol(profile, {"copier": {"v1": 100, "v2": 0}}, faults))
            self.assertFalse(verified_java_transaction_protocol(profile, {"copier": {"v1": 100, "v2": 1}}, faults))
            finish = next(event for event in faults if event["event"] == "copy_finished")
            faults.remove(finish)
            faults.insert(next(i for i, event in enumerate(faults) if event["event"] == "feature_upgrade") + 2, finish)
            self.assertTrue(verified_faults(profile, faults))
            self.assertTrue(verified_java_transaction_protocol(profile, {"copier": {"v1": 100, "v2": 1}}, faults))
            feature = next(event for event in faults if event.get("feature") == "transaction.version")
            faults.remove(feature)
            self.assertFalse(verified_faults(profile, faults))
            upgrade["server_startups"]["worker-2"].pop()
            self.assertFalse(verified_upgrade_evidence(profile, upgrade, faults, delivery, {}))

    def test_mixed_version_transactions_require_actual_versions_and_placement(self):
        profile = "mixed-version-transactions-3.3.2"
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            run = directory / "ducktape" / "run"
            run.mkdir(parents=True)
            lines = []
            for index in range(4):
                worker = f"worker-{index}"
                role = "controller" if index == 0 else "broker"
                installation = "dev" if index == 1 else "3.3.2"
                version = "4.1.1" if index == 1 else "3.3.2"
                node_id = 3001 if index == 0 else index
                lines.extend([f"node.id={node_id}", f"process.roles={role}",
                              f"Attempting to start KafkaService concurrently on ducker@{worker} with command: "
                              f"/opt/kafka-{installation}/bin/kafka-server-start.sh /mnt/kafka/kafka.properties"])
                server = run / worker / "server-start-stdout-stderr.log"
                server.parent.mkdir()
                server.write_text(f"INFO Kafka version: {version} (org.apache.kafka.common.utils.AppInfoParser)\n")
            lines += ["Running VerifiableProducer-0-123 node 1 on seed",
                      "Running TransactionalMessageCopier-0-123 node 1 on copier",
                      "ducker@copier: Running ssh command: java --transactional-id copier-0 "
                      "--consumer-group transactions-test-consumer-group --input-partition 0 --use-group-metadata",
                      "Running ConsoleConsumer-0-123 node 1 on concurrent",
                      "copier-0 : Finished message copy", "Running ConsoleConsumer-0-456 node 1 on verifying"]
            (run / "test_log.debug").write_text("\n".join(lines))
            copier = run / "copier" / "transactional_message_copier.log"
            copier.parent.mkdir()
            copier.write_text("Discovered transaction coordinator worker-3:9092 (id: 3 rack: null isFenced: false)\n")
            descriptions = {topic: f"Topic: {topic}\tPartition: 0\tLeader: 1\tReplicas: 1,2,3\tIsr: 1,2,3\n"
                            for topic in ("input-topic", "output-topic")}
            descriptions["__transaction_state"] = "\n".join(
                f"Topic: __transaction_state\tPartition: {part}\tLeader: 3\tReplicas: 3,2,1\tIsr: 3,2,1" for part in range(50))
            (directory / "mixed-version-topics.json").write_text(json.dumps({"descriptions": descriptions}))
            faults = read_fault_evidence(directory)
            evidence = read_mixed_version_evidence(directory)
            delivery = {"concurrent": 1000, "verifying": 1000}
            self.assertTrue(verified_faults(profile, faults))
            self.assertTrue(verified_transaction_delivery(profile, {}, delivery))
            self.assertTrue(verified_mixed_version_evidence(profile, evidence, faults, delivery, {}))
            evidence["broker_versions"]["worker-2"] = ["4.1.1"]
            self.assertFalse(verified_mixed_version_evidence(profile, evidence, faults, delivery, {}))
            evidence["broker_versions"]["worker-2"] = ["3.3.2"]
            evidence["transaction_coordinators"]["copier"] = [{"worker": "worker-1", "node_id": 1}]
            self.assertFalse(verified_mixed_version_evidence(profile, evidence, faults, delivery, {}))
            evidence["transaction_coordinators"]["copier"] = [{"worker": "worker-3", "node_id": 3}]
            evidence["topic_snapshot"]["descriptions"]["__transaction_state"] = descriptions["__transaction_state"].rsplit("\n", 1)[0]
            self.assertFalse(verified_mixed_version_evidence(profile, evidence, faults, delivery, {}))
            faults.append({"role": "kafka", "event": "signal", "worker": "worker-3", "signal": 9, "teardown": False})
            self.assertFalse(verified_faults(profile, faults))

    @unittest.skipUnless(shutil.which('zstd'), 'zstd is required for archive checks')
    def test_archived_evidence_matches_uncompressed_and_detects_corruption(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            log = directory / 'ducktape' / 'run' / 'test_log.debug'
            log.parent.mkdir(parents=True)
            log.write_text('Attempting to start KafkaService concurrently on ducker@worker with command: kafka-server-start.sh\n'
                           'ducker@worker: Running ssh command: kill -9 123\n')
            copier = log.parent / 'transactional_message_copier.log'
            copier.write_text('Received transactional response EndTxnResponseData(errorCode=0, x=1) '
                              'for request EndTxnRequestData(committed=true)\n')
            before = read_fault_evidence(directory), read_transaction_outcomes(directory)
            archive_case(directory)
            self.assertFalse(log.exists())
            self.assertTrue((directory / 'ducktape.manifest.json').exists())
            self.assertEqual(before, (read_fault_evidence(directory), read_transaction_outcomes(directory)))
            (directory / 'ducktape.tar.zst').write_bytes(b'corrupt')
            with self.assertRaises((RuntimeError, OSError, EOFError, tarfile.TarError)):
                read_fault_evidence(directory)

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

    def test_transactions_require_both_read_committed_consumers(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            for worker, group in (("worker-1", "concurrent_consumer"), ("worker-2", "verifying_consumer")):
                events = [{"name": "startup_complete", "client": "aiokafka", "role": "consumer",
                           "group_id": group, "isolation_level": "read_committed"},
                          {"name": "records_consumed", "count": 33333}, {"name": "shutdown_complete"}]
                (directory / f"{worker}.consumer.events.jsonl").write_text("\n".join(json.dumps(event) for event in events))
            evidence = {"consumer": read_adapter_evidence(directory, "consumer")}
            counts = {"worker-1": 33333, "worker-2": 33333}
            self.assertTrue(verified_participation("transactions-ordered-broker-bounce", evidence))
            self.assertTrue(verified_transaction_delivery("transactions-ordered-broker-bounce", evidence, counts))
            counts["worker-2"] -= 1
            self.assertFalse(verified_transaction_delivery("transactions-ordered-broker-bounce", evidence, counts))
            evidence["consumer"]["workers"]["worker-2.consumer.events.jsonl"]["isolation_levels"] = ["read_uncommitted"]
            self.assertFalse(verified_participation("transactions-ordered-broker-bounce", evidence))

    def test_transaction_outcomes_count_only_successful_end_txn_responses(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            log = directory / "ducktape" / "run" / "transactional_message_copier.log"
            log.parent.mkdir(parents=True)
            log.write_text("\n".join(
                f"Received transactional response EndTxnResponseData(throttleTimeMs=0, errorCode={error}, "
                f"producerId=-1, producerEpoch=-1) for request EndTxnRequestData(transactionalId='copier-0', "
                f"producerId=1, producerEpoch=0, committed={committed})"
                for error, committed in ((0, "true"), (0, "false"), (7, "false"))
            ))
            self.assertEqual({"committed": 1, "aborted": 1}, read_transaction_outcomes(directory))

    def test_java_transaction_protocol_requires_expected_version_on_each_copier(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            events = []
            for worker in ("copier-0", "copier-1"):
                log = directory / "ducktape" / "run" / worker / "transactional_message_copier.log"
                log.parent.mkdir(parents=True)
                log.write_text("Begin adding offsets {input-topic-0=offset} for consumer group group to transaction"
                               " with transaction protocol V2 (org.apache.kafka.clients.producer.internals.TransactionManager)\n")
                events.append({"event": "start", "role": "transactional_copier", "worker": worker, "teardown": False})
            protocols = read_java_transaction_protocols(directory)
            profile = "transactions-multipartition-broker-bounce-v2"
            self.assertTrue(verified_java_transaction_protocol(profile, protocols, events))
            self.assertFalse(verified_java_transaction_protocol("transactions-multipartition-broker-bounce", protocols, events))
            protocols["copier-1"]["v1"] = 1
            self.assertFalse(verified_java_transaction_protocol(profile, protocols, events))
            del protocols["copier-1"]
            self.assertFalse(verified_java_transaction_protocol(profile, protocols, events))

    def test_java_consumer_group_protocol_requires_two_actual_kip_848_members(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            workers = ("concurrent", "verifying")
            events = [{"event": "start", "role": "consumer", "worker": worker, "teardown": False}
                      for worker in workers]
            delivery = dict.fromkeys(workers, 33333)
            logs = []
            for worker in workers:
                log = directory / "ducktape" / "run" / worker / "console_consumer.log"
                log.parent.mkdir(parents=True)
                log.write_text(f"\tgroup.id = {worker}_consumer\n"
                               "\tgroup.protocol = consumer\n"
                               "\tisolation.level = read_committed\n"
                               "Member member-id with epoch 2 transitioned from ACKNOWLEDGING to STABLE. "
                               "(org.apache.kafka.clients.consumer.internals.ConsumerMembershipManager)\n")
                logs.append(log)
            self.assertTrue(verified_java_consumer_group_protocols(
                read_java_consumer_group_protocols(directory), events, delivery))
            content = logs[1].read_text()
            for old, new in (("group.protocol = consumer", "group.protocol = classic"),
                             ("isolation.level = read_committed", "isolation.level = read_uncommitted"),
                             ("verifying_consumer", "concurrent_consumer"),
                             ("epoch 2", "epoch 0"),
                             ("ConsumerMembershipManager", "ConsumerCoordinator"),
                             ("to STABLE", "to RECONCILING")):
                logs[1].write_text(content.replace(old, new))
                self.assertFalse(verified_java_consumer_group_protocols(
                    read_java_consumer_group_protocols(directory), events, delivery))
            logs[1].write_text(content)
            protocols = read_java_consumer_group_protocols(directory)
            self.assertFalse(verified_java_consumer_group_protocols(protocols, events, {"other": 33333, "concurrent": 33333}))
            del protocols["verifying"]
            self.assertFalse(verified_java_consumer_group_protocols(protocols, events, delivery))

    def test_copier_requires_atomic_batch_progress_and_broker_offset(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            startup = {"name": "startup_complete", "client": "aiokafka", "role": "transactional_copier",
                       "transactional_id": "copier-0", "group_id": "transactions-test-consumer-group",
                       "input_topic": "input-topic", "output_topic": "output-topic", "input_partition": 0,
                       "isolation_level": "read_committed", "auto_commit": False, "start_offset": 0, "end_offset": 33333}
            events = [startup, {"name": "transaction_offsets_staged", "offset": 750, "count": 750},
                      {"name": "transaction_aborted", "offset": 750, "count": 750, "reason": "random", "rewound_offset": 0}]
            for start in range(0, 33333, 750):
                end = min(start + 750, 33333)
                events.extend({"name": name, "offset": end, "count": end - start}
                              for name in ("transaction_offsets_staged", "transaction_commit_started", "transaction_committed"))
            events.extend([{"name": "committed_offset_verified", "offset": 33333},
                           {"name": "shutdown_complete", "consumed": 33333, "remaining": 0}])
            (directory / "worker.transactional_copier.events.jsonl").write_text(
                "\n".join(json.dumps(event) for event in events))
            evidence = read_adapter_evidence(directory, "transactional_copier")
            faults = [{"role": "transactional_copier", "event": "start", "worker": "worker", "teardown": False,
                       "transactional_id": "copier-0", "input_partition": 0}]
            self.assertTrue(verified_transactional_copier("transactions-ordered-broker-bounce", evidence, faults))
            self.assertEqual({"committed": 45, "aborted": 1}, evidence["transaction_outcomes"])
            stream = evidence["workers"]["worker.transactional_copier.events.jsonl"]["events"]
            stream[-2]["offset"] = 33332
            self.assertFalse(verified_transactional_copier("transactions-ordered-broker-bounce", evidence, faults))
            stream[-2]["offset"] = 33333
            stream.pop(3)  # first committed batch's offset staging
            self.assertFalse(verified_transactional_copier("transactions-ordered-broker-bounce", evidence, faults))

    def test_copier_restart_reconciles_only_an_initiated_commit_after_sigkill(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            startup = {"name": "startup_complete", "client": "aiokafka", "role": "transactional_copier",
                       "transactional_id": "copier-0", "group_id": "transactions-test-consumer-group",
                       "input_topic": "input-topic", "output_topic": "output-topic", "input_partition": 0,
                       "isolation_level": "read_committed", "auto_commit": False, "start_offset": 0,
                       "end_offset": 33333, "pid": 42}
            events = [startup, {"name": "transaction_offsets_staged", "offset": 750, "count": 750},
                      {"name": "transaction_aborted", "offset": 750, "count": 750, "reason": "random", "rewound_offset": 0},
                      {"name": "transaction_offsets_staged", "offset": 750, "count": 750},
                      {"name": "transaction_commit_started", "offset": 750, "count": 750},
                      {"name": "transaction_committed", "offset": 750, "count": 750},
                      {"name": "transaction_offsets_staged", "offset": 1500, "count": 750},
                      {"name": "transaction_commit_started", "offset": 1500, "count": 750},
                      {**startup, "start_offset": 1500, "pid": 43}]
            for start in range(1500, 33333, 750):
                end = min(start + 750, 33333)
                events.extend({"name": name, "offset": end, "count": end - start}
                              for name in ("transaction_offsets_staged", "transaction_commit_started", "transaction_committed"))
            events.extend([{"name": "committed_offset_verified", "offset": 33333},
                           {"name": "shutdown_complete", "consumed": 33333 - 1500, "remaining": 0}])
            (directory / "worker.transactional_copier.events.jsonl").write_text(
                "\n".join(json.dumps(event) for event in events))
            evidence = read_adapter_evidence(directory, "transactional_copier")
            fault = {"role": "transactional_copier", "worker": "worker", "teardown": False}
            faults = [{**fault, "event": "start", "transactional_id": "copier-0", "input_partition": 0}, {**fault, "event": "signal", "signal": 9, "pid": 42},
                      {**fault, "event": "start", "transactional_id": "copier-0", "input_partition": 0}]
            self.assertTrue(verified_transactional_copier("transactions-ordered-broker-bounce", evidence, faults))
            stream = evidence["workers"]["worker.transactional_copier.events.jsonl"]["events"]
            stream[8]["start_offset"] = 2250
            self.assertFalse(verified_transactional_copier("transactions-ordered-broker-bounce", evidence, faults))
            stream[8]["start_offset"] = 1500
            intent = stream.pop(7)
            self.assertFalse(verified_transactional_copier("transactions-ordered-broker-bounce", evidence, faults))
            stream.insert(7, intent)
            faults[1]["signal"] = 15
            self.assertFalse(verified_transactional_copier("transactions-ordered-broker-bounce", evidence, faults))
            faults[1]["signal"] = 9
            faults[1]["pid"] = 99
            self.assertFalse(verified_transactional_copier("transactions-ordered-broker-bounce", evidence, faults))
            faults[1]["pid"] = 42
            # A broker offset at the original position means the staged
            # transaction did not commit and must be copied again.
            stream[8]["start_offset"] = 750
            stream[9:9] = [{"name": "transaction_offsets_staged", "offset": 1500, "count": 750},
                           {"name": "transaction_commit_started", "offset": 1500, "count": 750},
                           {"name": "transaction_committed", "offset": 1500, "count": 750}]
            stream[-1]["consumed"] = 33333 - 750
            self.assertTrue(verified_transactional_copier("transactions-ordered-broker-bounce", evidence, faults))
            # A clean restart requires an orderly shutdown with a confirmed
            # abort (or commit) and the position must agree on restart.
            stream[7:8] = [{"name": "transaction_aborted", "offset": 1500, "count": 750,
                            "reason": "shutdown", "rewound_offset": 750},
                           {"name": "shutdown_complete", "consumed": 750, "remaining": 33333 - 750}]
            faults[1]["signal"] = 15
            self.assertTrue(verified_transactional_copier("transactions-ordered-broker-bounce", evidence, faults))
            stream[9]["start_offset"] = 1500
            self.assertFalse(verified_transactional_copier("transactions-ordered-broker-bounce", evidence, faults))

    def test_copier_bounce_requires_an_actual_restart_before_completion(self):
        def event(role, name, worker=None, **fields):
            return {"role": role, "event": name, "worker": worker, "teardown": False, **fields}

        faults = [event("kafka", "start", f"kafka-{i}", process_roles=["controller" if i == 0 else "broker"])
                  for i in range(4)]
        faults += [event("transactional_copier", "start", "copier", transactional_id="copier-0", input_partition=0),
                   event("consumer", "start", "concurrent"),
                   event("transactional_copier", "signal", "copier", signal=9),
                   event("transactional_copier", "start", "copier", transactional_id="copier-0", input_partition=0),
                   event("transactional_copier", "copy_finished", "copier", transactional_id="copier-0"),
                   event("consumer", "start", "verifying")]
        self.assertTrue(verified_faults("transactions-ordered-copier-hard-bounce", faults))
        self.assertFalse(verified_faults("transactions-ordered-copier-bounce", faults))
        faults[6]["signal"] = 15
        self.assertTrue(verified_faults("transactions-ordered-copier-bounce", faults))
        combined = faults[1:]
        combined[0]["process_roles"] = ["broker", "controller"]
        self.assertTrue(verified_faults("transactions-ordered-copier-bounce-combined-kraft", combined))
        self.assertFalse(verified_faults("transactions-ordered-copier-bounce", combined))
        combined[0]["process_roles"] = ["broker"]
        del faults[6:8]
        self.assertFalse(verified_faults("transactions-ordered-copier-bounce", faults))

    def test_multipartition_transactions_reconcile_independent_copiers(self):
        profile = "transactions-multipartition-copier-hard-bounce"
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            log = directory / "ducktape" / "run" / "test_log.debug"
            log.parent.mkdir(parents=True)

            def start(partition):
                return [f"Running TransactionalMessageCopier-{partition}-123 node 1 on copier-{partition}",
                        f"ducker@copier-{partition}: Running ssh command: java --transactional-id copier-{partition} "
                        f"--consumer-group transactions-test-consumer-group --input-partition {partition}"]

            lines = [f"process.roles={'controller' if i == 0 else 'broker'}\n"
                     f"Attempting to start KafkaService concurrently on ducker@broker-{i} with command: kafka-server-start.sh"
                     for i in range(4)]
            lines += start(0) + start(1) + ["Running ConsoleConsumer-0-123 node 1 on concurrent",
                                          "ducker@copier-1: Running ssh command: kill -9 42"] + start(1)
            lines += ["copier-1 : Finished message copy", "copier-0 : Finished message copy",
                      "Running ConsoleConsumer-0-456 node 1 on verifying"]
            log.write_text("\n".join(lines))
            faults = read_fault_evidence(directory)
            self.assertTrue(verified_faults(profile, faults))
            group_metadata_profile = profile + "-group-metadata"
            self.assertFalse(verified_faults(group_metadata_profile, faults))
            log.write_text("\n".join(line + " --use-group-metadata" if "--input-partition" in line else line
                                     for line in lines))
            metadata_faults = read_fault_evidence(directory)
            self.assertTrue(verified_faults(group_metadata_profile, metadata_faults))
            self.assertFalse(verified_faults(profile, metadata_faults))
            # Uneven partition sizes are valid, and only copier 1 was restarted.
            for partition, target in enumerate((46001, 53999)):
                startup = {"name": "startup_complete", "client": "aiokafka", "role": "transactional_copier",
                           "transactional_id": f"copier-{partition}", "group_id": "transactions-test-consumer-group",
                           "input_topic": "input-topic", "output_topic": "output-topic", "input_partition": partition,
                           "isolation_level": "read_committed", "auto_commit": False, "start_offset": 0,
                           "end_offset": target, "pid": 42}
                events = [startup, {"name": "transaction_offsets_staged", "offset": 750, "count": 750},
                          {"name": "transaction_aborted", "offset": 750, "count": 750,
                           "reason": "random", "rewound_offset": 0}]
                if partition == 1:
                    events.extend([{"name": "transaction_offsets_staged", "offset": 750, "count": 750},
                                   {"name": "transaction_commit_started", "offset": 750, "count": 750},
                                   {**startup, "pid": 43, "start_offset": 750}])
                start_offset = 750 if partition == 1 else 0
                for offset in range(start_offset, target, 750):
                    end = min(offset + 750, target)
                    events.extend({"name": name, "offset": end, "count": end - offset}
                                  for name in ("transaction_offsets_staged", "transaction_commit_started", "transaction_committed"))
                events.extend([{"name": "committed_offset_verified", "offset": target},
                               {"name": "shutdown_complete", "consumed": target - start_offset, "remaining": 0}])
                (directory / f"copier-{partition}.transactional_copier.events.jsonl").write_text(
                    "\n".join(json.dumps(event) for event in events))
            evidence = read_adapter_evidence(directory, "transactional_copier")
            self.assertTrue(verified_transactional_copier(profile, evidence, faults))
            self.assertTrue(verified_transaction_delivery(profile, {}, {"concurrent": 100000, "verifying": 100000}))
            self.assertFalse(verified_transaction_delivery(profile, {}, {"concurrent": 33333, "verifying": 33333}))
            stream = evidence["workers"]["copier-1.transactional_copier.events.jsonl"]["events"]
            stream[5]["end_offset"] += 1
            self.assertFalse(verified_transactional_copier(profile, evidence, faults))
            stream[5]["end_offset"] -= 1
            stream[-2]["offset"] -= 1
            self.assertFalse(verified_transactional_copier(profile, evidence, faults))
            stream[-2]["offset"] += 1
            completion = next(event for event in faults if event["event"] == "copy_finished")
            completion["worker"] = "copier-0"
            self.assertFalse(verified_faults(profile, faults))
            completion["worker"] = "copier-1"
            start_event = next(event for event in faults if event.get("transactional_id") == "copier-1"
                               and event["event"] == "start")
            start_event["input_partition"] = 0
            self.assertFalse(verified_faults(profile, faults))
            self.assertFalse(verified_transactional_copier(profile, evidence, faults))

    def test_group_mode_transactions_require_group_membership_and_restart(self):
        profile = "group-mode-transactions-copier-hard-bounce"
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            log = directory / "ducktape" / "run" / "test_log.debug"
            log.parent.mkdir(parents=True)

            def start(index):
                return [f"Running TransactionalMessageCopier-{index}-123 node 1 on copier-{index}",
                        f"ducker@copier-{index}: Running ssh command: java --transactional-id copier-{index} "
                        "--consumer-group grouped-transactions-test-consumer-group --input-partition -1 "
                        "--use-group-metadata --group-mode"]

            lines = [f"process.roles={'controller' if i == 0 else 'broker'}\n"
                     f"Attempting to start KafkaService concurrently on ducker@broker-{i} with command: kafka-server-start.sh"
                     for i in range(4)]
            lines += start(0) + start(1) + start(2) + ["Running ConsoleConsumer-0-123 node 1 on concurrent",
                                                       "ducker@copier-1: Running ssh command: kill -9 42"] + start(1)
            lines += [f"copier-{i} : Finished message copy" for i in range(3)]
            lines += ["Running ConsoleConsumer-0-456 node 1 on verifying"]
            log.write_text("\n".join(lines))
            faults = read_fault_evidence(directory)
            self.assertTrue(verified_faults(profile, faults))
            for worker in range(3):
                copier_log = log.parent / f"copier-{worker}" / "transactional_message_copier.log"
                copier_log.parent.mkdir()
                member = f"member-{worker}"
                copier_log.write_text(
                    f"Successfully synced group in generation Generation{{generationId=3, memberId='{member}', protocol='range'}}\n"
                    "Begin adding offsets {input-topic-0=offset} for consumer group "
                    f"GroupMetadata(groupId = grouped-transactions-test-consumer-group, generationId = 3, memberId = {member}, "
                    "groupInstanceId = ) to transaction (org.apache.kafka.clients.producer.internals.TransactionManager)\n"
                    + ("Successfully synced group in generation Generation{generationId=4, memberId='replacement', protocol='range'}\n"
                       if worker == 1 else ""))
            protocols = read_java_transaction_protocols(directory)
            members = read_java_group_mode_membership(directory)
            self.assertTrue(verified_java_transaction_protocol(profile, protocols, faults))
            self.assertTrue(verified_java_group_mode_membership(profile, members, protocols, faults))
            replacement = members["copier-1"]["synced"].pop()
            self.assertFalse(verified_java_group_mode_membership(profile, members, protocols, faults))
            members["copier-1"]["synced"].append(replacement)
            members["copier-2"]["offset_staging"][0]["generation_id"] = -1
            self.assertFalse(verified_java_group_mode_membership(profile, members, protocols, faults))
            next(event for event in faults if event.get("group_mode"))["input_partition"] = 0
            self.assertFalse(verified_faults(profile, faults))

    def test_group_mode_delivery_keeps_partition_identity(self):
        profile = "group-mode-transactions-broker-bounce"
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            for worker in ("concurrent", "verifying"):
                log = directory / "ducktape" / "run" / worker / "console_consumer.stdout"
                log.parent.mkdir(parents=True)
                log.write_text("Partition:0\t1\nPartition:2\t2\nPartition:0\t3\nshutdown_complete\n")
            delivery = read_group_mode_delivery(directory)
            self.assertEqual({"concurrent": {"0": 2, "2": 1}, "verifying": {"0": 2, "2": 1}}, delivery)
            counts = {"0": 60000, "2": 40000}
            events = [{"role": "consumer", "event": "start", "worker": worker, "teardown": False} for worker in delivery]
            delivery = {worker: counts.copy() for worker in delivery}
            evidence = {"producer": {"send_errors": 0, "records_acked_by_partition": counts.copy()}}
            self.assertTrue(verified_group_mode_delivery(profile, delivery, evidence, events))
            delivery["verifying"] = {"0": 59999, "2": 40001}
            self.assertFalse(verified_group_mode_delivery(profile, delivery, evidence, events))
            delivery["verifying"] = counts.copy()
            evidence["producer"]["records_acked_by_partition"] = {"0": 59999, "2": 40001}
            self.assertFalse(verified_group_mode_delivery(profile, delivery, evidence, events))

    def test_hard_broker_bounces_require_restart_and_overlap_with_copy(self):
        def event(role, name, worker=None, **fields):
            return {"role": role, "event": name, "worker": worker, "teardown": False, **fields}

        faults = [event("kafka", "start", f"kafka-{i}", process_roles=["controller" if i == 0 else "broker"])
                  for i in range(4)]
        faults += [event("transactional_copier", "start", "copier", transactional_id="copier-0", input_partition=0),
                   event("consumer", "start", "concurrent")]
        for i in range(1, 4):
            faults.extend([event("kafka", "signal", f"kafka-{i}", signal=9),
                           event("kafka", "start", f"kafka-{i}", process_roles=["broker"])])
        faults += [event("transactional_copier", "copy_finished", "copier", transactional_id="copier-0"), event("consumer", "start", "verifying")]
        profile = "transactions-ordered-broker-hard-bounce"
        self.assertTrue(verified_faults(profile, faults))
        finished = faults.pop(-2)
        faults.insert(6, finished)
        self.assertFalse(verified_faults(profile, faults))
        faults.pop(6)
        faults.insert(-1, finished)
        faults[7]["worker"] = "kafka-0"
        self.assertFalse(verified_faults(profile, faults))

    def test_combined_kraft_transactions_require_a_restarted_combined_controller(self):
        profile = "transactions-ordered-broker-hard-bounce-combined-kraft"
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            log = directory / "ducktape" / "run" / "test_log.debug"
            log.parent.mkdir(parents=True)

            def start(i):
                roles = "broker,controller" if i == 0 else "broker"
                return [f"process.roles={roles}",
                        f"Attempting to start KafkaService serially on ducker@broker-{i} with command: kafka-server-start.sh"]

            lines = start(0) + start(1) + start(2)
            lines += ["Running TransactionalMessageCopier-0-123 node 1 on copier",
                      "ducker@copier: Running ssh command: java --transactional-id copier-0 --consumer-group transactions-test-consumer-group --input-partition 0",
                      "Running ConsoleConsumer-0-123 node 1 on concurrent"]
            for i in range(3):
                lines += [f"ducker@broker-{i}: Running ssh command: kill -9 42"] + start(i)
            lines += ["copier-0 : Finished message copy", "Running ConsoleConsumer-0-456 node 1 on verifying"]
            log.write_text("\n".join(lines))
            faults = read_fault_evidence(directory)
            self.assertTrue(verified_faults(profile, faults))
            self.assertFalse(verified_faults("transactions-ordered-broker-hard-bounce", faults))
            controller_restart = next(event for event in faults[4:] if event["role"] == "kafka" and event["event"] == "start"
                                      and event["worker"] == "broker-0")
            controller_restart["process_roles"] = ["broker"]
            self.assertFalse(verified_faults(profile, faults))
            controller_restart["process_roles"] = ["broker", "controller"]
            controller_signal = next(event for event in faults if event["role"] == "kafka" and event["event"] == "signal"
                                     and event["worker"] == "broker-0")
            faults.remove(controller_signal)
            self.assertFalse(verified_faults(profile, faults))
