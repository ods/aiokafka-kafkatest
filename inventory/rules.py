"""Reviewed scenario roles for Kafka 4.1.1 at its pinned suite revision.

Rules describe the relevant operation and the service that implements it. A
supporting client can be useful for interoperability, but cannot take credit
for the operation performed by a different service.
"""

from dataclasses import dataclass


@dataclass(frozen=True)
class Role:
    interface: str
    participation: str = "target"
    capabilities: tuple[str, ...] = ()
    applicability: str = "applicable"
    reason: str = ""


@dataclass(frozen=True)
class Scenario:
    operation: str
    roles: dict[str, Role]


def supporting(interface, *capabilities):
    return Role(interface, "supporting", capabilities)


def fixed(interface, reason):
    return Role(interface, "target", (), "unaffected", reason)


def review(interface, reason, *capabilities):
    return Role(interface, "target", capabilities, "needs_review", reason)


def unsupported(interface, reason, *capabilities):
    return Role(interface, "target", capabilities, "unsupported", reason)


VP = Role("VerifiableProducer", capabilities=("acknowledged_delivery",))
VC = Role("VerifiableConsumer", capabilities=("group_membership", "offset_commits"))
CC = Role("ConsoleConsumer", capabilities=("record_decoding",))
SEED = supporting("VerifiableProducer", "acknowledged_delivery")
VERIFY = supporting("ConsoleConsumer", "record_decoding")
SHARE = unsupported("VerifiableShareConsumer", "aiokafka lacks the share-group protocol", "share_group")
TP = Role("ProduceBenchWorkloadService", capabilities=("trogdor_workload", "throughput"))
TC = Role("ConsumeBenchWorkloadService", capabilities=("trogdor_workload", "throughput"))
COPY = Role("TransactionalMessageCopier", capabilities=("transactional_copy", "transactional_offset_commit"))
READ_COMMITTED = Role("ConsoleConsumer", capabilities=("read_committed", "record_decoding"))


def scenario(operation, **roles):
    return Scenario(operation, roles)


def delivery(operation, **extra):
    return scenario(operation, producer=VP, consumer=CC, **extra)


def consumer(operation, producer=True):
    roles = {"consumer": VC}
    if producer:
        roles["producer"] = SEED
    return Scenario(operation, roles)


def transaction(operation):
    return scenario(operation, producer=SEED, consumer=READ_COMMITTED, transactional_copier=COPY)


def tool(operation, interface, **roles):
    return scenario(operation, tool=fixed(interface, "The upstream assertions exercise the Kafka tool itself"), **roles)


# File-level rules cover scenarios sharing the same service contract. Specific
# methods with different roles override the file-level rule below.
FILES = {
    "client/client_compatibility_features_test.py": scenario(
        "Feature negotiation with historical brokers",
        compatibility_client=review("ClientCompatibilityTest.java",
                                    "Feature assertions are inside the Java application; a faithful independent contract is needed",
                                    "feature_negotiation", "admin_api", "produce_consume")),
    "client/client_compatibility_produce_consume_test.py": delivery("Delivery against historical brokers"),
    "client/compression_test.py": delivery("Compressed record delivery"),
    "client/consumer_protocol_migration_test.py": scenario(
        "Migration between classic and KIP-848 consumer protocols", producer=SEED,
        consumer=unsupported("VerifiableConsumer", "The migration must execute both group protocols; aiokafka lacks KIP-848",
                             "group_protocol_migration", "kip_848")),
    "client/consumer_rolling_upgrade_test.py": consumer("Rolling change of assignment strategy", producer=False),
    "client/consumer_test.py": consumer("Consumer membership, offsets and recovery"),
    "client/pluggable_test.py": consumer("Pluggable consumer lifecycle", producer=False),
    "client/quota_test.py": scenario("Client quota and throttling",
        producer=Role("ProducerPerformanceService", capabilities=("throughput", "quota_metrics")),
        consumer=review("ConsoleConsumer", "Quota assertions read the Java consumer JMX bytes-consumed-rate metric", "quota_metrics", "jmx_observability")),
    "client/share_consumer_test.py": scenario("Share-consumer delivery and recovery", producer=SEED, consumer=SHARE),
    "client/truncation_test.py": consumer("Consumer offset recovery after log truncation"),
    "core/authorizer_test.py": scenario("Broker authorization of admin operations",
        admin=review("Kafka admin commands", "Authorization assertions inspect Java CLI errors; an equivalent admin contract is needed",
                     "admin_api", "authorization")),
    "core/compatibility_test_new_broker_test.py": delivery("Historical Java client compatibility with a new broker"),
    "core/consume_bench_test.py": scenario("Trogdor consumer workload", producer=supporting(TP.interface), consumer=TC),
    "core/consumer_group_command_test.py": tool("Consumer-group command output", "ConsumerGroupCommand", consumer=VERIFY),
    "core/controller_mutation_quota_test.py": scenario("Controller mutation quotas",
        admin=review("Kafka admin command", "Requires an admin adapter preserving the quota assertions", "admin_api", "quota_metrics")),
    "core/delegation_token_test.py": scenario("Delegation-token lifecycle",
        producer=review(VP.interface, "Delegation-token SASL authentication and lifecycle must be mapped", "delegation_token"),
        consumer=review(CC.interface, "Delegation-token SASL authentication and lifecycle must be mapped", "delegation_token"),
        admin=review("DelegationTokens", "Requires the delegation-token admin contract", "delegation_token")),
    "core/eligible_leader_replicas_test.py": scenario("Record durability after eligible leader election",
        producer=SEED, consumer=READ_COMMITTED),
    "core/fetch_from_follower_test.py": scenario("Preferred read-replica selection",
        producer=SEED, consumer=review(CC.interface, "Upstream asserts a Java consumer JMX preferred-read-replica metric",
                                       "rack_aware_fetch", "jmx_observability")),
    "core/get_offset_shell_test.py": tool("GetOffsetShell argument semantics", "GetOffsetShell", producer=SEED),
    "core/group_mode_transactions_test.py": transaction("Transactional consume-transform-produce in group mode"),
    "core/log_dir_failure_test.py": delivery("Delivery despite broker disk failure"),
    "core/network_degrade_test.py": tool("Trogdor latency and rate-limit fault verification", "Trogdor"),
    "core/produce_bench_test.py": scenario("Trogdor producer workload", producer=TP),
    "core/quorum_reconfiguration_test.py": delivery("Delivery during KRaft quorum reconfiguration"),
    "core/reassign_partitions_test.py": delivery("Delivery during partition reassignment"),
    "core/replica_scale_test.py": scenario("Trogdor delivery at replica scale", producer=TP, consumer=TC),
    "core/replication_replica_failure_test.py": scenario("Delivery while a follower is network-partitioned", producer=VP, consumer=VC),
    "core/replication_test.py": scenario("Acknowledged delivery during leader failure", producer=VP, consumer=VC),
    "core/round_trip_fault_test.py": scenario("Trogdor round-trip delivery under faults",
        round_trip=Role("RoundTripWorkloadService", capabilities=("trogdor_workload", "produce_consume", "delivery_validation"))),
    "core/security_rolling_upgrade_test.py": delivery("Delivery during security listener or SASL upgrade"),
    "core/security_test.py": scenario("Client TLS endpoint validation and recovery", producer=VP, consumer=VC),
    "core/share_consume_bench_test.py": scenario("Trogdor share-consumer workload", producer=supporting(TP.interface),
        consumer=unsupported("ShareConsumeBenchWorkloadService", "aiokafka lacks the share-group protocol", "share_group")),
    "core/share_group_command_test.py": tool("ShareGroupCommand output", "ShareGroupCommand",
        consumer=Role("ConsoleShareConsumer", "supporting", ("share_group",), "unsupported", "aiokafka lacks the share-group protocol")),
    "core/snapshot_test.py": delivery("Delivery after broker/controller metadata snapshots"),
    "core/throttling_test.py": delivery("Delivery during throttled partition reassignment",
        bulk_producer=supporting("ProducerPerformanceService", "throughput")),
    "core/transactions_mixed_versions_test.py": transaction("Transactional copying on a mixed-version broker cluster"),
    "core/transactions_test.py": transaction("Transactional copying under client or broker failure"),
    "core/transactions_upgrade_test.py": transaction("Transactional copying during broker upgrades"),
    "core/upgrade_test.py": delivery("Delivery during broker upgrade/downgrade"),
    "tools/kibosh_test.py": tool("Disk fault injection service", "Kibosh"),
    "tools/log_compaction_test.py": scenario("Produce/consume validation of compacted records",
        compaction_workload=review("LogCompactionTester", "Kafka's Java tool contains the test assertions; a faithful contract is needed",
                                   "log_compaction", "produce_consume")),
    "tools/replica_verification_test.py": tool("ReplicaVerificationTool lag reporting", "ReplicaVerificationTool", producer=SEED),
    "tools/trogdor_test.py": tool("Trogdor service and network fault verification", "Trogdor"),
}

# Connect and Streams execute their own embedded clients. External clients are
# tracked explicitly where used to feed or observe those applications.
CONNECT = fixed("Kafka Connect", "The scenario validates connector/task or Connect worker behavior")
STREAMS = fixed("Kafka Streams", "The scenario validates a Kafka Streams application or its internal clients")
for file in ("connect_distributed_test", "connect_plugin_discovery_test", "connect_rest_test", "connect_test"):
    FILES[f"connect/{file}.py"] = scenario("Kafka Connect behavior", connect=CONNECT)
for file in ("streams_application_upgrade_test", "streams_broker_bounce_test", "streams_broker_compatibility_test",
             "streams_broker_down_resilience_test", "streams_eos_test", "streams_named_repartition_topic_test",
             "streams_optimized_test", "streams_relational_smoke_test", "streams_shutdown_deadlock_test",
             "streams_smoke_test", "streams_standby_replica_test", "streams_static_membership_test", "streams_upgrade_test"):
    FILES[f"streams/{file}.py"] = scenario("Kafka Streams behavior", streams=STREAMS)
for file in ("streams_named_repartition_topic_test", "streams_optimized_test", "streams_static_membership_test"):
    FILES[f"streams/{file}.py"] = scenario("Kafka Streams behavior", streams=STREAMS, producer=SEED)
for file in ("streams_broker_compatibility_test",):
    FILES[f"streams/{file}.py"] = scenario("Kafka Streams behavior", streams=STREAMS, consumer=supporting(VC.interface))
for file in ("streams_broker_down_resilience_test", "streams_standby_replica_test"):
    FILES[f"streams/{file}.py"] = scenario(
        "Kafka Streams behavior", streams=STREAMS, producer=SEED, consumer=supporting(VC.interface))
FILES["connect/connect_test.py"] = scenario("Kafka Connect behavior", connect=CONNECT, consumer=VERIFY)

METHODS = {
    ("client/consumer_test.py", "test_valid_assignment"): consumer("Exclusive partition assignment", producer=False),
    ("core/security_test.py", "test_quorum_ssl_endpoint_validation_failure"): tool(
        "Broker/controller TLS endpoint validation", "Kafka quorum"),
    ("core/get_offset_shell_test.py", "test_get_offset_shell_internal_filter"): tool(
        "GetOffsetShell internal-topic filtering", "GetOffsetShell", producer=SEED, consumer=VERIFY),
    ("core/replica_scale_test.py", "test_clean_bounce"): tool("Broker restart at replica scale", "Kafka broker/admin commands"),
}
METHODS[("connect/connect_distributed_test.py", "test_bounce")] = scenario(
    "Kafka Connect behavior", connect=CONNECT,
    consumer=Role("ConsoleConsumer", "diagnostic", (), "unaffected", "Only started after Connect validation fails"))
METHODS[("connect/connect_distributed_test.py", "test_exactly_once_source")] = scenario(
    "Kafka Connect behavior", connect=CONNECT, consumer=supporting("ConsoleConsumer", "read_committed", "record_decoding"))
METHODS[("connect/connect_distributed_test.py", "test_transformations")] = scenario(
    "Kafka Connect behavior", connect=CONNECT, consumer=supporting("ConsoleConsumer", "record_decoding", "record_timestamp"))

# Kafka's docker/run_tests.sh defaults to the whole kafkatest package. These
# service sanity checks and performance workloads are collected alongside the
# main tests, even though their purpose and evidence differ.
PERF_PRODUCER = Role("ProducerPerformanceService", capabilities=("throughput", "performance_statistics"))
PERF_CONSUMER = Role("ConsumerPerformanceService", capabilities=("throughput", "performance_statistics"))
PERF_SHARE = unsupported("ShareConsumerPerformanceService", "aiokafka lacks the share-group protocol", "share_group", "throughput")
LATENCY = Role("EndToEndLatencyService", capabilities=("latency_statistics", "produce_consume"))
PERF_SEED = supporting("ProducerPerformanceService", "throughput")

FILES.update({
    "sanity_checks/test_bounce.py": scenario("Verifiable producer delivery before and after a cluster restart", producer=VP),
    "sanity_checks/test_console_consumer.py": scenario("Console consumer lifecycle and log capture",
        consumer=Role("ConsoleConsumer", capabilities=("lifecycle", "log_capture"))),
    "sanity_checks/test_console_share_consumer.py": scenario("Console share consumer lifecycle and log capture",
        consumer=unsupported("ConsoleShareConsumer", "aiokafka lacks the share-group protocol", "share_group", "lifecycle")),
    "sanity_checks/test_performance_services.py": scenario("Performance service startup and statistics",
        producer=PERF_PRODUCER, consumer=PERF_CONSUMER, round_trip=LATENCY, share_consumer=PERF_SHARE),
    "sanity_checks/test_verifiable_producer.py": scenario("Verifiable producer lifecycle, version and delivery",
        producer=review("VerifiableProducer", "Upstream is_version asserts the Java process/classpath version; review the independent version assertion",
                        "acknowledged_delivery", "process_version")),
})
BENCHMARK = "benchmarks/core/benchmark_test.py"
for method in ("test_producer_throughput", "test_long_term_producer_throughput"):
    METHODS[(BENCHMARK, method)] = scenario("Producer throughput measurement", producer=PERF_PRODUCER)
METHODS.update({
    (BENCHMARK, "test_end_to_end_latency"): scenario("End-to-end latency measurement", round_trip=LATENCY),
    (BENCHMARK, "test_producer_and_consumer"): scenario("Concurrent producer and consumer throughput measurement",
                                                        producer=PERF_PRODUCER, consumer=PERF_CONSUMER),
    (BENCHMARK, "test_producer_and_share_consumer"): scenario("Concurrent producer and share consumer throughput measurement",
                                                              producer=PERF_PRODUCER, consumer=PERF_SHARE),
    (BENCHMARK, "test_consumer_throughput"): scenario("Consumer throughput measurement", producer=PERF_SEED, consumer=PERF_CONSUMER),
    (BENCHMARK, "test_share_consumer_throughput"): scenario("Share consumer throughput measurement", producer=PERF_SEED, consumer=PERF_SHARE),
})
