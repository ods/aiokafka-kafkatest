"""Conservative applicability and execution planning for collected upstream cases."""

from collections import Counter
from dataclasses import asdict, replace
from itertools import product
import json

from inventory.rules import FILES, METHODS, Role, Scenario
from run_suite import BROKER_IMAGE, SUITE_REF, TESTS

REVIEWED_SUITE = "be816b82d25370ceac697ccf7c88cea873e9b4e3"
REVIEWED_SUITES = {REVIEWED_SUITE, "13f70256db3c994c590e5d262a7cc50b9e973204"}
REVIEWED_CLIENT = "b307235066732c28d3a0a09e4c710837575832fc"
ADAPTERS = {"VerifiableProducer", "VerifiableConsumer", "ConsoleConsumer", "TransactionalMessageCopier"}
STATUSES = ("applicable", "unsupported", "unaffected", "needs_review")


def require(role, *capabilities):
    return replace(role, capabilities=tuple(sorted(set(role.capabilities + capabilities))))


def block(role, status, reason, *capabilities):
    role = require(role, *capabilities)
    if role.applicability == "unsupported" and status != "unsupported":
        return role
    return replace(role, applicability=status, reason="; ".join(filter(None, (role.reason, reason))))


def scenario_roles(case, inputs):
    path, name = case["symbol"].split("::")
    method = name.split(".")[-1]
    if inputs["kafka_suite_revision"] not in REVIEWED_SUITES:
        return Scenario("Unreviewed upstream revision", {"unknown": Role("unknown", applicability="needs_review",
                        reason="Review scenario and shared service implementation for this suite revision")})
    scenario = METHODS.get((path, method), FILES.get(path, Scenario("Unreviewed scenario", {
        "unknown": Role("unknown", applicability="needs_review", reason="No reviewed role mapping for this scenario")
    })))
    if path == "sanity_checks/test_performance_services.py" and not case["effective_parameters"].get("use_share_groups"):
        return replace(scenario, roles={name: role for name, role in scenario.roles.items() if name != "share_consumer"})
    return scenario


def role_requirements(case, role_name, role, inputs):
    path, name = case["symbol"].split("::")
    method = name.split(".")[-1]
    params = case["effective_parameters"]
    if role.applicability == "unaffected":
        return role
    if role_name in ("producer", "consumer", "bulk_producer", "round_trip", "share_consumer"):
        security = params.get("security_protocol", params.get("client_protocol", params.get("inter_broker_security_protocol")))
        if security and security != "PLAINTEXT":
            role = require(role, security.lower())
            if "SASL" in security:
                role = require(role, f"sasl:{params.get('client_sasl_mechanism', params.get('sasl_mechanism', params.get('inter_broker_sasl_mechanism', 'scenario-specific')))}")
        if path == "core/security_rolling_upgrade_test.py":
            role = require(role, "security_listener_transition")
            if method == "test_rolling_upgrade_sasl_mechanism_phase_one":
                role = require(role, "sasl_ssl", "sasl:GSSAPI")
            elif method == "test_disable_separate_interbroker_listener":
                role = require(role, "ssl")
        if params.get("new_client_sasl_mechanism"):
            role = require(role, f"sasl:{params['new_client_sasl_mechanism']}")
    if role_name in ("producer", "consumer", "round_trip", "share_consumer"):
        codecs = params.get("compression_types") or [params.get("compression_type")]
        role = require(role, *(f"compression:{codec}" for codec in codecs if codec))
    if role_name == "producer":
        if str(params.get("acks")) == "0":
            role = require(role, "acks_zero")
        if params.get("enable_idempotence") or "transactions" in path or path == "core/eligible_leader_replicas_test.py":
            role = require(role, "idempotent_produce")
        if path in ("core/reassign_partitions_test.py", "core/get_offset_shell_test.py", "streams/streams_standby_replica_test.py",
                    "core/group_mode_transactions_test.py"):
            role = require(role, "repeating_keys")
        if path == "core/reassign_partitions_test.py" and not params.get("reassign_from_offset_zero", True):
            role = require(role, "message_create_time", "idempotent_produce")
    if role_name == "consumer" and (not path.startswith(("connect/", "streams/")) or method == "test_transformations"):
        if path == "core/group_mode_transactions_test.py":
            role = require(role, "partition_output")
        if params.get("group_protocol") == "consumer":
            role = block(role, "unsupported", "aiokafka lacks the KIP-848 consumer group protocol", "kip_848")
        if params.get("static_membership") or method in ("test_static_consumer_persisted_after_rejoin", "test_fencing_static_consumer"):
            role = require(role, "static_membership")
        if params.get("enable_autocommit"):
            role = require(role, "auto_commit")
        assignor = params.get("assignment_strategy")
        if assignor:
            assignor = assignor.rsplit(".", 1)[-1]
            role = require(role, f"assignor:{assignor}")
            if "Cooperative" in assignor:
                role = block(role, "unsupported", "aiokafka lacks the cooperative sticky assignor")
        if params.get("group_remote_assignor"):
            role = require(role, f"remote_assignor:{params['group_remote_assignor']}")
        if path == "client/consumer_rolling_upgrade_test.py":
            role = require(role, "assignor:RangeAssignor", "assignor:RoundRobinAssignor", "multiple_assignors")
        if method == "test_broker_rolling_bounce" and path == "client/consumer_test.py":
            role = require(role, "metadata_recovery_strategy_none")
    if role_name == "transactional_copier":
        if path == "core/group_mode_transactions_test.py":
            role = require(role, "group_membership")
        if params.get("use_group_metadata") or path != "core/transactions_test.py":
            role = block(role, "unsupported", "aiokafka's send_offsets_to_transaction accepts group_id rather than group metadata",
                         "transactional_group_metadata")
        if params.get("use_transactions_v2"):
            role = block(role, "needs_review", "aiokafka uses legacy transactional requests; assess legacy copier compatibility with a v2-enabled broker separately",
                         "transactions_v2")
        if (path == "core/transactions_test.py" and params.get("group_protocol") == "consumer"
                and role.applicability == "applicable"):
            role = replace(role, reason="The copier uses assigned partitions and group-ID offset commits; KIP-848 applies only to the verifying consumers")
    if path == "core/compatibility_test_new_broker_test.py" and role_name in ("producer", "consumer"):
        version = params.get(f"{role_name}_version")
        if version and not version.endswith("-SNAPSHOT"):
            role = block(role, "unaffected", f"The parameter requires the historical Java {role_name} release {version}", "historical_java_client")
    if path == "sanity_checks/test_performance_services.py":
        version = params.get("version")
        if version and not version.endswith("-SNAPSHOT"):
            role = block(role, "unaffected", f"The service sanity check requires historical Java tool version {version}", "historical_java_client")
    if path == "core/security_test.py" and params.get("security_protocol") == "SSL":
        role = block(role, "needs_review", "The scenario greps Java SSLHandshakeException client logs", "tls_hostname_validation")
    if path == "tools/replica_verification_test.py" and role_name == "producer":
        role = require(role, "acks_zero")
    if role_name == "producer" and path == "core/produce_bench_test.py" and method == "test_produce_bench_transactions":
        role = require(role, "transactions")
    if inputs["aiokafka_revision"] != REVIEWED_CLIENT and role.applicability == "unsupported":
        role = replace(role, applicability="needs_review", reason=role.reason + "; capability needs rechecking for the selected client revision")
    if not role.reason:
        reason = ("The upstream operation exercises this client service" if role.participation == "target"
                  else "This external client feeds or observes the operation under test")
        role = replace(role, reason=reason)
    return role


def adapter_readiness(role):
    if role.applicability != "applicable":
        return role.applicability
    if role.interface not in ADAPTERS:
        return "adapter_needed"
    basic = {"acknowledged_delivery", "group_membership", "offset_commits", "idempotent_produce",
             "assignor:RangeAssignor", "compression:none", "compression:gzip", "repeating_keys",
             "static_membership", "auto_commit", "metadata_recovery_strategy_none", "record_decoding",
             "message_create_time", "read_committed", "transactional_copy", "transactional_offset_commit", "partition_output"}
    if set(role.capabilities) - basic:
        return "adapter_extension_needed"
    return "adapter_present_unverified"


def configured_runner(case, inputs):
    if (inputs["kafka_suite_revision"] != SUITE_REF or inputs["kafka_broker_image"] != BROKER_IMAGE
            or case["ignored"]):
        return None
    for alias, (symbol, workers, params) in TESTS.items():
        if (case["symbol"], case["workers"], case["parameters"]) == (symbol, workers, params):
            return alias
    return None


def case_key(case):
    """Revision-independent identity, independent of decorator keyword ordering."""
    key = case["symbol"] + "@" + json.dumps(case["parameters"], sort_keys=True, separators=(",", ":"))
    if case["tuple_parameters"]:
        key += "#tuple=" + ",".join(case["tuple_parameters"])
    return key


def environment_requirements(case):
    path, name = case["symbol"].split("::")
    method = name.split(".")[-1]
    params = case["effective_parameters"]
    requirements = set()
    if path == "core/group_mode_transactions_test.py":
        requirements.add("upstream_assertion_input_correction")
    if path in {"core/consume_bench_test.py", "core/produce_bench_test.py", "core/share_consume_bench_test.py",
                "core/replica_scale_test.py", "core/round_trip_fault_test.py", "core/network_degrade_test.py",
                "core/replication_replica_failure_test.py", "tools/trogdor_test.py", "tools/kibosh_test.py"}:
        if method != "test_clean_bounce":
            requirements.add("trogdor")
    if path in {"core/round_trip_fault_test.py", "core/network_degrade_test.py", "core/replication_replica_failure_test.py", "tools/trogdor_test.py"}:
        if method not in ("test_round_trip_workload", "test_trogdor_service"):
            requirements.add("network_fault_support")
    if path in {"core/log_dir_failure_test.py", "tools/kibosh_test.py"}:
        requirements.add("disk_fault_support")
    if any("SSL" in str(params.get(key, "")) for key in ("security_protocol", "interbroker_security_protocol", "client_protocol")) or path in {
            "core/security_test.py", "core/security_rolling_upgrade_test.py", "core/authorizer_test.py", "core/delegation_token_test.py"}:
        requirements.add("tls_or_security_infrastructure")
    if any(params.get(key) == "GSSAPI" for key in ("client_sasl_mechanism", "interbroker_sasl_mechanism")) and "SASL" in str(params.get("security_protocol", "")):
        requirements.add("kerberos")
    if path == "core/security_rolling_upgrade_test.py" and method == "test_rolling_upgrade_sasl_mechanism_phase_one":
        requirements.add("kerberos")
    if path.startswith("benchmarks/"):
        requirements.add("performance_workload")
        if method != "test_end_to_end_latency":
            requirements.add("large_record_volume")
    if path.startswith("streams/"):
        requirements.add("streams_test_applications")
    if path.startswith("connect/"):
        requirements.add("connect_test_plugins")
    return sorted(requirements)


def broker_requirements(case):
    params = case["effective_parameters"]
    versions = {key: params[key] for key in ("broker_version", "from_kafka_version", "old_kafka_version") if params.get(key)}
    path = case["symbol"].split("::")[0]
    features = {"core/eligible_leader_replicas_test.py": "eligible_leader_replicas",
                "core/snapshot_test.py": "metadata_snapshots",
                "core/quorum_reconfiguration_test.py": "dynamic_controller_quorum",
                "core/reassign_partitions_test.py": "partition_reassignment",
                "core/fetch_from_follower_test.py": "rack_aware_replica_selection",
                "core/throttling_test.py": "replication_throttle",
                "client/truncation_test.py": "log_truncation",
                "tools/log_compaction_test.py": "log_compaction"}
    return {
        "metadata_quorum": params.get("metadata_quorum"),
        "feature": features.get(path),
        "version_parameters": versions,
        "controller_count_override": params.get("num_controllers", params.get("quorum_size")),
        "requires_historical_distributions": any(not version.endswith("-SNAPSHOT") for version in versions.values()),
        "requires_zookeeper": params.get("metadata_quorum") == "ZK",
        "feature_parameters": {key: params[key] for key in (
            "use_transactions_v2", "use_share_groups", "consumer_group_migration_policy",
            "security_protocol", "interbroker_security_protocol", "compression_types", "timestamp_type",
            "replication_factor", "partition_count", "topic_count") if key in params},
    }


def applicability(roles):
    target = {role.applicability for role in roles.values() if role.participation == "target"}
    return next((status for status in ("applicable", "needs_review", "unsupported", "unaffected") if status in target), "unaffected")


def execution_matrix(case, roles, alias):
    names = sorted(roles)
    choices = [("java",) if roles[name].applicability == "unaffected" else ("java", "aiokafka") for name in names]
    entries = []
    for assignments in product(*choices):
        clients = dict(zip(names, assignments))
        selected = [name for name, client in clients.items() if client == "aiokafka"]
        targets = [name for name in selected if roles[name].participation == "target"]
        coverage = "target" if targets else "supporting" if selected else "java_reference"
        readiness = {name: adapter_readiness(roles[name]) for name in selected}
        if case["ignored"]:
            status = "upstream_ignored"
        elif "unsupported" in readiness.values():
            status = "unsupported"
        elif "needs_review" in readiness.values():
            status = "needs_review"
        elif alias:
            status = "runner_configured"
        elif "adapter_needed" in readiness.values():
            status = "adapter_needed"
        elif "adapter_extension_needed" in readiness.values():
            status = "adapter_extension_needed"
        else:
            status = "runner_extension_needed"
        entries.append({"clients": clients, "coverage": coverage, "target_roles": targets,
                        "readiness": status, "role_readiness": readiness})
    return entries


def classify(raw, inputs):
    cases = []
    for case in raw["cases"]:
        scenario = scenario_roles(case, inputs)
        roles = {name: role_requirements(case, name, role, inputs) for name, role in scenario.roles.items()}
        alias = configured_runner(case, inputs)
        cases.append({**case,
            "case_id": case_key(case),
            "operation": scenario.operation,
            "applicability": applicability(roles),
            "roles": {name: {**asdict(role), "adapter_readiness": adapter_readiness(role)} for name, role in roles.items()},
            "broker_requirements": broker_requirements(case),
            "environment_requirements": environment_requirements(case),
            "runner_test": alias,
            "matrix": execution_matrix(case, roles, alias),
        })
    if (len(cases) != raw["cli_verified_count"] or len({case["upstream_test_id"] for case in cases}) != len(cases)
            or len({case["case_id"] for case in cases}) != len(cases)):
        raise ValueError("Missing or duplicate upstream cases in inventory")
    return {"schema_version": 1, "inputs": inputs, "scope": raw["scope"],
            "ducktape_version": raw["ducktape_version"], "cli_verified_count": raw["cli_verified_count"],
            "reviewed_suite_revisions": sorted(REVIEWED_SUITES), "reviewed_aiokafka_revision": REVIEWED_CLIENT,
            "files_without_cases": raw["files_without_cases"], "other_test_assets": raw.get("other_test_assets", {}), "cases": cases,
            "summary": summarize(cases)}


def summarize(cases):
    entries = [entry for case in cases for entry in case["matrix"]]
    return {
        "cases": len(cases),
        "methods": len({case["symbol"] for case in cases}),
        "by_suite_area": dict(Counter(case.get("suite_area", "tests") for case in cases)),
        "by_area": {area: dict(Counter(case["applicability"] for case in cases if case["symbol"].startswith(area + "/")))
                    for area in sorted({case["symbol"].split("/")[0] for case in cases})},
        "applicability": dict(Counter(case["applicability"] for case in cases)),
        "workers": dict(sorted(Counter(case["workers"] for case in cases).items())),
        "ignored_cases": sum(case["ignored"] for case in cases),
        "role_applicability": dict(Counter(role["applicability"] for case in cases for role in case["roles"].values())),
        "partially_applicable_cases": sum(case["applicability"] == "applicable" and any(
            role["participation"] == "target" and role["applicability"] != "applicable" for role in case["roles"].values())
            for case in cases),
        "matrix_entries": len(entries),
        "matrix_readiness": dict(Counter(entry["readiness"] for entry in entries)),
        "matrix_coverage": dict(Counter(entry["coverage"] for entry in entries)),
        "runner_configured_cases": sum(case["runner_test"] is not None for case in cases),
    }
