"""Regression checks for inventory decisions and selectors, no brokers required."""

import argparse
import unittest

from inventory.classify import REVIEWED_CLIENT, REVIEWED_SUITE, case_key, classify
from inventory.query import compare, select
from run_suite import BROKER_IMAGE, TESTS, consumer_choices, copier_choices, supports_aiokafka_consumer, supports_aiokafka_copier

INPUTS = {"kafka_suite_revision": REVIEWED_SUITE, "aiokafka_revision": REVIEWED_CLIENT,
          "kafka_broker_image": BROKER_IMAGE, "suite_checkout": "/suite", "aiokafka_source": "/client"}


def collected(symbol, params, workers=7, ignored=False):
    case = {"symbol": symbol, "parameters": params, "effective_parameters": params, "workers": workers,
            "tuple_parameters": [], "cluster_spec": [{"num_nodes": workers, "os": "linux"}], "ignored": ignored}
    case["upstream_test_id"] = case_key(case)
    return case


def inventory(*cases, inputs=INPUTS):
    return classify({"cases": cases, "cli_verified_count": len(cases), "scope": "tests/kafkatest/tests",
                     "ducktape_version": "0.12.0", "files_without_cases": []}, inputs)


def upstream_case(alias):
    symbol, workers, params = TESTS[alias]
    return collected(symbol, params, workers)


class InventoryTest(unittest.TestCase):
    def test_exact_replication_case_has_four_configured_entries(self):
        data = inventory(upstream_case("replication"))
        case = data["cases"][0]
        self.assertEqual("applicable", case["applicability"])
        self.assertEqual(4, len(case["matrix"]))
        self.assertTrue(all(entry["readiness"] == "runner_configured" for entry in case["matrix"]))
        self.assertEqual(3, sum(entry["coverage"] == "target" for entry in case["matrix"]))
        self.assertEqual("replication", case["runner_test"])

    def test_group_protocol_applies_to_consumer_not_workload_producer(self):
        case = upstream_case("group")
        case["effective_parameters"] = case["parameters"] = {**case["parameters"], "group_protocol": "consumer"}
        result = inventory(case)["cases"][0]
        self.assertEqual("unsupported", result["applicability"])
        self.assertEqual("unsupported", result["roles"]["consumer"]["applicability"])
        self.assertEqual("supporting", result["roles"]["producer"]["participation"])
        entry = next(entry for entry in result["matrix"] if entry["clients"] == {"producer": "aiokafka", "consumer": "java"})
        self.assertEqual("supporting", entry["coverage"])
        self.assertEqual("runner_extension_needed", entry["readiness"])
        self.assertIsNone(result["runner_test"])

    def test_streams_workload_does_not_claim_streams_coverage(self):
        case = collected("streams/streams_standby_replica_test.py::StreamsStandbyTask.test_standby_tasks_rebalance",
                         {"group_protocol": "streams"})
        result = inventory(case)["cases"][0]
        self.assertEqual("unaffected", result["applicability"])
        self.assertEqual("supporting", result["roles"]["producer"]["participation"])
        self.assertEqual("supporting", result["roles"]["consumer"]["participation"])
        self.assertTrue(all(entry["clients"]["streams"] == "java" and entry["coverage"] != "target"
                            for entry in result["matrix"]))

    def test_transactional_copier_is_distinct_from_read_committed_consumer(self):
        params = {"use_group_metadata": True, "group_protocol": "classic"}
        result = inventory(collected("core/transactions_test.py::TransactionsTest.test_transactions", params))["cases"][0]
        self.assertEqual("applicable", result["applicability"])
        self.assertEqual("unsupported", result["roles"]["transactional_copier"]["applicability"])
        self.assertIn("read_committed", result["roles"]["consumer"]["capabilities"])
        self.assertTrue(all(entry["readiness"] == "unsupported" for entry in result["matrix"]
                            if entry["clients"]["transactional_copier"] == "aiokafka"))

    def test_transaction_profile_configures_all_three_roles(self):
        aliases = [alias for alias in TESTS if alias.startswith("transactions-")]
        self.assertEqual(128, len(aliases))
        classic = [alias for alias in aliases if supports_aiokafka_consumer(alias)]
        newer = [alias for alias in aliases if not supports_aiokafka_consumer(alias)]
        self.assertEqual(64, len(classic))
        self.assertEqual(64, len(newer))
        combined = [alias for alias in classic if alias.endswith("-combined-kraft")]
        self.assertEqual(32, len(combined))
        for alias in combined:
            symbol, workers, params = TESTS[alias]
            self.assertEqual(TESTS[alias.removesuffix("-combined-kraft")],
                             (symbol, workers, {**params, "metadata_quorum": "ISOLATED_KRAFT"}))
            self.assertEqual("COMBINED_KRAFT", params["metadata_quorum"])
        for alias in newer:
            symbol, workers, params = TESTS[alias]
            self.assertEqual(TESTS[alias.removesuffix("-consumer-protocol")],
                             (symbol, workers, {**params, "group_protocol": "classic"}))
            self.assertEqual("consumer", params["group_protocol"])
            self.assertEqual(["java"], consumer_choices(alias, "both"))
            self.assertEqual(["java"], consumer_choices(alias, "java"))
            with self.assertRaises(ValueError):
                consumer_choices(alias, "aiokafka")
        data = inventory(*(upstream_case(alias) for alias in aliases))
        self.assertEqual(480, data["summary"]["matrix_readiness"]["runner_configured"])
        for case in data["cases"]:
            alias = case["runner_test"]
            configured = [entry for entry in case["matrix"] if entry["readiness"] == "runner_configured"]
            self.assertEqual(2 * len(consumer_choices(alias, "both")) * len(copier_choices(alias, "both")), len(configured))
            self.assertEqual(set(consumer_choices(alias, "both")),
                             {entry["clients"]["consumer"] for entry in configured})
            self.assertEqual(set(copier_choices(alias, "both")),
                             {entry["clients"]["transactional_copier"] for entry in configured})
            for entry in case["matrix"]:
                if entry["clients"]["consumer"] == "aiokafka" and not supports_aiokafka_consumer(alias):
                    self.assertEqual("unsupported", entry["readiness"])
                elif entry["clients"]["transactional_copier"] == "aiokafka" and not supports_aiokafka_copier(alias):
                    self.assertEqual("unsupported" if case["parameters"]["use_group_metadata"] else "needs_review",
                                     entry["readiness"])
            if not supports_aiokafka_copier(alias):
                with self.assertRaises(ValueError):
                    copier_choices(alias, "aiokafka")
        args = argparse.Namespace(suite_area="tests", case=None, applicability=None, max_workers=None,
                                  parameters={}, clients={"transactional_copier": "aiokafka"},
                                  readiness="runner_configured", coverage=None)
        selection = select(data, args)
        self.assertEqual(96, selection["count"])
        for entry in selection["entries"]:
            self.assertEqual(["--transactional-copier", "aiokafka"], entry["runner_args"][-2:])
        args.parameters = {"group_protocol": "consumer"}
        args.clients = {}
        selection = select(data, args)
        self.assertEqual(160, selection["count"])
        self.assertEqual(64, sum(entry["coverage"] == "java_reference" for entry in selection["entries"]))
        self.assertEqual(64, sum(entry["coverage"] == "supporting" for entry in selection["entries"]))
        self.assertEqual(32, sum(entry["coverage"] == "target" for entry in selection["entries"]))
        args.readiness = "unsupported"
        self.assertEqual(320, select(data, args)["count"])
        args.readiness = "needs_review"
        self.assertEqual(32, select(data, args)["count"])

    def test_group_mode_transactions_require_java_copier(self):
        profiles = [alias for alias in TESTS if alias.startswith("group-mode-transactions-")]
        self.assertEqual(4, len(profiles))
        data = inventory(*(upstream_case(alias) for alias in profiles))
        self.assertEqual({"runner_configured": 16, "unsupported": 16}, data["summary"]["matrix_readiness"])
        for case in data["cases"]:
            self.assertEqual(10, case["workers"])
            self.assertEqual(["java"], copier_choices(case["runner_test"], "both"))
            with self.assertRaises(ValueError):
                copier_choices(case["runner_test"], "aiokafka")
            self.assertIn("partition_output", case["roles"]["consumer"]["capabilities"])
            self.assertIn("group_membership", case["roles"]["transactional_copier"]["capabilities"])
            self.assertIn("upstream_assertion_input_correction", case["environment_requirements"])
            for entry in case["matrix"]:
                if entry["readiness"] == "runner_configured":
                    self.assertEqual("java", entry["clients"]["transactional_copier"])

    def test_mixed_version_transactions_keep_java_copier(self):
        profiles = [alias for alias in TESTS if alias.startswith("mixed-version-transactions-")]
        self.assertEqual(8, len(profiles))
        data = inventory(*(upstream_case(alias) for alias in profiles))
        self.assertEqual({"runner_configured": 32, "unsupported": 32}, data["summary"]["matrix_readiness"])
        for case in data["cases"]:
            self.assertEqual(8, case["workers"])
            self.assertTrue(case["broker_requirements"]["requires_historical_distributions"])
            self.assertEqual(["java"], copier_choices(case["runner_test"], "both"))
            with self.assertRaises(ValueError):
                copier_choices(case["runner_test"], "aiokafka")
            for entry in case["matrix"]:
                if entry["readiness"] == "runner_configured":
                    self.assertEqual("java", entry["clients"]["transactional_copier"])

    def test_upgrade_transactions_keep_java_copier(self):
        profiles = [alias for alias in TESTS if alias.startswith("upgrade-transactions-")]
        self.assertEqual(8, len(profiles))
        data = inventory(*(upstream_case(alias) for alias in profiles))
        self.assertEqual({"runner_configured": 32, "unsupported": 32}, data["summary"]["matrix_readiness"])
        for case in data["cases"]:
            self.assertEqual(8, case["workers"])
            self.assertTrue(case["broker_requirements"]["requires_historical_distributions"])
            self.assertEqual(["java"], copier_choices(case["runner_test"], "both"))
            self.assertEqual(["java", "aiokafka"], consumer_choices(case["runner_test"], "both"))
            with self.assertRaises(ValueError):
                copier_choices(case["runner_test"], "aiokafka")
            self.assertTrue(all(entry["clients"]["transactional_copier"] == "java"
                                for entry in case["matrix"] if entry["readiness"] == "runner_configured"))

    def test_historical_java_client_cannot_be_substituted(self):
        params = {"producer_version": "4.1.1-SNAPSHOT", "consumer_version": "2.1.1"}
        case = collected("core/compatibility_test_new_broker_test.py::ClientCompatibilityTestNewBroker.test_compatibility", params)
        result = inventory(case)["cases"][0]
        self.assertEqual("applicable", result["roles"]["producer"]["applicability"])
        self.assertEqual("unaffected", result["roles"]["consumer"]["applicability"])
        self.assertTrue(all(entry["clients"]["consumer"] == "java" for entry in result["matrix"]))

    def test_new_suite_or_client_version_does_not_reuse_unsupported_claims(self):
        case = upstream_case("group")
        case["effective_parameters"] = case["parameters"] = {**case["parameters"], "group_protocol": "consumer"}
        for inputs in ({**INPUTS, "kafka_suite_revision": "new"}, {**INPUTS, "aiokafka_revision": "new"}):
            result = inventory(case, inputs=inputs)["cases"][0]
            self.assertEqual("needs_review", result["applicability"])
            self.assertIsNone(result["runner_test"])

    def test_ignored_case_and_duplicate_collection(self):
        case = {**upstream_case("smoke"), "ignored": True}
        data = inventory(case)
        self.assertEqual(1, data["summary"]["ignored_cases"])
        self.assertTrue(all(entry["readiness"] == "upstream_ignored" for entry in data["cases"][0]["matrix"]))
        with self.assertRaises(ValueError):
            inventory(case, case)

    def test_benchmark_and_sanity_roles(self):
        benchmark = collected("benchmarks/core/benchmark_test.py::Benchmark.test_producer_and_share_consumer",
                              {"use_share_groups": True})
        sanity = collected("sanity_checks/test_performance_services.py::PerformanceServiceTest.test_version",
                           {"version": "2.1.1", "use_share_groups": False})
        first, second = inventory(benchmark, sanity)["cases"]
        self.assertEqual("applicable", first["roles"]["producer"]["applicability"])
        self.assertEqual("unsupported", first["roles"]["consumer"]["applicability"])
        self.assertIn("large_record_volume", first["environment_requirements"])
        self.assertEqual("unaffected", second["applicability"])
        self.assertNotIn("share_consumer", second["roles"])

    def test_reviewed_previous_release_uses_same_roles_but_preserves_ignore(self):
        case = collected("streams/streams_broker_bounce_test.py::StreamsBrokerBounceTest.test_broker_type_bounce_at_start",
                         {"metadata_quorum": "COMBINED_KRAFT"}, ignored=True)
        data = inventory(case, inputs={**INPUTS, "kafka_suite_revision": "13f70256db3c994c590e5d262a7cc50b9e973204"})
        result = data["cases"][0]
        self.assertEqual("unaffected", result["applicability"])
        self.assertEqual("upstream_ignored", result["matrix"][0]["readiness"])

    def test_selector_and_comparison(self):
        case = upstream_case("group")
        data = inventory(upstream_case("smoke"), case)
        args = argparse.Namespace(suite_area="tests", case="OffsetValidationTest", applicability="applicable", max_workers=7,
                                  parameters={"group_protocol": "classic"}, clients={"producer": "aiokafka", "consumer": "java"},
                                  readiness="runner_configured", coverage="supporting")
        selection = select(data, args)
        self.assertEqual(1, selection["count"])
        self.assertEqual(["--producer", "aiokafka"], selection["entries"][0]["runner_args"][-2:])
        reordered = {**case, "parameters": dict(reversed(list(case["parameters"].items())))}
        self.assertEqual(case_key(case), case_key(reordered))
        differences = compare(data, inventory(reordered))
        self.assertEqual(1, len(differences["removed"]))
        self.assertEqual([], differences["added"])
        self.assertEqual([], differences["changed"])


if __name__ == "__main__":
    unittest.main()
