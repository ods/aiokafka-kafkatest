"""Select execution matrix entries and compare inventories without Docker."""


def select(inventory, args):
    selected = []
    for case in inventory["cases"]:
        if args.suite_area and case.get("suite_area", "tests") != args.suite_area:
            continue
        if args.case and args.case not in case["case_id"]:
            continue
        if args.applicability and case["applicability"] != args.applicability:
            continue
        if args.max_workers is not None and case["workers"] > args.max_workers:
            continue
        if any(key not in case["effective_parameters"] or case["effective_parameters"][key] != value
               for key, value in args.parameters.items()):
            continue
        for entry in case["matrix"]:
            if args.readiness and entry["readiness"] != args.readiness:
                continue
            if args.coverage and entry["coverage"] != args.coverage:
                continue
            if any(entry["clients"].get(role) != client for role, client in args.clients.items()):
                continue
            item = {"case_id": case["case_id"], "symbol": case["symbol"], "upstream_test_id": case["upstream_test_id"],
                    "test_file": case.get("test_file"), "suite_area": case.get("suite_area", "tests"),
                    "parameters": case["parameters"], "tuple_parameters": case["tuple_parameters"],
                    "workers": case["workers"], "cluster_spec": case["cluster_spec"],
                    "applicability": case["applicability"], "broker_requirements": case["broker_requirements"],
                    "environment_requirements": case["environment_requirements"], **entry}
            if entry["readiness"] == "runner_configured":
                inputs = inventory["inputs"]
                item["runner_args"] = ["--aiokafka-source", inputs["aiokafka_source"],
                                       "--aiokafka-ref", inputs["aiokafka_revision"],
                                       "--suite-dir", inputs["suite_checkout"],
                                       "--suite-ref", inputs["kafka_suite_revision"],
                                       "--broker-image", inputs["kafka_broker_image"],
                                       "--test", case["runner_test"], "--consumer", entry["clients"]["consumer"]]
                if "producer" in entry["clients"]:
                    item["runner_args"] += ["--producer", entry["clients"]["producer"]]
                if "transactional_copier" in entry["clients"]:
                    item["runner_args"] += ["--transactional-copier", entry["clients"]["transactional_copier"]]
            selected.append(item)
    return {"inputs": inventory["inputs"], "count": len(selected), "entries": selected}


def compare(before, after):
    previous = {case["case_id"]: case for case in before["cases"]}
    current = {case["case_id"]: case for case in after["cases"]}
    changed = []
    fields = ("test_source_sha256", "test_module_sha256", "effective_parameters", "cluster_spec", "workers", "ignored", "operation", "applicability", "roles",
              "broker_requirements", "environment_requirements", "matrix")
    for case_id in sorted(previous.keys() & current.keys()):
        differences = [field for field in fields if previous[case_id].get(field) != current[case_id].get(field)]
        if differences:
            changed.append({"case_id": case_id, "fields": differences,
                            "before_applicability": previous[case_id]["applicability"],
                            "after_applicability": current[case_id]["applicability"]})
    return {"before_inputs": before["inputs"], "after_inputs": after["inputs"],
            "added": sorted(current.keys() - previous.keys()), "removed": sorted(previous.keys() - current.keys()),
            "changed": changed}
