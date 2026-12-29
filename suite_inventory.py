#!/usr/bin/env python3
"""Inventory every parameterized Apache Kafka system test without starting brokers."""

import argparse
import datetime as dt
import hashlib
import json
from pathlib import Path
import uuid
import subprocess

from inventory.classify import STATUSES, classify
from inventory.query import compare, select
from run_suite import (BROKER_IMAGE, ROOT, SUITE_REF, WORK, Docker, build_image,
                     prepare_suite, revision, write_json)


def collect(args):
    suite = args.suite_dir.resolve()
    suite_ref = prepare_suite(suite, args.suite_ref)
    client_ref = revision(args.aiokafka_source.resolve(), args.aiokafka_ref)
    directory = ROOT / "results" / (dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ-")
                                   + "inventory-" + uuid.uuid4().hex[:6])
    directory.mkdir(parents=True)
    WORK.mkdir(exist_ok=True)
    docker = Docker()
    image = build_image(docker, args, client_ref, directory)
    inputs = {
        "kafka_suite_revision": suite_ref,
        "suite_checkout": str(suite),
        "aiokafka_source": str(args.aiokafka_source.resolve()),
        "runner_sha256": hashlib.sha256((ROOT / "run_suite.py").read_bytes()).hexdigest(),
        "classifier_sha256": {file.name: hashlib.sha256(file.read_bytes()).hexdigest()
                              for file in sorted((ROOT / "inventory").glob("*.py"))},
        "aiokafka_revision": client_ref,
        "kafka_broker_image": args.broker_image,
        "worker_image_id": docker.output("image", "inspect", "--format", "{{.Id}}", image),
        "adapter_sha256": {str(file.relative_to(ROOT / "adapters")): hashlib.sha256(file.read_bytes()).hexdigest()
                           for file in sorted((ROOT / "adapters").rglob("*.py"))},
    }
    write_json(directory / "inputs.json", inputs)
    with (directory / "collection.log").open("w") as log:
        result = docker.checked(
            "run", "--rm", "--network", "none", "--memory", "800m",
            "--mount", f"type=bind,src={suite},dst=/suite,readonly",
            "--mount", f"type=bind,src={ROOT / 'inventory'},dst=/inventory,readonly",
            image, "python", "/inventory/collect.py", "/suite/tests/kafkatest",
            stdout=subprocess.PIPE, stderr=log, timeout=300)
    raw = json.loads(result.stdout)
    write_json(directory / "collection.json", raw)
    inventory = classify(raw, inputs)
    write_json(directory / "inventory.json", inventory)
    write_json(directory / "summary.json", inventory["summary"])
    print(json.dumps(inventory["summary"], indent=2))
    print(f"Inventory: {directory / 'inventory.json'}", flush=True)


def add_collection_arguments(parser):
    parser.add_argument("--aiokafka-source", type=Path, required=True)
    parser.add_argument("--aiokafka-ref", default="HEAD")
    parser.add_argument("--suite-dir", type=Path, default=WORK / "kafka-4.1.1")
    parser.add_argument("--suite-ref", default=SUITE_REF)
    parser.add_argument("--broker-image", default=BROKER_IMAGE)


def read_json(path):
    return json.loads(path.read_text())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    collect_parser = commands.add_parser("collect", help="collect and classify the full upstream suite")
    add_collection_arguments(collect_parser)
    selector = commands.add_parser("select", help="select matrix entries from a saved inventory")
    selector.add_argument("inventory", type=Path)
    selector.add_argument("--case", help="substring of the case ID")
    selector.add_argument("--suite-area", choices=("tests", "benchmarks", "sanity_checks"))
    selector.add_argument("--applicability", choices=STATUSES)
    selector.add_argument("--readiness", choices=("runner_configured", "runner_extension_needed", "adapter_needed",
                                                   "adapter_extension_needed", "unsupported", "needs_review", "upstream_ignored"))
    selector.add_argument("--coverage", choices=("java_reference", "target", "supporting"))
    selector.add_argument("--max-workers", type=int)
    selector.add_argument("--parameters", type=json.loads, default={}, help="JSON object of effective parameter values")
    selector.add_argument("--client", action="append", default=[], metavar="ROLE=CLIENT", help="filter by java or aiokafka")
    comparison = commands.add_parser("compare", help="compare two saved inventories")
    comparison.add_argument("before", type=Path)
    comparison.add_argument("after", type=Path)
    args = parser.parse_args()
    if args.command == "collect":
        collect(args)
    elif args.command == "select":
        if not isinstance(args.parameters, dict):
            parser.error("--parameters must be a JSON object")
        if args.max_workers is not None and args.max_workers < 0:
            parser.error("--max-workers must be nonnegative")
        args.clients = {}
        for value in args.client:
            role, _, client = value.partition("=")
            if not role or client not in ("java", "aiokafka") or role in args.clients:
                parser.error("--client requires a unique ROLE=java or ROLE=aiokafka")
            args.clients[role] = client
        print(json.dumps(select(read_json(args.inventory), args), indent=2))
    else:
        print(json.dumps(compare(read_json(args.before), read_json(args.after)), indent=2))


if __name__ == "__main__":
    main()
