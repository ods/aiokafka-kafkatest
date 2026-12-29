#!/usr/bin/env python3
"""Inventory every parameterized Apache Kafka system test without starting brokers."""

import argparse
import datetime as dt
import hashlib
import json
from pathlib import Path
import uuid
import subprocess

from run_poc import (BROKER_IMAGE, ROOT, SUITE_REF, WORK, Docker, build_image,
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
        "aiokafka_revision": client_ref,
        "kafka_broker_image": args.broker_image,
        "worker_image_id": docker.output("image", "inspect", "--format", "{{.Id}}", image),
        "adapter_sha256": {file.name: hashlib.sha256(file.read_bytes()).hexdigest()
                           for file in sorted((ROOT / "adapters").glob("*.py"))},
    }
    write_json(directory / "inputs.json", inputs)
    with (directory / "collection.log").open("w") as log:
        result = docker.checked(
            "run", "--rm", "--network", "none", "--memory", "800m",
            "--mount", f"type=bind,src={suite},dst=/suite,readonly",
            "--mount", f"type=bind,src={ROOT / 'inventory'},dst=/inventory,readonly",
            image, "python", "/inventory/collect.py", "/suite/tests/kafkatest/tests",
            stdout=subprocess.PIPE, stderr=log, timeout=300)
    raw = json.loads(result.stdout)
    write_json(directory / "collection.json", raw)
    print(f"Collected {raw['cli_verified_count']} upstream cases; {directory}", flush=True)
    return raw, inputs, directory


def add_collection_arguments(parser):
    parser.add_argument("--aiokafka-source", type=Path, required=True)
    parser.add_argument("--aiokafka-ref", default="HEAD")
    parser.add_argument("--suite-dir", type=Path, default=WORK / "kafka-4.1.1")
    parser.add_argument("--suite-ref", default=SUITE_REF)
    parser.add_argument("--broker-image", default=BROKER_IMAGE)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    add_collection_arguments(parser)
    collect(parser.parse_args())


if __name__ == "__main__":
    main()
