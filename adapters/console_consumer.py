"""Plaintext console consumer for Kafka's record-validation scenarios."""

import argparse
import asyncio
import logging
import signal
from pathlib import Path

import aiokafka
from aiokafka import AIOKafkaConsumer
from event_writer import EventWriter
from verifiable_consumer import AutoCommitEvidence


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--event-log", type=Path, required=True)
    parser.add_argument("--bootstrap-server", required=True)
    parser.add_argument("--topic", required=True)
    parser.add_argument("--consumer.config", dest="config", type=Path, required=True)
    parser.add_argument("--isolation-level", choices=["read_uncommitted", "read_committed"], required=True)
    parser.add_argument("--from-beginning", action="store_true", required=True)
    parser.add_argument("--timeout-ms", type=int)
    parser.add_argument("--formatter", choices=["org.apache.kafka.tools.consumer.LoggingMessageFormatter"], required=True)
    parser.add_argument("--property", choices=["print.partition=true"], action="append", default=[])
    parser.add_argument("--consumer-property", action="append", default=[])
    parser.add_argument("--enable-systest-events", action="store_true")
    args = parser.parse_args()
    args.print_partition = "print.partition=true" in args.property
    props = {}
    for line in args.config.read_text().splitlines() + args.consumer_property:
        line = line.strip()
        if line and not line.startswith(("#", "!")):
            key, separator, value = line.partition("=")
            if not separator:
                parser.error(f"unsupported consumer property: {line}")
            props[key.strip()] = value.strip()
    if props.pop("security.protocol", "PLAINTEXT") != "PLAINTEXT" or props.pop("group.protocol", "classic") != "classic":
        parser.error("only plaintext classic groups are supported")
    args.group_id = props.pop("group.id", None)
    args.client_id = props.pop("client.id", "console-consumer")
    if not args.group_id or props or (args.timeout_ms is not None and args.timeout_ms <= 0):
        parser.error(f"unsupported console configuration: {sorted(props)}")
    return args


async def consume(args):
    emit = EventWriter(args.event_log)
    coordinator_log = logging.getLogger("aiokafka.consumer.group_coordinator")
    coordinator_log.addHandler(AutoCommitEvidence(emit))
    coordinator_log.setLevel(logging.DEBUG)
    consumer = AIOKafkaConsumer(args.topic, bootstrap_servers=args.bootstrap_server, group_id=args.group_id,
                                client_id=args.client_id, auto_offset_reset="earliest", enable_auto_commit=True,
                                isolation_level=args.isolation_level)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    try:
        await consumer.start()
        emit("startup_complete", upstream=False, client="aiokafka", role="consumer", version=aiokafka.__version__,
             group_id=args.group_id, isolation_level=args.isolation_level)
        deadline = None if args.timeout_ms is None else loop.time() + args.timeout_ms / 1000
        while not stop.is_set() and (deadline is None or loop.time() < deadline):
            batches = await consumer.getmany(timeout_ms=500, max_records=1000)
            count = 0
            for records in batches.values():
                for record in records:
                    value = record.value.decode("utf-8")
                    if args.print_partition:
                        value = f"Partition:{record.partition}\t{value}"
                    print(value, flush=True)
                    count += 1
            if count:
                emit("records_consumed", upstream=False, count=count)
                if args.timeout_ms is not None:
                    deadline = loop.time() + args.timeout_ms / 1000
    finally:
        await consumer.stop()
    emit("shutdown_complete", upstream=False)
    if args.enable_systest_events:
        print("shutdown_complete", flush=True)


def main():
    logging.basicConfig(level=logging.INFO)
    asyncio.run(consume(parse_args()))


if __name__ == "__main__":
    main()
