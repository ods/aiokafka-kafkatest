"""Minimal aiokafka implementation of Kafka's VerifiableConsumer CLI."""

import argparse
import asyncio
import json
import logging
import signal
from pathlib import Path

import aiokafka
from aiokafka import AIOKafkaConsumer, ConsumerRebalanceListener
from aiokafka.coordinator.assignors.range import RangePartitionAssignor
from aiokafka.errors import KafkaError


RANGE_ASSIGNOR = "org.apache.kafka.clients.consumer.RangeAssignor"


class EventWriter:
    def __init__(self, path):
        self.path = path

    def __call__(self, name, **fields):
        line = json.dumps({"name": name, **fields})
        print(line, flush=True)
        if self.path is not None:
            with self.path.open("a") as events:
                events.write(line + "\n")


def partition_data(tp):
    return {"topic": tp.topic, "partition": tp.partition}


class RebalanceEvents(ConsumerRebalanceListener):
    def __init__(self, commit_lock, emit):
        self.commit_lock = commit_lock
        self.emit = emit

    async def on_partitions_revoked(self, revoked):
        # The verifiable client contract requires the result of an in-flight
        # explicit commit to be reported before the corresponding revocation.
        async with self.commit_lock:
            self.emit("partitions_revoked", partitions=[partition_data(tp) for tp in sorted(revoked)])

    async def on_partitions_assigned(self, assigned):
        self.emit("partitions_assigned", partitions=[partition_data(tp) for tp in sorted(assigned)])


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-server", "--broker-list", required=True)
    parser.add_argument("--topic", required=True)
    parser.add_argument("--group-id", required=True)
    parser.add_argument("--event-log", type=Path)
    parser.add_argument("--group-protocol", choices=["classic"], default="classic")
    parser.add_argument("--assignment-strategy", choices=[RANGE_ASSIGNOR], default=RANGE_ASSIGNOR)
    parser.add_argument("--reset-policy", choices=["earliest", "latest", "none"], default="earliest")
    parser.add_argument("--session-timeout", type=int)
    parser.add_argument("--max-messages", type=int, default=-1)
    parser.add_argument("--consumer.config", "--command-config", dest="config", type=Path)
    args = parser.parse_args()

    # The first tests use an empty properties file with plaintext connections.
    # Reject configs we cannot faithfully translate instead of silently ignoring them.
    if args.config is not None:
        for line in args.config.read_text().splitlines():
            value = line.strip()
            if value and not value.startswith(("#", "!")) and value != "security.protocol=PLAINTEXT":
                parser.error(f"unsupported consumer property: {value.partition('=')[0]}")
    if args.max_messages < -1:
        parser.error("--max-messages must be -1 or nonnegative")
    return args


async def consume(args):
    emit = EventWriter(args.event_log)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    options = {
        "bootstrap_servers": args.bootstrap_server,
        "group_id": args.group_id,
        "auto_offset_reset": args.reset_policy,
        "enable_auto_commit": False,
        "partition_assignment_strategy": (RangePartitionAssignor,),
    }
    if args.session_timeout is not None:
        options["session_timeout_ms"] = args.session_timeout

    consumer = AIOKafkaConsumer(**options)
    commit_lock = asyncio.Lock()
    remaining = args.max_messages
    try:
        await consumer.start()
        emit("startup_complete", client="aiokafka", version=aiokafka.__version__)
        consumer.subscribe([args.topic], listener=RebalanceEvents(commit_lock, emit))

        while not stop.is_set() and remaining != 0:
            batches = await consumer.getmany(
                timeout_ms=500, max_records=min(remaining, 1000) if remaining > 0 else 1000
            )
            if not batches:
                continue

            async with commit_lock:
                offsets = {}
                summaries = []
                count = 0
                for tp, records in batches.items():
                    if not records:
                        continue
                    offsets[tp] = records[-1].offset + 1
                    count += len(records)
                    summaries.append({
                        **partition_data(tp),
                        "minOffset": records[0].offset,
                        "maxOffset": records[-1].offset,
                        "count": len(records),
                    })
                if not count:
                    continue

                emit("records_consumed", partitions=summaries, count=count)
                committed = [{**partition_data(tp), "offset": offset} for tp, offset in offsets.items()]
                try:
                    await consumer.commit(offsets)
                except KafkaError as exc:
                    emit("offsets_committed", success=False, error=str(exc), offsets=committed)
                else:
                    emit("offsets_committed", success=True, offsets=committed)

            if remaining > 0:
                remaining -= count
    finally:
        await consumer.stop()
    emit("shutdown_complete")


def main():
    logging.basicConfig(level=logging.INFO)
    asyncio.run(consume(parse_args()))


if __name__ == "__main__":
    main()
