"""Assigned-partition implementation of Kafka's TransactionalMessageCopier CLI."""

import argparse
import asyncio
import datetime
import json
import logging
import os
from pathlib import Path
import random
import signal

import aiokafka
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.errors import KafkaError, ProducerFenced

from event_writer import EventWriter


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("broker-list", "transactional-id", "consumer-group", "input-topic", "output-topic"):
        parser.add_argument(f"--{arg}", required=True)
    parser.add_argument("--event-log", type=Path, required=True)
    parser.add_argument("--input-partition", type=int, required=True)
    parser.add_argument("--transaction-size", type=int, default=200)
    parser.add_argument("--transaction-timeout", type=int, default=60000)
    parser.add_argument("--max-messages", type=int, default=-1)
    parser.add_argument("--enable-random-aborts", action="store_true")
    args = parser.parse_args()
    if args.input_partition < 0 or args.transaction_size <= 0 or args.transaction_timeout <= 0 or args.max_messages < -1:
        parser.error("invalid partition, transaction size, transaction timeout or message cap")
    return args


def progress(args, stage, consumed, remaining):
    print(json.dumps({"transactionalId": args.transactional_id, "stage": stage,
                      "time": datetime.datetime.now().strftime("%Y/%m/%d %H:%M:%S:%f")[:-3],
                      "totalProcessed": consumed, "consumed": consumed, "remaining": remaining}), flush=True)


async def verified_group_offset(consumer, partition, expected, *, allow_missing=False):
    # EndTxn may return before its offset marker becomes visible. A stale
    # earlier offset can catch up, but a position beyond the last commit is
    # an error (for example if an aborted transaction committed its offsets).
    async def read_offset():
        while True:
            offset = await consumer.committed(partition)
            if offset is None and allow_missing:
                offset = (await consumer.beginning_offsets([partition]))[partition]
            if offset == expected:
                return offset
            if offset is not None and offset > expected:
                raise ValueError(f"Group offset {offset} advanced beyond committed position {expected}")
            await asyncio.sleep(0.1)

    return await asyncio.wait_for(read_offset(), timeout=30)


async def abort_and_rewind(producer, consumer, partition, committed_offset, next_offset, reason, count, emit):
    await producer.abort_transaction()
    offset = await verified_group_offset(consumer, partition, committed_offset, allow_missing=True)
    consumer.seek(partition, offset)
    emit("transaction_aborted", upstream=False, offset=next_offset, reason=reason, count=count, rewound_offset=offset)
    return offset


async def copy_batch(args, producer, consumer, partition, records, stop, emit, committed_offset):
    """Return the new committed position, or rewind after a confirmed abort."""
    next_offset = records[-1].offset + 1
    await producer.begin_transaction()
    pending = []
    try:
        for record in records:
            pending.append(await producer.send(args.output_topic, key=record.key, value=record.value,
                                               partition=record.partition))
        await asyncio.gather(*pending)
        await producer.send_offsets_to_transaction({partition: next_offset}, args.consumer_group)
        emit("transaction_offsets_staged", upstream=False, offset=next_offset, count=len(records))
    except ProducerFenced:
        raise
    except KafkaError as exc:
        # A failed send/offset staging may be recoverable if abort succeeds.
        # Never replay a batch after an ambiguous commit result.
        logging.warning("Aborting after transaction preparation failed: %s", exc)
        return await abort_and_rewind(producer, consumer, partition, committed_offset, next_offset,
                                      "error", len(records), emit)
    finally:
        # Retrieve delivery errors even if enqueueing failed before gather.
        await asyncio.gather(*pending, return_exceptions=True)

    if stop.is_set() or (args.enable_random_aborts and random.randrange(3) == 0):
        return await abort_and_rewind(producer, consumer, partition, committed_offset, next_offset,
                                      "shutdown" if stop.is_set() else "random", len(records), emit)

    emit("transaction_commit_started", upstream=False, offset=next_offset, count=len(records))
    await producer.commit_transaction()
    emit("transaction_committed", upstream=False, offset=next_offset, count=len(records))
    return next_offset


async def copy_messages(args):
    emit = EventWriter(args.event_log)
    partition = TopicPartition(args.input_topic, args.input_partition)
    producer = AIOKafkaProducer(bootstrap_servers=args.broker_list, transactional_id=args.transactional_id,
                                transaction_timeout_ms=args.transaction_timeout, request_timeout_ms=30000,
                                max_batch_size=512)
    consumer = AIOKafkaConsumer(bootstrap_servers=args.broker_list, group_id=args.consumer_group,
                                enable_auto_commit=False, isolation_level="read_committed", auto_offset_reset="earliest",
                                max_poll_records=args.transaction_size, session_timeout_ms=10000,
                                max_poll_interval_ms=180000)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    consumed = 0
    remaining = -1
    try:
        # Initialize the transactional producer first, so a previous incarnation
        # is fenced before we resolve the input group's committed position.
        await producer.start()
        consumer.assign([partition])
        await consumer.start()
        # Resolve the position from Kafka after initializing the producer.
        # This also handles a crash after a commit but before reporting progress.
        committed_offset = await consumer.committed(partition)
        if committed_offset is None:
            committed_offset = (await consumer.beginning_offsets([partition]))[partition]
        consumer.seek(partition, committed_offset)
        target = (await consumer.end_offsets([partition]))[partition]
        if args.max_messages >= 0:
            target = min(target, committed_offset + args.max_messages)
        remaining = max(0, target - committed_offset)
        emit("startup_complete", upstream=False, client="aiokafka", role="transactional_copier",
             version=aiokafka.__version__, transactional_id=args.transactional_id, group_id=args.consumer_group,
             input_topic=args.input_topic, input_partition=args.input_partition, output_topic=args.output_topic,
             isolation_level="read_committed", auto_commit=False, start_offset=committed_offset,
             end_offset=target, pid=os.getpid())
        while remaining and not stop.is_set():
            progress(args, "ProcessLoop", consumed, remaining)
            batches = await consumer.getmany(partition, timeout_ms=200,
                                            max_records=min(remaining, args.transaction_size))
            records = batches.get(partition, [])
            if not records:
                continue
            # The upstream assigned-partition workload seeds contiguous records.
            # Fail explicitly if a different input would invalidate its counts.
            if any(record.offset != committed_offset + index for index, record in enumerate(records)):
                raise ValueError("transactional copier requires contiguous input offsets")
            new_offset = await copy_batch(args, producer, consumer, partition, records, stop, emit, committed_offset)
            consumed += new_offset - committed_offset
            committed_offset = new_offset
            remaining = target - committed_offset
        if remaining == 0:
            offset = await verified_group_offset(consumer, partition, committed_offset)
            emit("committed_offset_verified", upstream=False, offset=offset)
    finally:
        try:
            await producer.stop()
        finally:
            await consumer.stop()
    # An exception must never emit a successful completion to Ducktape.
    emit("shutdown_complete", upstream=False, consumed=consumed, remaining=remaining)
    progress(args, "ShutdownComplete", consumed, remaining)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(copy_messages(parse_args()))
