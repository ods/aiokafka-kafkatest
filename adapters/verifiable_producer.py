"""aiokafka implementation of Kafka's VerifiableProducer CLI."""

import argparse
import asyncio
import logging
import signal
from pathlib import Path

import aiokafka
from aiokafka import AIOKafkaProducer

from event_writer import EventWriter


MAX_PENDING = 1000


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-server", "--broker-list", required=True)
    parser.add_argument("--topic", required=True)
    parser.add_argument("--event-log", type=Path)
    parser.add_argument("--producer.config", "--command-config", dest="config", type=Path)
    parser.add_argument("--max-messages", type=int, default=-1)
    parser.add_argument("--throughput", type=int, default=-1)
    parser.add_argument("--acks", choices=["1", "-1", "all"], default="-1")
    parser.add_argument("--value-prefix", type=int)
    parser.add_argument("--repeating-keys", type=int)
    parser.add_argument("--message-create-time", type=int)
    args = parser.parse_args()
    if args.message_create_time is not None and args.message_create_time < 0:
        parser.error("--message-create-time must be nonnegative")
    if args.max_messages < -1:
        parser.error("--max-messages must be -1 or nonnegative")
    if args.throughput != -1 and args.throughput <= 0:
        parser.error("--throughput must be -1 or positive")
    if args.repeating_keys is not None and args.repeating_keys <= 0:
        parser.error("--repeating-keys must be positive")
    try:
        args.producer_options = producer_options(args)
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    return args


def producer_options(args):
    props = {}
    if args.config is not None:
        for line in args.config.read_text().splitlines():
            value = line.strip()
            if not value or value.startswith(("#", "!")):
                continue
            key, separator, value = value.partition("=")
            if not separator:
                raise ValueError(f"unsupported producer config line: {key}")
            props[key.strip()] = value.strip()

    options = {"bootstrap_servers": args.bootstrap_server}
    acks = props.pop("acks", args.acks)
    if acks not in ("1", "-1", "all"):
        raise ValueError("unsupported acks: acknowledged producer events require acks=1 or all")
    options["acks"] = 1 if acks == "1" else "all"
    idempotence = props.pop("enable.idempotence", "false").lower()
    if idempotence not in ("true", "false"):
        raise ValueError("enable.idempotence must be true or false")
    options["enable_idempotence"] = idempotence == "true"
    if props.pop("security.protocol", "PLAINTEXT") != "PLAINTEXT":
        raise ValueError("only PLAINTEXT is supported")
    if "request.timeout.ms" in props:
        options["request_timeout_ms"] = int(props.pop("request.timeout.ms"))
    if "compression.type" in props:
        compression = props.pop("compression.type")
        if compression not in ("none", "gzip"):
            raise ValueError(f"unsupported compression.type: {compression}")
        options["compression_type"] = None if compression == "none" else compression

    # The upstream idempotent profile sets an effectively unbounded retry count
    # and a five-request limit. aiokafka's native idempotent producer retries
    # until delivery and has fewer concurrent in-flight requests. Accept this
    # specific profile; an arbitrary Java retry limit has no native equivalent.
    if options["enable_idempotence"]:
        if props.get("retries") == "1000000":
            props.pop("retries")
        if props.get("max.in.flight.requests.per.connection") == "5":
            props.pop("max.in.flight.requests.per.connection")
    if props:
        raise ValueError(f"unsupported producer properties: {', '.join(sorted(props))}")
    return options


def send_error(emit, topic, key, value, error):
    emit("producer_send_error", topic=topic, key=key, value=value,
         exception=type(error).__name__, message=str(error))


async def report_delivery(delivery, emit, topic, key, value):
    try:
        metadata = await delivery
    except Exception as exc:
        send_error(emit, topic, key, value, exc)
    else:
        emit("producer_send_success", topic=metadata.topic, partition=metadata.partition,
             offset=metadata.offset, key=key, value=value)


async def produce(args):
    emit = EventWriter(args.event_log)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    producer = AIOKafkaProducer(**args.producer_options)
    pending = set()
    number = 0
    start_time = loop.time()
    timestamp = args.message_create_time
    try:
        await producer.start()
        emit("startup_complete", client="aiokafka", role="producer", version=aiokafka.__version__,
             message_create_time=args.message_create_time)
        next_send = loop.time()
        while not stop.is_set() and (args.max_messages == -1 or number < args.max_messages):
            value = str(number) if args.value_prefix is None else f"{args.value_prefix}.{number}"
            key = None if args.repeating_keys is None else str(number % args.repeating_keys)
            record_timestamp = timestamp
            if timestamp is not None:
                # Match the upstream VerifiableProducer timestamp progression.
                timestamp += int((loop.time() - start_time) * 1000)
            try:
                delivery = await producer.send(args.topic, value=value.encode(), key=None if key is None else key.encode(),
                                               timestamp_ms=record_timestamp)
            except Exception as exc:
                send_error(emit, args.topic, key, value, exc)
            else:
                pending.add(asyncio.create_task(report_delivery(delivery, emit, args.topic, key, value)))
            number += 1

            if len(pending) >= MAX_PENDING:
                done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
                for task in done:
                    task.result()
            if args.throughput > 0:
                next_send = max(next_send + 1 / args.throughput, loop.time())
                delay = next_send - loop.time()
                if delay > 0:
                    try:
                        await asyncio.wait_for(stop.wait(), timeout=delay)
                    except asyncio.TimeoutError:
                        pass
            else:
                await asyncio.sleep(0)
    finally:
        await producer.stop()
        await asyncio.gather(*pending)
    emit("shutdown_complete")


def main():
    logging.basicConfig(level=logging.INFO)
    asyncio.run(produce(parse_args()))


if __name__ == "__main__":
    main()
