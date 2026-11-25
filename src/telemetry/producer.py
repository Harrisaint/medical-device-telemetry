"""Publish synthetic telemetry and report broker delivery outcomes."""

import argparse
import json
import logging
import os
import signal
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from math import isfinite
from random import Random
from threading import Event
from time import monotonic
from uuid import UUID

from confluent_kafka import KafkaError, KafkaException, Message, Producer

from telemetry.simulator import Simulator, encode_event

LOGGER = logging.getLogger(__name__)
DELIVERY_TIMEOUT_MS = 8_000
FLUSH_TIMEOUT_SECONDS = 10
QUEUE_WAIT_SECONDS = 2


class JsonLogFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        return json.dumps({
            "timestamp": datetime.fromtimestamp(record.created, UTC).isoformat(),
            "level": record.levelname,
            "event": record.getMessage(),
            **getattr(record, "details", {}),
        })


def log_event(level: int, event: str, **details: object) -> None:
    LOGGER.log(level, event, extra={"details": details})


@dataclass
class DeliveryCounts:
    queued: int = 0
    acknowledged: int = 0
    failed: int = 0
    invalid_queued: int = 0

    def on_delivery(self, error: KafkaError | None, message: Message) -> None:
        if error is None:
            self.acknowledged += 1
            return
        self.failed += 1
        log_event(logging.ERROR, "delivery_failed", topic=message.topic(), partition=message.partition(),
                  device_id=(message.key() or b"").decode("utf-8"), error=error.str(), code=error.name())


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--device-count", type=int, default=10, help="number of devices (default: 10)")
    parser.add_argument("--rate", type=float, default=10.0, help="total events per second (default: 10)")
    parser.add_argument("--count", type=int, help="stop after this many events; omit to stream continuously")
    parser.add_argument("--seed", type=int, help="seed for readings and invalid-event selection")
    parser.add_argument("--invalid-rate", type=float, default=0.0, help="invalid-event probability, from 0 to 1")
    parser.add_argument("--run-id", type=UUID, help="reuse a UUID to reproduce event and procedure IDs")
    parser.add_argument("--start-at", type=datetime.fromisoformat, help="fixed ISO 8601 timestamp with offset")
    args = parser.parse_args(argv)

    if args.device_count < 1:
        parser.error("--device-count must be at least 1")
    if args.count is not None and args.count < 1:
        parser.error("--count must be at least 1")
    if not isfinite(args.rate) or args.rate <= 0 or not isfinite(1 / args.rate):
        parser.error("--rate must be a finite, positive events-per-second value with a finite interval")
    if not 0 <= args.invalid_rate <= 1:
        parser.error("--invalid-rate must be between 0 and 1")
    if args.start_at is not None:
        if args.start_at.utcoffset() is None:
            parser.error("--start-at must include Z or an explicit UTC offset")
        args.start_at = args.start_at.astimezone(UTC)
    return args


def enqueue(producer: Producer, topic: str, key: str, payload: bytes, counts: DeliveryCounts, stop: Event) -> bool:
    deadline = monotonic() + QUEUE_WAIT_SECONDS
    while not stop.is_set() and not counts.failed:
        try:
            producer.produce(topic, key=key.encode("utf-8"), value=payload, on_delivery=counts.on_delivery)
            return True
        except BufferError:
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise RuntimeError(f"Kafka producer queue remained full for {QUEUE_WAIT_SECONDS} seconds") from None
            producer.poll(min(0.2, remaining))
    return False


def publish(producer: Producer, topic: str, args: argparse.Namespace, stop: Event) -> int:
    simulator = Simulator(args.device_count, args.seed, args.run_id)
    invalid_random = Random(args.seed)
    counts = DeliveryCounts()
    started = monotonic()
    next_event_at = started
    interval = 1 / args.rate
    outstanding = 0
    failure = False
    log_event(logging.INFO, "producer_started", topic=topic, run_id=str(simulator.run_id),
              device_count=args.device_count, rate=args.rate, count=args.count, invalid_rate=args.invalid_rate)
    try:
        while not stop.is_set() and not counts.failed and (args.count is None or counts.queued < args.count):
            delay = next_event_at - monotonic()
            if delay > 0:
                producer.poll(min(delay, 0.2))
                continue

            event_at = datetime.now(UTC)
            if args.start_at is not None:
                event_at = args.start_at + timedelta(seconds=counts.queued * interval)
            event = simulator.next_event(event_at)
            invalid = invalid_random.random() < args.invalid_rate
            if not enqueue(producer, topic, event.device_id, encode_event(event, invalid), counts, stop):
                break
            counts.queued += 1
            counts.invalid_queued += invalid
            producer.poll(0)
            next_event_at = max(next_event_at + interval, monotonic())
    except (KafkaException, RuntimeError, OverflowError) as error:
        failure = True
        log_event(logging.ERROR, "publish_error", topic=topic, error=str(error))
    finally:
        try:
            outstanding = producer.flush(FLUSH_TIMEOUT_SECONDS)
        except KafkaException as error:
            failure = True
            log_event(logging.ERROR, "flush_error", topic=topic, error=str(error))

    success = not failure and counts.failed == 0 and outstanding == 0 and counts.queued == counts.acknowledged
    log_event(logging.INFO if success else logging.ERROR, "producer_finished", topic=topic,
              queued=counts.queued, acknowledged=counts.acknowledged, failed=counts.failed,
              invalid_queued=counts.invalid_queued, outstanding=outstanding, stopped=stop.is_set(),
              elapsed_seconds=round(monotonic() - started, 3), success=success)
    return 0 if success else 1


def main() -> int:
    args = parse_args()
    handler = logging.StreamHandler()
    handler.setFormatter(JsonLogFormatter())
    logging.basicConfig(level=logging.INFO, handlers=[handler])
    stop = Event()

    def request_stop(_signum, _frame):
        stop.set()

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)

    topic = os.environ.get("KAFKA_TOPIC", "telemetry.v1")
    try:
        producer = Producer({
            "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
            "client.id": "telemetry-producer",
            "enable.idempotence": True,
            "acks": "all",
            "partitioner": "murmur2_random",
            "message.timeout.ms": DELIVERY_TIMEOUT_MS,
        }, logger=logging.getLogger("librdkafka"))
    except KafkaException as error:
        log_event(logging.ERROR, "producer_initialization_failed", topic=topic, error=str(error))
        return 1
    return publish(producer, topic, args, stop)


if __name__ == "__main__":
    raise SystemExit(main())
