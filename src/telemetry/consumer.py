"""Persist Kafka telemetry before acknowledging each record's offset."""

import logging
import os
import signal
from dataclasses import asdict, dataclass
from threading import Event
from time import sleep

import psycopg
from confluent_kafka import Consumer, KafkaException, Message, TopicPartition
from pydantic import ValidationError

from telemetry.log import configure_logging, log_event
from telemetry.schema import TelemetryEvent
from telemetry.storage import PostgresWriter, QuarantinedEvent, SourcePosition

DATABASE_ATTEMPTS = 3
RETRYABLE_DATABASE_ERRORS = (psycopg.OperationalError, psycopg.errors.QueryCanceled, psycopg.errors.LockNotAvailable)


@dataclass
class ProcessingCounts:
    accepted: int = 0
    duplicate: int = 0
    rejected: int = 0
    failed: int = 0
    acknowledged: int = 0


def validate_record(payload: bytes | None, source: SourcePosition) -> TelemetryEvent | QuarantinedEvent:
    if payload is None:
        return QuarantinedEvent(source, payload, "Kafka record has a null value")
    try:
        return TelemetryEvent.model_validate_json(payload)
    except ValidationError as error:
        return QuarantinedEvent(source, payload, error.json(include_input=False, include_context=False, include_url=False))


def persist_with_retry(writer: PostgresWriter, event: TelemetryEvent | QuarantinedEvent, source: SourcePosition) -> bool:
    for attempt in range(1, DATABASE_ATTEMPTS):
        try:
            return writer.persist(event)
        except RETRYABLE_DATABASE_ERRORS as error:
            writer.close()
            delay = 0.5 * 2 ** (attempt - 1)
            log_event(logging.WARNING, "database_retry", **asdict(source), attempt=attempt,
                      retry_in_seconds=delay, error=type(error).__name__, sqlstate=error.sqlstate)
            sleep(delay)
    return writer.persist(event)


def process_record(consumer: Consumer, writer: PostgresWriter, message: Message, counts: ProcessingCounts) -> bool:
    source = SourcePosition(message.topic(), message.partition(), message.offset())
    coordinates = asdict(source)
    event = validate_record(message.value(), source)
    try:
        inserted = persist_with_retry(writer, event, source)
    except psycopg.Error as error:
        counts.failed += 1
        log_event(logging.ERROR, "database_write_failed", **coordinates,
                  error=type(error).__name__, sqlstate=error.sqlstate)
        return False

    if not inserted:
        counts.duplicate += 1
    elif isinstance(event, QuarantinedEvent):
        counts.rejected += 1
        log_event(logging.WARNING, "event_quarantined", **coordinates)
    else:
        counts.accepted += 1

    # Synchronous message commits store the record's offset plus one for its partition.
    try:
        committed = consumer.commit(message=message, asynchronous=False)
        if not committed:
            raise RuntimeError("Kafka returned no offset acknowledgment")
        for partition in committed:
            if partition.error is not None:
                raise KafkaException(partition.error)
    except (KafkaException, RuntimeError) as error:
        counts.failed += 1
        log_event(logging.ERROR, "offset_commit_failed", **coordinates, error=str(error))
        return False

    counts.acknowledged += 1
    if counts.acknowledged % 100 == 0:
        log_event(logging.INFO, "consumer_progress", **coordinates, **asdict(counts))
    return True


def log_rebalance(event: str, partitions: list[TopicPartition]) -> None:
    log_event(logging.INFO, event, partitions=[{"topic": part.topic, "partition": part.partition} for part in partitions])


def consume(consumer: Consumer, writer: PostgresWriter, topic: str, group_id: str, stop: Event) -> int:
    counts = ProcessingCounts()
    success = False
    log_event(logging.INFO, "consumer_started", topic=topic, group_id=group_id)
    try:
        # The client handles assignment. A rebalance callback never commits offsets.
        consumer.subscribe(
            [topic],
            on_assign=lambda _consumer, partitions: log_rebalance("partitions_assigned", partitions),
            on_revoke=lambda _consumer, partitions: log_rebalance("partitions_revoked", partitions),
            on_lost=lambda _consumer, partitions: log_rebalance("partitions_lost", partitions),
        )
        while not stop.is_set():
            message = consumer.poll(0.25)
            if stop.is_set():
                break
            if message is None:
                continue
            error = message.error()
            if error is not None:
                log_event(logging.ERROR if error.fatal() else logging.WARNING,
                          "kafka_poll_error", topic=topic, error=error.str(), code=error.name())
                if error.fatal():
                    return 1
                continue
            if not process_record(consumer, writer, message, counts):
                return 1
        success = True
        return 0
    except KafkaException as error:
        log_event(logging.ERROR, "consumer_error", topic=topic, error=str(error))
        return 1
    finally:
        try:
            consumer.close()
        finally:
            writer.close()
            log_event(logging.INFO if success else logging.ERROR, "consumer_finished", topic=topic,
                      group_id=group_id, stopped=stop.is_set(), success=success, **asdict(counts))


def main() -> int:
    configure_logging()
    stop = Event()

    def request_stop(_signum, _frame):
        stop.set()

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)
    topic = os.getenv("KAFKA_TOPIC", "telemetry.v1")
    group_id = os.getenv("CONSUMER_GROUP_ID", "telemetry-postgres-v1")
    if not os.getenv("POSTGRES_PASSWORD"):
        log_event(logging.ERROR, "consumer_configuration_error", error="POSTGRES_PASSWORD is required")
        return 1
    try:
        consumer = Consumer({
            "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
            "group.id": group_id,
            "client.id": "telemetry-consumer",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "partition.assignment.strategy": "cooperative-sticky",
            "socket.timeout.ms": 10_000,
        }, logger=logging.getLogger("librdkafka"))
    except KafkaException as error:
        log_event(logging.ERROR, "consumer_configuration_error", error=str(error))
        return 1
    return consume(consumer, PostgresWriter(), topic, group_id, stop)


if __name__ == "__main__":
    raise SystemExit(main())
