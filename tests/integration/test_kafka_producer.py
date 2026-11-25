"""Exercise the producer CLI against a running Kafka broker using temporary topics."""

import json
import os
import subprocess
import sys
from time import monotonic
from uuid import uuid4

import pytest
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from pydantic import ValidationError

from telemetry.schema import TelemetryEvent

BROKER = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
PARTITIONS = 3


@pytest.fixture
def topic():
    name = f"phase2-test-{uuid4().hex}"
    admin = AdminClient({"bootstrap.servers": BROKER})
    admin.create_topics([NewTopic(name, PARTITIONS, 1)], request_timeout=10)[name].result(timeout=12)
    try:
        yield name
    finally:
        admin.delete_topics([name], request_timeout=10)[name].result(timeout=12)


@pytest.fixture
def reader():
    consumer = Consumer({
        "bootstrap.servers": BROKER,
        "group.id": f"phase2-read-{uuid4().hex}",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
    })
    try:
        yield consumer
    finally:
        consumer.close()


def run_producer(topic, *args):
    return subprocess.run(
        [sys.executable, "-m", "telemetry.producer", *args],
        env={**os.environ, "KAFKA_TOPIC": topic},
        capture_output=True,
        text=True,
        timeout=20,
    )


def summary(logs):
    events = [json.loads(line) for line in logs.splitlines()]
    return next(event for event in events if event["event"] == "producer_finished")


def high_offsets(reader, topic):
    return [reader.get_watermark_offsets(TopicPartition(topic, index), timeout=5)[1] for index in range(PARTITIONS)]


def read_records(reader, topic, start, count):
    reader.assign([TopicPartition(topic, index, offset) for index, offset in enumerate(start)])
    assert sum(end - begin for begin, end in zip(start, high_offsets(reader, topic), strict=True)) == count
    records = []
    deadline = monotonic() + 10
    while len(records) < count and monotonic() < deadline:
        message = reader.poll(0.25)
        if message is not None:
            assert message.error() is None, message.error()
            records.append(message)
    assert len(records) == count
    return records


def test_live_delivery_and_two_publish_rates(topic, reader):
    count = 20
    offsets = [0] * PARTITIONS
    event_ids = set()
    observed = {}
    for rate in (4, 20):
        result = run_producer(topic, "--count", str(count), "--rate", str(rate), "--seed", "42")
        assert result.returncode == 0, result.stderr
        report = summary(result.stderr)
        assert report["queued"] == report["acknowledged"] == count
        assert report["failed"] == report["outstanding"] == 0
        records = read_records(reader, topic, offsets, count)
        offsets = high_offsets(reader, topic)
        partitions_by_device = {}
        device_counts = {}
        for message in records:
            event = TelemetryEvent.model_validate_json(message.value())
            assert message.key().decode("utf-8") == event.device_id
            assert event.event_id not in event_ids
            event_ids.add(event.event_id)
            assert partitions_by_device.setdefault(event.device_id, message.partition()) == message.partition()
            device_counts[event.device_id] = device_counts.get(event.device_id, 0) + 1
        assert device_counts == {f"robot-{index:03d}": 2 for index in range(1, 11)}
        assert len(set(partitions_by_device.values())) > 1
        timestamps = [record.timestamp()[1] for record in records]
        span = (max(timestamps) - min(timestamps)) / 1000
        expected = (count - 1) / rate
        assert span == pytest.approx(expected, rel=0.35, abs=0.3)
        observed[rate] = span
        print(f"{rate} events/s configured: {count} acknowledged, 10 devices, {span:.3f}s Kafka timestamp span")
    assert observed[4] > 2 * observed[20]


def test_injected_payloads_reach_kafka_with_keys(topic, reader):
    result = run_producer(topic, "--count", "3", "--device-count", "3", "--seed", "42", "--invalid-rate", "1")
    assert result.returncode == 0, result.stderr
    report = summary(result.stderr)
    assert report["acknowledged"] == report["invalid_queued"] == 3
    for record in read_records(reader, topic, [0] * PARTITIONS, 3):
        assert record.key().decode("utf-8") == json.loads(record.value())["device_id"]
        with pytest.raises(ValidationError, match="motor_current_a"):
            TelemetryEvent.model_validate_json(record.value())


def test_continuous_producer_flushes_on_sigterm(topic, reader):
    with subprocess.Popen(
        [sys.executable, "-m", "telemetry.producer", "--seed", "42", "--rate", "20"],
        env={**os.environ, "KAFKA_TOPIC": topic},
        stderr=subprocess.PIPE,
        text=True,
    ) as process:
        try:
            reader.assign([TopicPartition(topic, index, 0) for index in range(PARTITIONS)])
            message = reader.poll(10)
            assert message is not None and message.error() is None
            process.terminate()
            _, logs = process.communicate(timeout=15)
        finally:
            if process.poll() is None:
                process.kill()
                process.communicate(timeout=5)
    assert process.returncode == 0, logs
    report = summary(logs)
    assert report["stopped"] is True
    assert report["queued"] == report["acknowledged"] == sum(high_offsets(reader, topic))
    assert report["queued"] > 0
    assert report["failed"] == report["outstanding"] == 0


def test_missing_topic_reports_delivery_failure():
    result = run_producer(f"phase2-missing-{uuid4().hex}", "--count", "1")
    assert result.returncode == 1, result.stderr
    report = summary(result.stderr)
    assert report["queued"] == report["failed"] == 1
    assert report["acknowledged"] == report["outstanding"] == 0
    assert "delivery_failed" in result.stderr
