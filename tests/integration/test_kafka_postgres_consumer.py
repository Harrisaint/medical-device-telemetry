"""Exercise the real streaming consumer with isolated Kafka and PostgreSQL data."""

import json
import os
import subprocess
import sys
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from time import monotonic, sleep
from uuid import uuid4

import psycopg
import pytest
from confluent_kafka import OFFSET_INVALID, Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from psycopg import sql

from telemetry.simulator import Simulator, encode_event
from tests.process_helpers import captured_process, process_logs

BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
PARTITIONS = 3
EVENT_TIME = datetime(2026, 1, 1, tzinfo=UTC)
# Override only the final acknowledgment call. The record still uses real Kafka and PostgreSQL.
FAIL_ACK = """
from confluent_kafka import KafkaError, KafkaException
from telemetry import consumer

class FailBeforeAck(consumer.Consumer):
    def commit(self, *args, **kwargs):
        raise KafkaException(KafkaError(KafkaError._TIMED_OUT, 'injected before offset acknowledgment'))

consumer.Consumer = FailBeforeAck
raise SystemExit(consumer.main())
"""


@dataclass(frozen=True)
class Scenario:
    database: str
    topic: str
    group: str


def connect(database):
    return psycopg.connect(host="postgres", dbname=database, user=os.environ["POSTGRES_USER"],
                           password=os.environ["POSTGRES_PASSWORD"], connect_timeout=3, autocommit=True,
                           options="-c timezone=UTC -c statement_timeout=5000")


@contextmanager
def isolated_scenario():
    suffix = uuid4().hex
    staged = Scenario(f"phase3_{suffix}", f"phase3-test-{suffix}", f"phase3-group-{suffix}")
    name = sql.Identifier(staged.database)
    kafka = AdminClient({"bootstrap.servers": BROKER})
    with connect(os.environ["POSTGRES_DB"]) as control:
        control.execute(sql.SQL("CREATE DATABASE {}").format(name))
        try:
            with connect(staged.database) as database:
                database.execute(Path("sql/migrations/001_initial.sql").read_text(encoding="utf-8"))
            kafka.create_topics([NewTopic(staged.topic, PARTITIONS, 1)], request_timeout=10)[staged.topic].result(12)
            try:
                yield staged
            finally:
                kafka.delete_topics([staged.topic], request_timeout=10)[staged.topic].result(12)
        finally:
            control.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(name))


@pytest.fixture
def scenario():
    with isolated_scenario() as staged:
        yield staged


@contextmanager
def running_consumer(scenario, group=None, fail_ack=False, log_path=None):
    command = ["-c", FAIL_ACK] if fail_ack else ["-m", "telemetry.consumer"]
    env = {**os.environ, "KAFKA_TOPIC": scenario.topic, "POSTGRES_DB": scenario.database,
           "CONSUMER_GROUP_ID": group or scenario.group}
    with captured_process([sys.executable, *command], env=env, log_path=log_path) as process:
        yield process


def finish(process, expected_exit=0, terminate=False):
    if terminate:
        process.terminate()
    process.wait(timeout=35)
    logs = process_logs(process)
    assert process.returncode == expected_exit, logs
    messages = [json.loads(line) for line in logs.splitlines()]
    summary = next(message for message in messages if message["event"] == "consumer_finished")
    return summary, messages


def publish(topic, records):
    producer = Producer({"bootstrap.servers": BROKER, "enable.idempotence": True, "partitioner": "murmur2_random"})
    reports = []

    def on_delivery(error, message):
        reports.append((error, message.partition(), message.offset(), message.value()))

    for key, payload, partition in records:
        producer.produce(topic, key=key, value=payload, partition=partition, on_delivery=on_delivery)
    assert producer.flush(10) == 0
    assert len(reports) == len(records)
    assert all(report[0] is None for report in reports), reports
    return reports


def checkpoints(reports):
    expected = [OFFSET_INVALID] * PARTITIONS
    for _, partition, offset, _ in reports:
        expected[partition] = max(expected[partition], offset + 1)
    return expected


def committed_offsets(scenario, group=None):
    reader = Consumer({"bootstrap.servers": BROKER, "group.id": group or scenario.group,
                       "enable.auto.commit": False, "enable.auto.offset.store": False})
    try:
        partitions = [TopicPartition(scenario.topic, index) for index in range(PARTITIONS)]
        return [offset.offset for offset in reader.committed(partitions, timeout=5)]
    finally:
        reader.close()


def await_condition(predicate, message, process=None, timeout=25):
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        if process is not None and process.poll() is not None:
            logs = process_logs(process)
            pytest.fail(f"Consumer exited before {message}: {logs}")
        if predicate():
            return
        sleep(0.1)
    pytest.fail(f"Timed out waiting for {message}")


def table_counts(database):
    return database.execute("SELECT (SELECT count(*) FROM telemetry_events), "
                            "(SELECT count(*) FROM quarantined_events)").fetchone()


def counters(summary):
    return tuple(summary[key] for key in ("accepted", "duplicate", "rejected", "failed", "acknowledged"))


def test_delivery_duplicates_quarantine_and_replay(scenario):
    simulator = Simulator(seed=42)
    events = [simulator.next_event(EVENT_TIME) for _ in range(100)]
    records = [(event.device_id, encode_event(event), -1) for event in events]
    offset_timestamp = events[0].model_dump(mode="json")
    offset_timestamp["event_at"] = "2025-12-31T19:00:00-05:00"
    records[0] = (events[0].device_id, json.dumps(offset_timestamp).encode(), -1)
    bad_payloads = {
        b'{"broken":': "json_invalid",
        b"\xff\xfe": "json_invalid",
        encode_event(events[0], invalid=True): "motor_current_a",
    }
    delivery = records + records[:5] + [("invalid", payload, 0) for payload in bad_payloads]

    with connect(scenario.database) as database, running_consumer(scenario) as process:
        started = monotonic()
        reports = publish(scenario.topic, delivery)
        expected = checkpoints(reports)
        await_condition(lambda: table_counts(database) == (100, 3) and committed_offsets(scenario) == expected,
                        "100 telemetry rows, 3 quarantine rows, and offsets for all 108 deliveries", process)
        elapsed = monotonic() - started
        summary, _ = finish(process, terminate=True)
        assert counters(summary) == (100, 5, 3, 0, 108)
        assert sum(expected) == 108  # The fixture spreads records across all three partitions.

        assert set(database.execute("SELECT event_id FROM telemetry_events").fetchall()) == {(event.event_id,) for event in events}
        measured = database.execute(
            "SELECT event_at, temperature_c, motor_current_a, vibration_mm_s, ingested_at "
            "FROM telemetry_events WHERE event_id = %s", (events[0].event_id,)).fetchone()
        assert measured[:4] == (EVENT_TIME, events[0].temperature_c, events[0].motor_current_a, events[0].vibration_mm_s)
        assert measured[0].utcoffset().total_seconds() == 0 and measured[4] is not None

        rejects = database.execute("SELECT source_topic, source_partition, source_offset, raw_payload, reason, quarantined_at "
                                   "FROM quarantined_events").fetchall()
        assert {(topic, part, offset, payload) for topic, part, offset, payload, _, _ in rejects} == {
            (scenario.topic, part, offset, payload) for _, part, offset, payload in reports if payload in bad_payloads
        }
        assert all(bad_payloads[payload] in reason and timestamp is not None for _, _, _, payload, reason, timestamp in rejects)
        print(f"Live batch: 108 Kafka deliveries, 100 stored, 5 duplicates, 3 quarantined in {elapsed:.3f}s")

        replay_group = scenario.group + "-replay"
        with running_consumer(scenario, group=replay_group) as replay:
            await_condition(lambda: committed_offsets(scenario, replay_group) == expected, "full topic replay", replay)
            replay_summary, _ = finish(replay, terminate=True)
        assert counters(replay_summary) == (0, 108, 0, 0, 108)
        assert table_counts(database) == (100, 3)


def test_recover_after_database_commit_before_offset_ack(scenario):
    event = Simulator().next_event(EVENT_TIME)
    publish(scenario.topic, [(event.device_id, encode_event(event), 0)])
    with running_consumer(scenario, fail_ack=True) as faulted:
        summary, logs = finish(faulted, expected_exit=1)
    assert counters(summary) == (1, 0, 0, 1, 0)
    assert any(log["event"] == "offset_commit_failed" for log in logs)
    assert committed_offsets(scenario)[0] == OFFSET_INVALID

    with connect(scenario.database) as database, running_consumer(scenario) as recovery:
        assert table_counts(database) == (1, 0)
        await_condition(lambda: committed_offsets(scenario)[0] == 1, "recovered offset after replay", recovery)
        summary, _ = finish(recovery, terminate=True)
        assert counters(summary) == (0, 1, 0, 0, 1)
        assert table_counts(database) == (1, 0)


def test_database_outage_does_not_advance_group_and_can_resume(scenario):
    simulator = Simulator(device_count=1)
    records = [(event.device_id, encode_event(event), 0)
               for event in (simulator.next_event(EVENT_TIME) for _ in range(3))]
    with connect(os.environ["POSTGRES_DB"]) as control, running_consumer(scenario) as process:
        publish(scenario.topic, records[:1])
        await_condition(lambda: committed_offsets(scenario)[0] == 1, "initial acknowledged event", process)
        name = sql.Identifier(scenario.database)
        control.execute(sql.SQL("ALTER DATABASE {} ALLOW_CONNECTIONS false").format(name))
        try:
            control.execute("SELECT pg_terminate_backend(pid, 5000) FROM pg_stat_activity WHERE datname = %s",
                            (scenario.database,)).fetchall()
            publish(scenario.topic, records[1:])
            summary, logs = finish(process, expected_exit=1)
            assert counters(summary) == (1, 0, 0, 1, 1)
            assert sum(log["event"] == "database_retry" for log in logs) == 2
            assert committed_offsets(scenario)[0] == 1
        finally:
            control.execute(sql.SQL("ALTER DATABASE {} ALLOW_CONNECTIONS true").format(name))

    with connect(scenario.database) as database:
        assert table_counts(database) == (1, 0)
        with running_consumer(scenario) as recovery:
            await_condition(lambda: committed_offsets(scenario)[0] == 3, "recovery from the unchanged offset", recovery)
            summary, _ = finish(recovery, terminate=True)
        assert counters(summary) == (2, 0, 0, 0, 2)
        assert table_counts(database) == (3, 0)


def test_shutdown_finishes_active_record_without_acknowledging_next(scenario):
    simulator = Simulator(device_count=1)
    records = [(event.device_id, encode_event(event), 0)
               for event in (simulator.next_event(EVENT_TIME) for _ in range(2))]
    with connect(scenario.database) as locker, connect(scenario.database) as observer, running_consumer(scenario) as process:
        with locker.transaction():
            locker.execute("LOCK TABLE telemetry_events IN ACCESS EXCLUSIVE MODE")
            publish(scenario.topic, records)

            def insert_is_waiting():
                return observer.execute("SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE datname = %s "
                                        "AND application_name = 'telemetry-consumer' AND wait_event_type = 'Lock')",
                                        (scenario.database,)).fetchone()[0]

            await_condition(insert_is_waiting, "consumer insert waiting on a database lock", process)
            process.terminate()
        summary, _ = finish(process)
        assert summary["stopped"] is True
        assert counters(summary) == (1, 0, 0, 0, 1)
        assert committed_offsets(scenario)[0] == 1
        assert table_counts(observer) == (1, 0)

        with running_consumer(scenario) as recovery:
            await_condition(lambda: committed_offsets(scenario)[0] == 2, "remaining record after shutdown", recovery)
            resumed_summary, _ = finish(recovery, terminate=True)
        assert counters(resumed_summary) == (1, 0, 0, 0, 1)
        assert table_counts(observer) == (2, 0)


def test_group_rebalances_without_skipping_partitions(scenario):
    admin = AdminClient({"bootstrap.servers": BROKER})
    simulator = Simulator(seed=7)

    def publish_round():
        records = []
        for partition in range(PARTITIONS):
            event = simulator.next_event(EVENT_TIME)
            records.append((event.device_id, encode_event(event), partition))
        publish(scenario.topic, records)

    def has_two_assigned_members():
        group = admin.describe_consumer_groups([scenario.group], request_timeout=5)[scenario.group].result(6)
        assigned = [[part.partition for part in member.assignment.topic_partitions] for member in group.members]
        return len(assigned) == 2 and all(assigned) and sorted(sum(assigned, [])) == list(range(PARTITIONS))

    with connect(scenario.database) as database, running_consumer(scenario) as first:
        publish_round()
        await_condition(lambda: committed_offsets(scenario) == [1, 1, 1], "initial partition checkpoints", first)
        with running_consumer(scenario) as second:
            await_condition(has_two_assigned_members, "two consumers sharing the partitions", second)
            publish_round()
            await_condition(lambda: committed_offsets(scenario) == [2, 2, 2], "checkpoints with both members", second)
            first_summary, first_logs = finish(first, terminate=True)
            assert any(log["event"] == "partitions_revoked" for log in first_logs)
            publish_round()
            await_condition(lambda: committed_offsets(scenario) == [3, 3, 3], "checkpoints after a member left", second)
            second_summary, _ = finish(second, terminate=True)
    assert first_summary["acknowledged"] + second_summary["acknowledged"] == 9
    assert first_summary["failed"] == second_summary["failed"] == 0
    with connect(scenario.database) as database:
        assert table_counts(database) == (9, 0)
