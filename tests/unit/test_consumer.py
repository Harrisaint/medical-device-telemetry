from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import Mock

import psycopg
from confluent_kafka import KafkaError

from telemetry import consumer
from telemetry.simulator import Simulator, encode_event
from telemetry.storage import QuarantinedEvent, SourcePosition


def record(payload):
    return SimpleNamespace(topic=lambda: "test", partition=lambda: 2, offset=lambda: 17, value=lambda: payload)


def test_validation_preserves_original_bytes_and_omits_input_from_reason():
    source = SourcePosition("test", 2, 17)
    payload = b'{"device_id":"original-input"'
    invalid = consumer.validate_record(payload, source)
    assert isinstance(invalid, QuarantinedEvent)
    assert invalid.payload == payload and invalid.source == source
    assert '"type":"json_invalid"' in invalid.reason and "original-input" not in invalid.reason
    assert consumer.validate_record(None, source).payload is None


def test_persist_finishes_before_offset_commit():
    fake = Mock()
    fake.persist.return_value = True
    fake.commit.return_value = [SimpleNamespace(error=None)]
    body = encode_event(Simulator().next_event(datetime.now(UTC)))
    message = record(body)
    counts = consumer.ProcessingCounts()
    assert consumer.process_record(fake, fake, message, counts)
    assert [call[0] for call in fake.mock_calls] == ["persist", "commit"]
    fake.commit.assert_called_once_with(message=message, asynchronous=False)
    assert counts == consumer.ProcessingCounts(accepted=1, acknowledged=1)


def test_database_retries_do_not_commit_on_exhaustion(monkeypatch):
    delay = Mock()
    monkeypatch.setattr(consumer, "sleep", delay)
    kafka = Mock()
    writer = Mock()
    writer.persist.side_effect = psycopg.OperationalError("unavailable")
    counts = consumer.ProcessingCounts()
    assert not consumer.process_record(kafka, writer, record(b"bad json"), counts)
    assert writer.persist.call_count == 3
    assert [call.args for call in delay.call_args_list] == [(0.5,), (1.0,)]
    kafka.commit.assert_not_called()
    assert counts == consumer.ProcessingCounts(failed=1)


def test_retries_can_recover_and_commit(monkeypatch):
    monkeypatch.setattr(consumer, "sleep", Mock())
    kafka = Mock()
    kafka.commit.return_value = [SimpleNamespace(error=None)]
    writer = Mock()
    writer.persist.side_effect = [psycopg.OperationalError("disconnect"), True]
    counts = consumer.ProcessingCounts()
    assert consumer.process_record(kafka, writer, record(b"bad json"), counts)
    writer.close.assert_called_once()
    kafka.commit.assert_called_once()
    assert counts == consumer.ProcessingCounts(rejected=1, acknowledged=1)


def test_partition_level_offset_error_is_a_processing_failure():
    kafka = Mock()
    kafka.commit.return_value = [SimpleNamespace(error=KafkaError(KafkaError._TIMED_OUT))]
    writer = Mock()
    writer.persist.return_value = False
    counts = consumer.ProcessingCounts()
    assert not consumer.process_record(kafka, writer, record(b"bad json"), counts)
    assert counts == consumer.ProcessingCounts(duplicate=1, failed=1)
