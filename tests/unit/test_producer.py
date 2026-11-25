from threading import Event

import pytest

from telemetry.producer import FLUSH_TIMEOUT_SECONDS, parse_args, publish


class BufferedProducer:
    def __init__(self):
        self.pending = []
        self.flushed = False
        self.full_once = True

    def produce(self, topic, *, key, value, on_delivery):
        if self.full_once:
            self.full_once = False
            raise BufferError("queue full")
        self.pending.append(on_delivery)

    def poll(self, timeout):
        return 0

    def flush(self, timeout):
        assert timeout == FLUSH_TIMEOUT_SECONDS
        self.flushed = True
        for on_delivery in self.pending:
            on_delivery(None, None)
        return 0


def test_retries_full_queue_and_waits_for_final_ack():
    producer = BufferedProducer()
    assert publish(producer, "test", parse_args(["--count", "1"]), Event()) == 0
    assert producer.flushed
    assert producer.pending


def test_nonempty_queue_after_flush_is_a_failure():
    producer = BufferedProducer()
    producer.flush = lambda timeout: 1
    assert publish(producer, "test", parse_args(["--count", "1"]), Event()) == 1


@pytest.mark.parametrize("argv", [
    ["--device-count", "0"], ["--count", "0"], ["--rate", "0"], ["--rate", "inf"],
    ["--invalid-rate", "nan"], ["--invalid-rate", "1.1"], ["--start-at", "2026-01-01T00:00:00"],
])
def test_invalid_parameters_exit_with_usage(argv, capsys):
    with pytest.raises(SystemExit) as error:
        parse_args(argv)
    assert error.value.code == 2
    assert argv[0] in capsys.readouterr().err
