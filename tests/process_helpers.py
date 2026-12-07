"""File-backed child logs avoid pipe backpressure during long integration runs."""

import subprocess
from contextlib import contextmanager
from tempfile import TemporaryFile


@contextmanager
def captured_process(command, *, log_path=None, **kwargs):
    stream = open(log_path, "w+", encoding="utf-8") if log_path else TemporaryFile(mode="w+t", encoding="utf-8")
    with stream:
        process = subprocess.Popen(command, stderr=stream, text=True, **kwargs)
        process.captured_stderr = stream
        try:
            yield process
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)


def process_logs(process):
    process.captured_stderr.flush()
    process.captured_stderr.seek(0)
    return process.captured_stderr.read()
