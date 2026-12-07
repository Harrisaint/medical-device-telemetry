import sys

import pytest

from tests.process_helpers import captured_process, process_logs


def test_child_can_write_more_than_pipe_capacity(tmp_path):
    log = tmp_path / 'consumer.log'
    with captured_process([sys.executable, '-c', "import sys; sys.stderr.write('x' * 2000000)"], log_path=log) as process:
        assert process.wait(timeout=10) == 0
        assert len(process_logs(process)) == 2000000
    assert log.stat().st_size == 2000000


def test_child_is_reaped_when_parent_work_fails():
    with pytest.raises(RuntimeError, match='injected'):
        with captured_process([sys.executable, '-c', 'import time; time.sleep(120)']) as process:
            raise RuntimeError('injected parent failure')
    assert process.poll() is not None
