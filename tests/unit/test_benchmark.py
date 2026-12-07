import importlib.util
import sys
import subprocess
from pathlib import Path
from uuid import UUID

sys.path.insert(0, str(Path('tests/integration').resolve()))
spec = importlib.util.spec_from_file_location('benchmark', 'tests/integration/benchmark.py')
benchmark = importlib.util.module_from_spec(spec)
spec.loader.exec_module(benchmark)


def test_equal_counts_do_not_hide_missing_and_unexpected_ids():
    expected = {UUID(int=1), UUID(int=2)}
    persisted = {UUID(int=2), UUID(int=3)}
    result = benchmark.reconcile_ids(expected, persisted)
    assert result['missing_events'] == result['unexpected_events'] == 1
    assert result['expected_id_set_sha256'] != result['persisted_id_set_sha256']


def test_reconciliation_is_order_independent_and_exact():
    ids = {UUID(int=1), UUID(int=2)}
    result = benchmark.reconcile_ids(ids, set(reversed(list(ids))))
    assert result['missing_events'] == result['unexpected_events'] == 0
    assert result['expected_id_set_sha256'] == result['persisted_id_set_sha256']


def test_benchmark_cli_launches_using_the_documented_file_path():
    result = subprocess.run([sys.executable, 'tests/integration/benchmark.py', '--help'],
                            capture_output=True, text=True, timeout=10)
    assert result.returncode == 0, result.stderr
    assert '--metadata' in result.stdout and '--output' in result.stdout
