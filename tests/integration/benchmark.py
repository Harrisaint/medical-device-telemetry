"""Measure an isolated finite batch; reconcile identities and partition checkpoints."""

import argparse
import hashlib
import importlib.metadata
import json
import platform
import sys
from datetime import UTC, datetime
from math import isfinite
from pathlib import Path
from time import monotonic
from uuid import uuid4, uuid5

from confluent_kafka import Consumer, TopicPartition, libversion

from tests.process_helpers import captured_process, process_logs
from test_kafka_postgres_consumer import (
    BROKER, PARTITIONS, await_condition, committed_offsets, connect, finish,
    isolated_scenario, running_consumer, table_counts,
)


def reconcile_ids(expected, persisted):
    def digest(values):
        return hashlib.sha256('\n'.join(sorted(map(str, values))).encode()).hexdigest()
    return {
        'missing_events': len(expected - persisted),
        'unexpected_events': len(persisted - expected),
        'expected_id_set_sha256': digest(expected),
        'persisted_id_set_sha256': digest(persisted),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--count', type=int, default=10000)
    parser.add_argument('--rate', type=float, default=1000)
    parser.add_argument('--timeout', type=int, default=180)
    parser.add_argument('--metadata', required=True)
    parser.add_argument('--output', required=True)
    args = parser.parse_args()
    if args.count < 1 or args.timeout < 1 or not isfinite(args.rate) or args.rate <= 0:
        parser.error('count, timeout, and rate must be finite and positive')
    output = Path(args.output)
    if output.exists():
        parser.error('output already exists; historical measurements must not be overwritten')
    metadata = json.loads(Path(args.metadata).read_text(encoding='utf-8-sig'))
    run_id = uuid4()
    expected = {uuid5(run_id, str(index)) for index in range(args.count)}
    result = {
        'schema_version': 2, 'status': 'failed', 'timestamp_utc': datetime.now(UTC).isoformat(),
        'metadata': metadata, 'run_id': str(run_id), 'count': args.count,
        'configured_rate_events_s': args.rate, 'seed': 42, 'devices': 10,
        'partitions': PARTITIONS, 'replication_factor': 1, 'consumer_processes': 1,
        'software': {name: importlib.metadata.version(name) for name in ('confluent-kafka', 'psycopg', 'pydantic', 'pytest')},
        'python': platform.python_version(), 'librdkafka': libversion()[0],
        'event_to_insertion_definition': 'ingested_at minus event_at; includes post-generation queueing, ends before DB commit',
        'per_event_kafka_ack_latency_ms': None,
        'ack_latency_note': 'Per-event broker and offset acknowledgment latencies are not instrumented.',
        'timing_definition': 'before producer process launch through SQL count and per-partition Kafka checkpoint confirmation; includes group join; excludes ID reconciliation and shutdown',
        'capacity_note': 'Finite batch completion throughput, not steady-state or maximum ingestion capacity.',
    }
    try:
        with isolated_scenario() as isolated, connect(isolated.database) as database:
            with running_consumer(isolated, log_path=output.with_suffix('.consumer.jsonl')) as consumer:
                try:
                    command = [sys.executable, '-m', 'telemetry.producer', '--count', str(args.count),
                               '--rate', str(args.rate), '--seed', '42', '--run-id', str(run_id)]
                    result['producer_command'] = command
                    import os
                    started = monotonic()
                    with captured_process(command, env={**os.environ, 'KAFKA_TOPIC': isolated.topic},
                                          log_path=output.with_suffix('.producer.jsonl')) as producer:
                        producer.wait(timeout=args.timeout)
                        messages = [json.loads(line) for line in process_logs(producer).splitlines()]
                        report = next(message for message in messages if message['event'] == 'producer_finished')
                        result.update(published=report['queued'], kafka_acknowledged=report['acknowledged'])
                        assert producer.returncode == 0 and report['acknowledged'] == args.count
                    probe = Consumer({'bootstrap.servers': BROKER, 'group.id': isolated.group + '-probe', 'enable.auto.commit': False})
                    try:
                        ends = [probe.get_watermark_offsets(TopicPartition(isolated.topic, part), timeout=5)[1] for part in range(PARTITIONS)]
                    finally:
                        probe.close()
                    assert sum(ends) == args.count
                    result['partition_end_offsets'] = ends
                    await_condition(lambda: table_counts(database) == (args.count, 0)
                                    and [max(0, offset) for offset in committed_offsets(isolated)] == ends,
                                    'benchmark rows and partition checkpoints', consumer,
                                    timeout=max(1, args.timeout - (monotonic() - started)))
                    elapsed = monotonic() - started
                    summary, _ = finish(consumer, terminate=True)
                    result.update(rejected=summary['rejected'], duplicates=summary['duplicate'], failed=summary['failed'],
                                  offset_acknowledged=summary['acknowledged'], elapsed_seconds=round(elapsed, 3),
                                  observed_batch_events_s=round(args.count / elapsed, 2))
                    assert summary['acknowledged'] == args.count and summary['failed'] == 0
                    latency = database.execute('''
                        SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM ingested_at-event_at))*1000,
                               percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM ingested_at-event_at))*1000
                        FROM telemetry_events
                    ''').fetchone()
                    result.update(event_to_insertion_p50_ms=round(latency[0], 2), event_to_insertion_p95_ms=round(latency[1], 2))
                finally:
                    persisted = {row[0] for row in database.execute('SELECT event_id FROM telemetry_events')}
                    result.update(reconcile_ids(expected, persisted), unique_rows=len(persisted))
                    result['committed_offsets'] = committed_offsets(isolated)
                assert result['missing_events'] == result['unexpected_events'] == 0
                result['status'] = 'passed'
    except BaseException as error:
        result['error_type'] = type(error).__name__
        raise
    finally:
        output.write_text(json.dumps(result, indent=2) + '\n', encoding='utf-8')
        print(json.dumps(result, indent=2))


if __name__ == '__main__':
    main()
