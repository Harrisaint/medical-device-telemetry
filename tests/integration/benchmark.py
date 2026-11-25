"""Configurable local benchmark using isolated Kafka and PostgreSQL fixtures."""

import argparse
import json
import os
import subprocess
import sys
from math import isfinite
from pathlib import Path
from tempfile import TemporaryFile
from time import monotonic

from test_kafka_postgres_consumer import (
    PARTITIONS, committed_offsets, connect, finish, running_consumer, scenario, table_counts,
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--count', type=int, default=10000)
    parser.add_argument('--rate', type=float, default=1000)
    parser.add_argument('--timeout', type=int, default=180)
    parser.add_argument('--output', default='/results/benchmark.json')
    args = parser.parse_args()
    if args.count < 1 or args.timeout < 1:
        parser.error('count and timeout must be positive')
    if not isfinite(args.rate) or args.rate <= 0:
        parser.error('rate must be finite and positive')
    fixture = scenario.__wrapped__()
    isolated = next(fixture)
    try:
        with connect(isolated.database) as database, running_consumer(isolated) as consumer:
            with TemporaryFile(mode='w+t') as logs:
                started = monotonic()
                producer = subprocess.run(
                    [sys.executable, '-m', 'telemetry.producer', '--count', str(args.count),
                     '--rate', str(args.rate), '--seed', '42'],
                    env={**os.environ, 'KAFKA_TOPIC': isolated.topic}, stderr=logs, timeout=args.timeout,
                )
                logs.seek(0)
                producer_summary = next(json.loads(line) for line in logs if json.loads(line)['event'] == 'producer_finished')
                assert producer.returncode == 0 and producer_summary['acknowledged'] == args.count, producer_summary

            from test_kafka_postgres_consumer import await_condition
            await_condition(lambda: table_counts(database) == (args.count, 0)
                            and sum(max(0, offset) for offset in committed_offsets(isolated)) == args.count,
                            'benchmark rows and checkpoints', consumer, timeout=max(1, args.timeout-(monotonic()-started)))
            elapsed = monotonic()-started
            summary, _ = finish(consumer, terminate=True)
            latency = database.execute('''
                SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM ingested_at-event_at))*1000,
                       percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM ingested_at-event_at))*1000
                FROM telemetry_events
            ''').fetchone()
            result = {
                'count': args.count, 'configured_rate_events_s': args.rate, 'seed': 42, 'devices': 10,
                'partitions': PARTITIONS, 'consumer_processes': 1, 'published': producer_summary['queued'],
                'kafka_acknowledged': producer_summary['acknowledged'], 'unique_rows': table_counts(database)[0],
                'rejected': summary['rejected'], 'duplicates': summary['duplicate'], 'failed': summary['failed'],
                'elapsed_seconds': round(elapsed, 3), 'observed_events_s': round(args.count/elapsed, 2),
                'event_to_ingestion_p50_ms': round(latency[0], 2), 'event_to_ingestion_p95_ms': round(latency[1], 2),
                'latency_definition': 'ingested_at minus event_at, including publish pacing and Kafka queue time',
                'timing_definition': 'before producer launch through matching SQL rows and committed Kafka offsets; includes group join',
            }
            assert summary['acknowledged'] == args.count and summary['failed'] == 0
            Path(args.output).write_text(json.dumps(result, indent=2)+'\n', encoding='utf-8')
            print(json.dumps(result, indent=2))
    finally:
        try:
            next(fixture)
        except StopIteration:
            pass


if __name__ == '__main__':
    main()
