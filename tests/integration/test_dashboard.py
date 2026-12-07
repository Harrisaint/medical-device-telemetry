import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from streamlit.testing.v1 import AppTest

from dashboard import queries


@pytest.fixture
def database(monkeypatch):
    name = 'dashboard_test_' + uuid4().hex
    with psycopg.connect(host='postgres', dbname=os.environ['POSTGRES_DB'], user=os.environ['POSTGRES_USER'],
                         password=os.environ['POSTGRES_PASSWORD'], autocommit=True) as admin:
        admin.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(name)))
        try:
            with psycopg.connect(host='postgres', dbname=name, user=os.environ['POSTGRES_USER'],
                                 password=os.environ['POSTGRES_PASSWORD'], autocommit=True) as fixture:
                for migration in sorted(Path('sql/migrations').glob('*.sql')):
                    fixture.execute(migration.read_text())
                fixture.execute('GRANT SELECT ON telemetry_events, hourly_device_metrics, hourly_quarantine_counts, aggregation_runs TO telemetry_dashboard')
                fixture.execute('GRANT SELECT (reason, quarantined_at) ON quarantined_events TO telemetry_dashboard')
                monkeypatch.setenv('TELEMETRY_DB', name)
                yield fixture
        finally:
            admin.execute(sql.SQL('DROP DATABASE {} WITH (FORCE)').format(sql.Identifier(name)))


def test_empty_and_unavailable_database(database, monkeypatch):
    app = AppTest.from_file('dashboard/app.py').run()
    assert not app.exception
    assert [metric.value for metric in app.metric] == ['0', '0', '0']
    assert app.info
    monkeypatch.setenv('TELEMETRY_DB', 'missing_database_' + uuid4().hex)
    app.run()
    assert not app.exception
    assert app.error and 'could not read PostgreSQL' in app.error[0].value


def test_readonly_queries_and_rendered_filters(database):
    now = datetime.now(UTC)
    event_time = (now-timedelta(minutes=5)).replace(second=10, microsecond=0)
    for index, (device, temperature) in enumerate([('fixture-a', 30), ('fixture-a', 40), ('fixture-b', 20)]):
        database.execute('INSERT INTO telemetry_events VALUES (%s,%s,%s,%s,1,2,%s,%s,%s)',
                         (uuid4(), device, event_time+timedelta(seconds=index), temperature, 'synthetic', 'active', now-timedelta(seconds=10)))
    database.execute("INSERT INTO quarantined_events VALUES ('fixture',0,0,NULL,%s,%s)",
                     ('[{"loc":["motor_current_a"],"type":"greater_than_equal"}]', now))
    database.execute("INSERT INTO hourly_device_metrics VALUES (%s,'fixture-a',2,35,40,2,2,1,1)", (now.replace(minute=0, second=0, microsecond=0),))
    database.execute('INSERT INTO aggregation_runs (window_start,window_end) VALUES (%s,%s)', (now-timedelta(hours=3), now))
    with queries.connect() as reader:
        view = queries.load_dashboard(reader, now, 1, None)
        assert view['accepted'] == 3 and view['reporting'] == 2 and view['quarantined'] == 1
        assert sum(row['events'] for row in view['rate']) == 3
        assert len(view['latest']) == 2 and len(view['hourly']) == 1
        assert view['last_aggregation'] is not None
        filtered = queries.load_dashboard(reader, now, 1, 'fixture-a')
        assert filtered['accepted'] == 2 and filtered['reporting'] == 1
        assert filtered['trends'][0]['temperature_c'] == 35
        assert filtered['latest'][0]['temperature_c'] == 40
        assert filtered['quarantined'] == 1
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            reader.execute('SELECT raw_payload FROM quarantined_events')
    with queries.connect() as reader:
        reader.execute('SET TRANSACTION READ WRITE')
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            reader.execute('DELETE FROM telemetry_events')
    app = AppTest.from_file('dashboard/app.py').run()
    assert not app.exception
    assert [metric.value for metric in app.metric] == ['2', '3', '1']
    app.sidebar.selectbox[1].select('fixture-a').run()
    assert not app.exception
    assert [metric.value for metric in app.metric] == ['1', '2', '1']
    assert app.metric[2].label == 'Quarantine · all devices'
    app.sidebar.selectbox[0].select(0.25).run()
    assert not app.exception
    assert app.sidebar.selectbox[0].value == 0.25
    assert [metric.value for metric in app.metric] == ['1', '2', '1']
