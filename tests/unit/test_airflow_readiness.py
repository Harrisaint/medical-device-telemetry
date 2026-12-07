import runpy

import pytest

healthy = runpy.run_path('airflow/healthcheck.py')['healthy']


@pytest.mark.parametrize('component,status', [('scheduler', 'unhealthy'), ('dag_processor', None), ('metadatabase', 'unhealthy')])
def test_api_response_does_not_imply_component_readiness(component, status):
    payload = {name: {'status': 'healthy'} for name in ('scheduler', 'dag_processor', 'metadatabase')}
    payload[component] = {'status': status}
    assert not healthy(payload)


def test_all_required_components_must_be_present_and_healthy():
    assert not healthy({})
    assert healthy({name: {'status': 'healthy'} for name in ('scheduler', 'dag_processor', 'metadatabase')})
