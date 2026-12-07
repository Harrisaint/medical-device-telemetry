"""Require the API, metadata DB, scheduler, and DAG processor to be ready."""

import json
from urllib.request import urlopen


def healthy(payload):
    return all(payload.get(component, {}).get("status") == "healthy"
               for component in ("metadatabase", "scheduler", "dag_processor"))


if __name__ == "__main__":
    try:
        with urlopen("http://127.0.0.1:8080/api/v2/monitor/health", timeout=3) as response:
            ready = healthy(json.load(response))
    except (OSError, ValueError):
        ready = False
    raise SystemExit(0 if ready else 1)
