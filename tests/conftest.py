import pytest
import sys
import os
import requests
import time

sys.path.insert(0, os.path.abspath("/app/dags"))

AIRFLOW_BASE = "http://airflow-webserver:8080/api/v1"
AUTH = ("airflow", "airflow")

@pytest.fixture(scope="session", autouse=True)
def ensure_dag_unpaused():
    try:
        requests.patch(
            f"{AIRFLOW_BASE}/dags/seasonal_model_training",
            auth=AUTH,
            json={"is_paused": False},
            timeout=10
        )
        time.sleep(3)
    except Exception as e:
        print(f"Warning: Could not unpause DAG: {e}")
    yield

@pytest.fixture(scope="session")
def dagbag():
    try:
        from airflow.models import DagBag
        dagbag = DagBag(dag_folder="/app/dags", include_examples=False)
        return dagbag
    except ImportError as e:
        pytest.skip(f"Airflow not available: {e}")