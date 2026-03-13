import requests
import pytest
from datetime import datetime, timezone
import time
import os
import json

BASE_URL = "http://airflow-webserver:8080/api/v1"
AUTH = ("airflow", "airflow")


@pytest.fixture(scope="module")
def wait_for_airflow():
    max_retries = 30
    for i in range(max_retries):
        try:
            response = requests.get("http://airflow-webserver:8080/health")
            if response.status_code == 200:
                return True
        except:
            pass
        time.sleep(2)
    pytest.fail("Airflow not ready after 30 attempts")


def test_api_health(wait_for_airflow):
    response = requests.get("http://airflow-webserver:8080/health")
    assert response.status_code == 200
    data = response.json()
    assert data["metadatabase"]["status"] == "healthy"
    assert data["scheduler"]["status"] == "healthy"


def test_get_dags():
    response = requests.get(f"{BASE_URL}/dags", auth=AUTH)
    assert response.status_code == 200
    data = response.json()
    dag_ids = [dag["dag_id"] for dag in data["dags"]]
    assert "seasonal_model_training" in dag_ids


def test_get_dag_details():
    requests.patch(
        f"{BASE_URL}/dags/seasonal_model_training",
        auth=AUTH,
        json={"is_paused": False},
        timeout=10
    )
    time.sleep(3)

    response = requests.get(
        f"{BASE_URL}/dags/seasonal_model_training",
        auth=AUTH,
        timeout=10
    )
    assert response.status_code == 200
    data = response.json()
    assert data["dag_id"] == "seasonal_model_training"
    assert data["is_paused"] is False
    tags = data.get("tags", [])
    tag_names = [tag["name"] for tag in tags if isinstance(tag, dict)]
    ml_tag_found = any('ml' in tag_name for tag_name in tag_names)
    assert ml_tag_found, f"Tag containing 'ml' not found in {tag_names}"


def test_get_dag_tasks():
    response = requests.get(
        f"{BASE_URL}/dags/seasonal_model_training/tasks",
        auth=AUTH
    )
    assert response.status_code == 200
    data = response.json()
    task_ids = [task["task_id"] for task in data["tasks"]]
    expected_tasks = ["start", "check_window", "skip_pipeline", "load_data",
                      "validate_data", "train_model", "validate_quality", "deploy", "end"]
    for task in expected_tasks:
        assert task in task_ids


def test_trigger_dag_run_valid_time():
    requests.patch(
        f"{BASE_URL}/dags/seasonal_model_training",
        auth=AUTH,
        json={"is_paused": False},
        timeout=10
    )
    time.sleep(5)

    execution_date = "2026-03-15T03:00:00+00:00"
    dag_run_id = f"test_valid_{int(time.time())}"

    response = requests.post(
        f"{BASE_URL}/dags/seasonal_model_training/dagRuns",
        auth=AUTH,
        json={
            "dag_run_id": dag_run_id,
            "execution_date": execution_date,
            "conf": {}
        },
        timeout=30
    )

    if response.status_code == 400:
        error_detail = response.json().get("detail", "")
        if "already exists" in error_detail.lower() or "duplicate" in error_detail.lower():
            pytest.skip(f"DAG run already exists: {dag_run_id}")
        elif "start_date" in error_detail.lower() or "before start date" in error_detail.lower():
            pytest.skip(f"DAG start_date constraint: {error_detail}")

    assert response.status_code == 200, f"Failed to trigger DAG: {response.text}"

    data = response.json()
    assert data["dag_run_id"] is not None

    time.sleep(30)

    dag_run_id = data["dag_run_id"]
    status_response = requests.get(
        f"{BASE_URL}/dags/seasonal_model_training/dagRuns/{dag_run_id}",
        auth=AUTH,
        timeout=30
    )
    assert status_response.status_code == 200
    status_data = status_response.json()
    assert status_data["state"] in ["success", "running", "queued"], f"DAG state: {status_data['state']}"


def test_trigger_dag_run_invalid_month():
    requests.patch(
        f"{BASE_URL}/dags/seasonal_model_training",
        auth=AUTH,
        json={"is_paused": False},
        timeout=10
    )
    time.sleep(3)

    execution_date = "2026-01-15T03:00:00+00:00"
    dag_run_id = f"test_invalid_month_{int(time.time())}"

    response = requests.post(
        f"{BASE_URL}/dags/seasonal_model_training/dagRuns",
        auth=AUTH,
        json={
            "dag_run_id": dag_run_id,
            "execution_date": execution_date,
            "conf": {}
        },
        timeout=30
    )

    assert response.status_code in [200, 400]

    time.sleep(15)

    dag_runs = requests.get(
        f"{BASE_URL}/dags/seasonal_model_training/dagRuns",
        auth=AUTH,
        params={"limit": 5},
        timeout=10
    ).json()

    if dag_runs.get("dag_runs"):
        latest = dag_runs["dag_runs"][0]
        assert latest["state"] in ["success", "skipped", "running", "failed"]


def test_dag_pause_unpause():
    response = requests.patch(
        f"{BASE_URL}/dags/seasonal_model_training",
        auth=AUTH,
        json={"is_paused": True},
        timeout=10
    )
    assert response.status_code == 200
    assert response.json()["is_paused"] is True

    response = requests.get(
        f"{BASE_URL}/dags/seasonal_model_training",
        auth=AUTH,
        timeout=10
    )
    assert response.json()["is_paused"] is True

    response = requests.patch(
        f"{BASE_URL}/dags/seasonal_model_training",
        auth=AUTH,
        json={"is_paused": False},
        timeout=10
    )
    assert response.status_code == 200
    assert response.json()["is_paused"] is False


def test_get_dag_runs():
    response = requests.get(
        f"{BASE_URL}/dags/seasonal_model_training/dagRuns",
        auth=AUTH,
        params={"limit": 10},
        timeout=10
    )
    assert response.status_code == 200
    data = response.json()
    assert "dag_runs" in data
    assert len(data["dag_runs"]) <= 10


def test_unauthorized_access():
    response = requests.get(f"{BASE_URL}/dags", timeout=10)
    assert response.status_code in [401, 403]


def test_invalid_credentials():
    response = requests.get(
        f"{BASE_URL}/dags",
        auth=("wrong", "wrong"),
        timeout=10
    )
    assert response.status_code in [401, 403]