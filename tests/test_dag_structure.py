import pytest


def test_dag_loaded(dagbag):
    if dagbag is None:
        pytest.skip("DagBag not available")

    dag = dagbag.get_dag(dag_id="seasonal_model_training")
    assert dag is not None, "DAG 'seasonal_model_training' not found"
    assert dagbag.import_errors == {}, f"Import errors: {dagbag.import_errors}"
    assert len(dag.tasks) == 9


def test_task_dependencies(dagbag):
    if dagbag is None:
        pytest.skip("DagBag not available")

    dag = dagbag.get_dag(dag_id="seasonal_model_training")
    assert dag is not None, "DAG not found"

    expected_tasks = ["start", "check_window", "skip_pipeline", "load_data",
                      "validate_data", "train_model", "validate_quality", "deploy", "end"]

    for task_id in expected_tasks:
        assert task_id in dag.task_ids, f"Task {task_id} not found"