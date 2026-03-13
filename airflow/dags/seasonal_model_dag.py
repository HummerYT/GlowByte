from datetime import datetime, timedelta, date
import pendulum
import numpy as np
import joblib
import os
import logging

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def is_allowed_window(ts):
    return (ts.month in (3, 4, 5) and
            ts.hour % 2 == 1 and
            ts.date() >= date(2026, 2, 25))


def generate_data(n_rows=20):
    logger.info(f"Generating {n_rows} rows of data")
    np.random.seed(42)
    X = np.random.randn(n_rows, 3)
    y = (X[:, 0] + X[:, 1] > 0).astype(int)
    return {"X": X.tolist(), "y": y.tolist()}


def validate_data(data):
    logger.info("Validating data...")
    assert len(data["X"]) >= 10, f"Not enough samples: {len(data['X'])} < 10"
    assert len(data["X"]) == len(data["y"]), "X and y length mismatch"
    logger.info("Data validation passed")


class DummyModel:
    def predict(self, X):
        return (np.sum(X, axis=1) > 0).astype(int)


def train_model(data):
    logger.info("Starting train_model function")

    if data is None:
        raise ValueError("data is None")

    if not isinstance(data, dict):
        raise ValueError(f"Expected dict, got {type(data)}")

    if "X" not in data:
        raise ValueError("Key 'X' not found in data")

    if "y" not in data:
        raise ValueError("Key 'y' not found in data")

    X = np.array(data["X"])
    y = np.array(data["y"])

    logger.info(f"X shape: {X.shape}, y shape: {y.shape}")

    if len(X) == 0 or len(y) == 0:
        raise ValueError("Training data is empty")

    model = DummyModel()
    y_pred = model.predict(X)
    acc = np.mean(y == y_pred)

    logger.info(f"Model trained with accuracy: {acc}")

    model_path = "/opt/airflow/models/model.joblib"
    os.makedirs(os.path.dirname(model_path), exist_ok=True)
    joblib.dump(model, model_path)
    logger.info(f"Model saved to {model_path}")

    return {"accuracy": float(acc), "model_path": model_path}


def validate_quality(metrics):
    logger.info(f"Validating model quality: accuracy={metrics['accuracy']}")
    if metrics["accuracy"] < 0.8:
        raise ValueError(f"Accuracy {metrics['accuracy']} < 0.8")
    logger.info("Quality validation passed")


def deploy_model(metrics):
    logger.info("Deploying model...")

    metadata = {
        "deployment_time": datetime.now().isoformat(),
        "accuracy": metrics["accuracy"],
        "version": "1.0"
    }

    metadata_path = "/opt/airflow/models/metadata.joblib"
    joblib.dump(metadata, metadata_path)
    logger.info(f"Metadata saved to {metadata_path}")
    logger.info(f"Deployment successful with accuracy: {metrics['accuracy']}")


local_tz = pendulum.timezone("Europe/Moscow")

with DAG(
        dag_id="seasonal_model_training",
        default_args={
            "owner": "ml_team",
            "retries": 1,
            "retry_delay": timedelta(minutes=5)
        },
        schedule_interval="0 * * * *",
        start_date=datetime(2026, 2, 25, tzinfo=local_tz),
        catchup=False,
        tags=["ml"],
        description="ML pipeline for seasonal model updates",
        is_paused_upon_creation=False,
) as dag:
    def _check_window(**context):
        ts = context["logical_date"].in_timezone(local_tz)
        logger.info(f"Checking window for {ts}")
        if is_allowed_window(ts):
            logger.info("Window check passed")
            return "load_data"
        else:
            logger.info(f"Window check failed: month={ts.month}, hour={ts.hour}, date={ts.date()}")
            return "skip_pipeline"


    def _load_data(**context):
        logger.info("Loading data...")
        data = generate_data(20)
        logger.info(f"Generated data - X: {len(data['X'])} samples")
        context["ti"].xcom_push(key="raw_data", value=data)
        return len(data['X'])


    def _validate_data(**context):
        logger.info("Validating data...")
        data = context["ti"].xcom_pull(key="raw_data")
        validate_data(data)
        logger.info("Data validation successful")


    def _train_model(**context):
        logger.info("Training model...")
        data = context["ti"].xcom_pull(key="raw_data")
        metrics = train_model(data)
        context["ti"].xcom_push(key="metrics", value=metrics)
        logger.info(f"Model training complete with metrics: {metrics}")


    def _validate_quality(**context):
        logger.info("Validating quality...")
        metrics = context["ti"].xcom_pull(key="metrics")
        validate_quality(metrics)
        logger.info("Quality validation successful")


    def _deploy(**context):
        logger.info("Deploying model...")
        metrics = context["ti"].xcom_pull(key="metrics")
        deploy_model(metrics)
        logger.info("Deployment successful")


    start = EmptyOperator(task_id="start")

    check_window = BranchPythonOperator(
        task_id="check_window",
        python_callable=_check_window
    )

    skip_pipeline = EmptyOperator(task_id="skip_pipeline")

    load_data = PythonOperator(
        task_id="load_data",
        python_callable=_load_data
    )

    validate_data_task = PythonOperator(
        task_id="validate_data",
        python_callable=_validate_data
    )

    train_model_task = PythonOperator(
        task_id="train_model",
        python_callable=_train_model
    )

    validate_quality_task = PythonOperator(
        task_id="validate_quality",
        python_callable=_validate_quality
    )

    deploy_task = PythonOperator(
        task_id="deploy",
        python_callable=_deploy
    )

    end = EmptyOperator(task_id="end")

    start >> check_window >> [skip_pipeline, load_data]
    load_data >> validate_data_task >> train_model_task >> validate_quality_task >> deploy_task >> end
    skip_pipeline >> end