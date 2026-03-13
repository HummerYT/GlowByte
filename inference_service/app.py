from fastapi import FastAPI
from pydantic import BaseModel, ConfigDict
import joblib
import numpy as np
import os
import logging
from typing import List, Optional

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="ML Inference Service", version="1.0.0")


class Features(BaseModel):
    features: List[float]


class PredictionResponse(BaseModel):
    prediction: Optional[int] = None
    error: Optional[str] = None
    model_version: Optional[str] = None
    model_config = ConfigDict(protected_namespaces=())


class HealthResponse(BaseModel):
    status: str
    model_deployed: bool
    model_version: Optional[str] = None
    model_config = ConfigDict(protected_namespaces=())


MODEL_PATH = "/opt/airflow/models/model.joblib"
METADATA_PATH = "/opt/airflow/models/metadata.joblib"


def load_model_and_metadata():
    model = None
    metadata = None

    if os.path.exists(MODEL_PATH):
        try:
            model = joblib.load(MODEL_PATH)
            logger.info("Model loaded successfully")
        except Exception as e:
            logger.error(f"Error loading model: {e}")

    if os.path.exists(METADATA_PATH):
        try:
            metadata = joblib.load(METADATA_PATH)
            logger.info(f"Metadata loaded: {metadata}")
        except Exception as e:
            logger.error(f"Error loading metadata: {e}")

    return model, metadata


@app.get("/", response_model=HealthResponse)
@app.get("/health", response_model=HealthResponse)
async def health_check():
    model, metadata = load_model_and_metadata()
    return HealthResponse(
        status="healthy",
        model_deployed=model is not None,
        model_version=metadata.get("version") if metadata else None
    )


@app.post("/predict", response_model=PredictionResponse)
async def predict(item: Features):
    logger.info(f"Received prediction request with {len(item.features)} features")

    model, metadata = load_model_and_metadata()

    if model is None:
        logger.warning("Model not deployed")
        return PredictionResponse(
            prediction=None,
            error="model_not_deployed",
            model_version=None
        )

    if len(item.features) != 3:
        logger.error(f"Invalid feature count: {len(item.features)}")
        return PredictionResponse(
            prediction=None,
            error=f"expected 3 features, got {len(item.features)}",
            model_version=metadata.get("version") if metadata else None
        )

    try:
        X = np.array(item.features).reshape(1, -1)
        y_pred = model.predict(X)[0]

        logger.info(f"Prediction successful: {y_pred}")

        return PredictionResponse(
            prediction=int(y_pred),
            error=None,
            model_version=metadata.get("version") if metadata else None
        )
    except Exception as e:
        logger.error(f"Prediction error: {e}")
        return PredictionResponse(
            prediction=None,
            error=str(e),
            model_version=metadata.get("version") if metadata else None
        )


@app.get("/info")
async def get_info():
    model, metadata = load_model_and_metadata()
    return {
        "service": "ML Inference Service",
        "version": "1.0.0",
        "model_deployed": model is not None,
        "metadata": metadata if metadata else {},
        "model_path": MODEL_PATH if os.path.exists(MODEL_PATH) else None
    }