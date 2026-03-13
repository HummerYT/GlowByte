from locust import HttpUser, task, between, constant_pacing
import random
import json
import numpy as np


class InferenceUser(HttpUser):
    wait_time = constant_pacing(1)

    def on_start(self):
        response = self.client.get("/health")
        if response.status_code != 200:
            print("Warning: Inference service not healthy")

    @task(8)
    def predict_valid(self):
        features = [random.uniform(-2, 2) for _ in range(3)]
        payload = {"features": features}

        with self.client.post(
                "/predict",
                json=payload,
                catch_response=True,
                name="/predict - valid"
        ) as response:
            if response.status_code != 200:
                response.failure(f"Wrong status code: {response.status_code}")
            else:
                data = response.json()
                if "error" in data and data["error"]:
                    response.failure(f"API error: {data['error']}")

    @task(1)
    def predict_invalid_features(self):
        n_features = random.choice([1, 2, 4, 5, 10])
        features = [random.uniform(-2, 2) for _ in range(n_features)]
        payload = {"features": features}

        with self.client.post(
                "/predict",
                json=payload,
                catch_response=True,
                name="/predict - invalid features"
        ) as response:
            if response.status_code != 200:
                response.failure(f"Wrong status code: {response.status_code}")

    @task(1)
    def health_check(self):
        self.client.get("/health", name="/health")

    @task(1)
    def get_info(self):
        self.client.get("/info", name="/info")


class LoadTestConfig:
    @staticmethod
    def get_scenario():
        return {
            "duration": "3m",
            "users": 50,
            "spawn_rate": 10,
            "host": "http://inference-service:8000"
        }