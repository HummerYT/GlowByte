import requests
import time
import sys
import os


def wait_for_service(url, name, timeout=120):
    print(f"Waiting for {name} at {url}...")
    start_time = time.time()

    while time.time() - start_time < timeout:
        try:
            response = requests.get(url, timeout=5)
            if response.status_code == 200:
                print(f"✓ {name} is ready")
                return True
        except requests.exceptions.ConnectionError:
            pass
        except Exception as e:
            print(f"  Error: {e}")

        print(f"  Still waiting for {name}... ({int(time.time() - start_time)}s)")
        time.sleep(2)

    print(f"✗ {name} not ready after {timeout} seconds")
    return False


def main():
    print("Checking if all services are ready...")

    services = [
        ("Airflow", "http://airflow-webserver:8080/health"),
        ("Inference Service", "http://inference-service:8000/health")
    ]

    all_ready = True
    for name, url in services:
        if not wait_for_service(url, name):
            all_ready = False

    if not all_ready:
        print("Not all services are ready!")
        sys.exit(1)

    print("All services are ready!")

    try:
        response = requests.get(
            "http://airflow-webserver:8080/api/v1/dags",
            auth=("airflow", "airflow"),
            timeout=5
        )
        if response.status_code == 200:
            print("Airflow API is accessible")
        else:
            print(f"Airflow API returned {response.status_code}")
            sys.exit(1)
    except Exception as e:
        print(f"Cannot access Airflow API: {e}")
        sys.exit(1)

    sys.exit(0)


if __name__ == "__main__":
    main()