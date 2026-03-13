FROM python:3.9-slim

WORKDIR /app

RUN mkdir -p /app/tests /app/dags /app/models

COPY tests/requirements.txt /app/tests/requirements.txt

RUN pip install --no-cache-dir -r /app/tests/requirements.txt

COPY tests/ /app/tests/
COPY airflow/dags/ /app/dags/

COPY tests/wait_for_services.py /app/wait_for_services.py
RUN chmod +x /app/wait_for_services.py

CMD python /app/wait_for_services.py && pytest /app/tests/ -v --tb=short --maxfail=1