FROM locustio/locust:2.15.0

WORKDIR /app

COPY locustfile.py .
COPY requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

CMD ["locust", "-f", "locustfile.py", "--web-host", "0.0.0.0"]