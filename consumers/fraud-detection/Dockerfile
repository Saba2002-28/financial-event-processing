
FROM python:3.12-slim

WORKDIR /app

COPY consumers/fraud_detection/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY consumers/fraud_detection/ ./consumers/fraud_detection/
COPY consumers/common/ ./consumers/common/
COPY database/ ./database/

CMD ["python", "-m", "consumers.fraud_detection.consumer"]
