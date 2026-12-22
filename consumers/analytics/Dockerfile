
FROM python:3.12-slim

WORKDIR /app

COPY consumers/analytics/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY consumers/analytics/ ./consumers/analytics/
COPY consumers/common/ ./consumers/common/
COPY database/ ./database/

CMD ["python", "-m", "consumers.analytics.consumer"]
