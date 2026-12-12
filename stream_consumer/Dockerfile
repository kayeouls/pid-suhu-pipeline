# Build context = root repo (supaya quality.py & ingestion/ ikut)
FROM python:3.11-slim
WORKDIR /app
COPY stream_consumer/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY quality.py .
COPY ingestion/ ingestion/
COPY monitoring/ monitoring/
COPY stream_consumer/ stream_consumer/
CMD ["python", "-u", "-m", "stream_consumer.consumer"]
