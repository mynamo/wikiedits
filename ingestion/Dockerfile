FROM python:3.11-slim

WORKDIR /app

COPY ingestion/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY ingestion/wikiedits_ingest ./wikiedits_ingest

CMD ["python", "-m", "wikiedits_ingest.main"]
