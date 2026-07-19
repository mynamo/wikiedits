FROM python:3.11-slim

WORKDIR /app

COPY processor/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY processor/wikiedits_processor ./wikiedits_processor

CMD ["python", "-m", "wikiedits_processor.main"]
