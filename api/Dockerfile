FROM python:3.11-slim

WORKDIR /app

COPY api/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY api/wikiedits_api ./wikiedits_api

EXPOSE 8000
CMD ["uvicorn", "wikiedits_api.main:app", "--host", "0.0.0.0", "--port", "8000"]
