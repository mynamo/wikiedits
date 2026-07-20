.PHONY: up down build install ingest process api frontend

install:
	pip install -r ingestion/requirements.txt -r processor/requirements.txt -r api/requirements.txt -r frontend/requirements.txt

# Runs the whole stack (Kafka, Redis, ingestion, processor, api, frontend)
# in Docker. Use this if you don't want to run services locally one by one.
up:
	docker compose -f infra/docker-compose.yml up -d --build

down:
	docker compose -f infra/docker-compose.yml down

build:
	docker compose -f infra/docker-compose.yml build

# Run services locally (each in its own terminal) against infra started
# separately, e.g. `docker compose -f infra/docker-compose.yml up -d kafka redis`.
ingest:
	python3 -m ingestion.wikiedits_ingest.main

process:
	python3 -m processor.wikiedits_processor.main

api:
	uvicorn api.wikiedits_api.main:app --reload --port 8000

frontend:
	cd frontend && python3 manage.py runserver 0.0.0.0:8080
