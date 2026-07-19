.PHONY: infra-up infra-down ingest process api install

install:
	pip install -r ingestion/requirements.txt -r processor/requirements.txt -r api/requirements.txt

infra-up:
	docker compose -f infra/docker-compose.yml up -d

infra-down:
	docker compose -f infra/docker-compose.yml down

ingest:
	python3 -m ingestion.wikiedits_ingest.main

process:
	python3 -m processor.wikiedits_processor.main

api:
	uvicorn api.wikiedits_api.main:app --reload --port 8000
