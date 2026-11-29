.PHONY: install up down run relay test lint fmt load

install:
	pip install -e ".[dev]"

up:
	docker compose up -d --build

down:
	docker compose down -v

run:
	uvicorn app.main:app --reload --port 8000

relay:
	python -m app.worker.outbox_relay

test:
	pytest -q

lint:
	ruff check . && ruff format --check . && mypy app

fmt:
	ruff format . && ruff check --fix .

load:
	locust -f loadtest/locustfile.py --headless -u 50 -r 10 -t 60s --host http://localhost:8000 \
		--csv loadtest/results/run
