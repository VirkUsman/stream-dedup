.PHONY: up down test chaos lint bench

up:
	docker compose -p stream-dedup up -d --wait

down:
	docker compose -p stream-dedup down -v

lint:
	uv run ruff check . && uv run ruff format --check . && uv run mypy stream_dedup

test:
	uv run pytest -q -m "not chaos"

chaos:
	uv run pytest -q -m chaos

bench:
	uv run python -m bench.dedup_throughput
	uv run python -m bench.e2e_throughput --events 100000
	uv run python -m bench.memory --events 1000000
