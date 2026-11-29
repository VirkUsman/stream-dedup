FROM python:3.12-slim
COPY --from=ghcr.io/astral-sh/uv:0.5.11 /uv /usr/local/bin/uv
WORKDIR /app
COPY pyproject.toml uv.lock README.md ./
COPY stream_dedup ./stream_dedup
RUN uv sync --frozen --no-dev
ENV PATH="/app/.venv/bin:$PATH"
# worker:  python -m stream_dedup.worker
# service: uvicorn stream_dedup.api:create_app --factory --host 0.0.0.0 --port 8000
CMD ["python", "-m", "stream_dedup.worker"]
